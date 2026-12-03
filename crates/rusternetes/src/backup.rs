//! Node backup and offline restore. The database snapshot is consistent, but
//! callers must pause application writes to get a consistent volume snapshot.

use anyhow::{ensure, Context, Result};
use clap::{Args, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};
use tempfile::{NamedTempFile, TempDir};

mod remote;

const MANIFEST: &str = "backup.json";
const STORE: &str = "store";
const VOLUMES: &str = "volumes.tar";
const PERSISTENT: &str = "volumes-persistent.tar";

#[derive(Debug, Subcommand)]
pub enum BackupCommand {
    /// Snapshot the store and volumes. Pause application writes first.
    Backup {
        /// New bundle directory, or a new path ending in .tar.gz.
        #[arg(long)]
        output: PathBuf,
        #[command(flatten)]
        options: Options,
    },
    /// Restore a verified backup. Stop Rusternetes and all volume writers first.
    Restore {
        #[arg(long)]
        input: PathBuf,
        #[command(flatten)]
        options: Options,
        /// Replace existing state. Does not override the running server lock.
        #[arg(long)]
        force: bool,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, ValueEnum, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Backend {
    #[cfg(feature = "sqlite")]
    Sqlite,
    #[cfg(feature = "redb")]
    Redb,
    Etcd,
    #[cfg(feature = "redis")]
    Redis,
}

impl Backend {
    fn embedded(self) -> bool {
        match self {
            #[cfg(feature = "sqlite")]
            Self::Sqlite => true,
            #[cfg(feature = "redb")]
            Self::Redb => true,
            _ => false,
        }
    }
}

#[derive(Debug, Args)]
pub struct Options {
    /// Same storage backend as the server.
    #[arg(long, value_enum, default_value = if cfg!(feature = "sqlite") { "sqlite" } else { "etcd" })]
    storage_backend: Backend,
    /// Database file for embedded SQLite or redb.
    #[arg(long, default_value = "./data/rusternetes.db")]
    data_dir: PathBuf,
    /// Kubelet volume directory. Its -persistent sibling is included if present.
    #[arg(long, default_value = "./data/volumes")]
    volume_dir: PathBuf,
    #[arg(long, default_value = "http://localhost:2379")]
    etcd_servers: String,
    #[cfg(feature = "redis")]
    #[arg(long, default_value = "redis://localhost:6379")]
    redis_url: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    timestamp_unix_seconds: u64,
    storage_backend: Backend,
    resource_count: u64,
    store_sha256: String,
    store_mode: u32,
    volumes: Option<Volume>,
    persistent_volumes: Option<Volume>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Volume {
    sha256: String,
    entries: Vec<String>,
}

impl BackupCommand {
    pub async fn run(self) -> Result<()> {
        match self {
            Self::Backup { output, options } => options.backup(&output).await,
            Self::Restore {
                input,
                options,
                force,
            } => options.restore(&input, force).await,
        }
    }
}

struct Paths {
    db: PathBuf,
    volumes: PathBuf,
    persistent: PathBuf,
}

impl Paths {
    fn new(options: &Options, bundle: &Path) -> Result<Self> {
        let volumes = location(&options.volume_dir)?;
        let persistent = sibling(&volumes, "-persistent");
        let db = if options.storage_backend.embedded() {
            location(&options.data_dir)?
        } else {
            PathBuf::new()
        };
        let mut locations = vec![
            bundle.to_path_buf(),
            volumes.clone(),
            persistent.clone(),
            sibling(&volumes, ".backup.lock"),
        ];
        if options.storage_backend.embedded() {
            locations.push(db.clone());
            locations.push(sibling(&db, ".backup.lock"));
        }
        #[cfg(feature = "sqlite")]
        if options.storage_backend == Backend::Sqlite {
            locations.extend(["-wal", "-shm", "-journal"].map(|suffix| sibling(&db, suffix)));
        }
        for (index, path) in locations.iter().enumerate() {
            for other in &locations[index + 1..] {
                ensure!(
                    !path.starts_with(other) && !other.starts_with(path),
                    "paths overlap: {} and {}",
                    path.display(),
                    other.display()
                );
            }
        }

        Ok(Self {
            db,
            volumes,
            persistent,
        })
    }
}

impl Options {
    async fn backup(&self, output: &Path) -> Result<()> {
        let output = location(output)?;
        let paths = Paths::new(self, &output)?;
        ensure!(!present(&output)?, "{} already exists", output.display());
        let _guard = guard(
            self.storage_backend,
            &paths.db,
            &paths.volumes,
            self.offline_backup(),
        )?;
        let staging = TempDir::new_in(parent(&output))?;
        let store = staging.path().join(STORE);
        let resource_count = self.snapshot(&paths.db, &store).await?;
        let manifest = Manifest {
            version: 1,
            timestamp_unix_seconds: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
            storage_backend: self.storage_backend,
            resource_count,
            store_sha256: checksum(&store)?,
            store_mode: if self.storage_backend.embedded() {
                fs::metadata(&paths.db)?.permissions().mode() & 0o777
            } else {
                0o600
            },
            volumes: archive_volume(&paths.volumes, &staging.path().join(VOLUMES))?,
            persistent_volumes: archive_volume(
                &paths.persistent,
                &staging.path().join(PERSISTENT),
            )?,
        };
        fs::write(
            staging.path().join(MANIFEST),
            serde_json::to_vec_pretty(&manifest)?,
        )?;

        if compressed(&output) {
            let file = NamedTempFile::new_in(parent(&output))?;
            tar()
                .arg("-czf")
                .arg(file.path())
                .arg("-C")
                .arg(staging.path())
                .args(bundle_entries(&manifest))
                .checked()?;
            file.as_file().sync_all()?;
            file.persist_noclobber(&output)?;
        } else {
            fs::rename(staging.path(), &output)?;
        }

        println!(
            "Backed up {resource_count} resources to {}",
            output.display()
        );
        Ok(())
    }

    async fn restore(&self, input: &Path, force: bool) -> Result<()> {
        let input = location(input)?;
        let paths = Paths::new(self, &input)?;
        let staging = TempDir::new()?;
        // Only extract fixed, regular bundle entries, never arbitrary paths.
        let manifest: Manifest =
            serde_json::from_reader(bundle_entry(&input, MANIFEST, staging.path())?)?;
        ensure!(manifest.version == 1, "unsupported backup format version");
        ensure!(
            manifest.storage_backend == self.storage_backend,
            "backup storage backend does not match --storage-backend"
        );
        ensure!(
            manifest.timestamp_unix_seconds > 0 && manifest.store_mode <= 0o777,
            "invalid backup metadata"
        );
        let store = staging.path().join(STORE);
        bundle_entry(&input, STORE, staging.path())?;
        verify(&store, &manifest.store_sha256)?;
        ensure!(
            self.count(&store)? == manifest.resource_count,
            "backup resource count does not match"
        );

        let _guard = guard(self.storage_backend, &paths.db, &paths.volumes, true)?;
        let mut changes = vec![
            stage_volume(
                &input,
                VOLUMES,
                manifest.volumes,
                &paths.volumes,
                staging.path(),
            )?,
            stage_volume(
                &input,
                PERSISTENT,
                manifest.persistent_volumes,
                &paths.persistent,
                staging.path(),
            )?,
        ];
        if self.storage_backend.embedded() {
            if present(&paths.db)? {
                require_file(&paths.db)?;
            }
            let change = Change::new(&paths.db, true)?;
            fs::copy(&store, change.next())?;
            fs::set_permissions(
                change.next(),
                fs::Permissions::from_mode(manifest.store_mode),
            )?;
            File::open(change.next())?.sync_all()?;
            changes.push(change);
            // Old SQLite sidecars must never be used with the restored snapshot.
            #[cfg(feature = "sqlite")]
            if self.storage_backend == Backend::Sqlite {
                for suffix in ["-wal", "-shm", "-journal"] {
                    let sidecar = sibling(&paths.db, suffix);
                    if present(&sidecar)? {
                        require_file(&sidecar)?;
                    }
                    changes.push(Change::new(&sidecar, false)?);
                }
            }
        }

        for change in &changes {
            change.check(force)?;
        }
        let mut transaction = FileTransaction(changes);
        for change in &mut transaction.0 {
            change.install()?;
        }
        if !self.storage_backend.embedded() {
            remote::restore(self, &store, force).await?;
        }
        transaction.commit();

        println!(
            "Restored {} resources from {}",
            manifest.resource_count,
            input.display()
        );
        Ok(())
    }

    fn offline_backup(&self) -> bool {
        match self.storage_backend {
            #[cfg(feature = "redb")]
            Backend::Redb => true,
            _ => false,
        }
    }

    #[cfg_attr(
        not(any(feature = "sqlite", feature = "redb")),
        allow(unused_variables)
    )]
    async fn snapshot(&self, db: &Path, output: &Path) -> Result<u64> {
        match self.storage_backend {
            #[cfg(feature = "sqlite")]
            Backend::Sqlite => {
                require_file(db)?;
                let output_sql = output
                    .to_str()
                    .context("SQLite backup path must be UTF-8")?
                    .replace('\'', "''");
                sqlite(db, &format!("VACUUM INTO '{output_sql}';"))?;
                self.count(output)
            }
            #[cfg(feature = "redb")]
            Backend::Redb => {
                require_file(db)?;
                let store = tunnr_etcd::Store::open(db, tunnr_etcd::Options::main())
                    .context("cannot open redb; stop all processes using it before backup")?;
                fs::copy(db, output)?;
                redb_count(&store)
            }
            _ => remote::snapshot(self, output).await,
        }
    }

    fn count(&self, store: &Path) -> Result<u64> {
        match self.storage_backend {
            #[cfg(feature = "sqlite")]
            Backend::Sqlite => {
                ensure!(
                    sqlite(store, "PRAGMA quick_check;")?.trim() == "ok",
                    "SQLite integrity check failed"
                );
                Ok(sqlite(store, "SELECT count(*) FROM kine_current AS cur JOIN kine AS k ON cur.id = k.id WHERE k.deleted = 0 AND k.name GLOB '/registry/*';")?
                    .trim()
                    .parse()?)
            }
            #[cfg(feature = "redb")]
            Backend::Redb => redb_count(&tunnr_etcd::Store::open(
                store,
                tunnr_etcd::Options::main(),
            )?),
            _ => remote::count(self, store),
        }
    }
}

#[cfg(feature = "sqlite")]
fn sqlite(db: &Path, sql: &str) -> Result<String> {
    Command::new("sqlite3")
        .args([
            "-batch",
            "-bail",
            "-readonly",
            "-init",
            "/dev/null",
            "-cmd",
            ".timeout 5000",
        ])
        .arg(db)
        .arg(sql)
        .checked_text()
}

#[cfg(feature = "redb")]
fn redb_count(store: &tunnr_etcd::Store) -> Result<u64> {
    Ok(store
        .range(&tunnr_etcd::KeySpan::prefix(b"/registry/"), 0, 1)?
        .count as u64)
}

pub fn server_guard(backend: &str, db: &str, volumes: &str) -> Result<Vec<File>> {
    match Backend::from_str(backend, false) {
        Ok(backend) => guard(backend, Path::new(db), Path::new(volumes), false),
        Err(_) => Ok(Vec::new()), // Leave unknown backend errors to server configuration.
    }
}

fn guard(backend: Backend, db: &Path, volumes: &Path, exclusive: bool) -> Result<Vec<File>> {
    let lock_target = |path: &Path| path.canonicalize().or_else(|_| location(path));
    let mut paths = vec![lock_target(volumes)?];
    if backend.embedded() {
        paths.push(lock_target(db)?);
    }
    paths.sort_unstable();
    paths.dedup();
    paths
        .into_iter()
        .map(|path| {
            let lock = sibling(&path, ".backup.lock");
            if present(&lock)? {
                require_file(&lock)?;
            }
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(&lock)?;
            if exclusive {
                file.try_lock()
            } else {
                file.try_lock_shared()
            }
            .with_context(|| format!("{} is busy; stop Rusternetes and retry", lock.display()))?;
            Ok(file)
        })
        .collect()
}

fn location(path: &Path) -> Result<PathBuf> {
    let name = path.file_name().context("expected a non-root path")?;
    let base = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(base)?;
    let path = base.canonicalize()?.join(name);
    if let Ok(meta) = fs::symlink_metadata(&path) {
        ensure!(
            !meta.is_symlink(),
            "refusing symbolic link {}",
            path.display()
        );
    }
    Ok(path)
}

fn parent(path: &Path) -> &Path {
    path.parent().expect("normalized non-root path")
}

fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path
        .file_name()
        .expect("normalized non-root path")
        .to_os_string();
    name.push(suffix);
    path.with_file_name(name)
}

fn present(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err.into()),
    }
}

fn require_file(path: &Path) -> Result<()> {
    ensure!(
        fs::symlink_metadata(path)?.is_file(),
        "{} is not a regular file",
        path.display()
    );
    Ok(())
}

fn compressed(path: &Path) -> bool {
    path.as_os_str().as_encoded_bytes().ends_with(b".tar.gz")
}

fn checksum(path: &Path) -> Result<String> {
    use std::fmt::Write as _;
    use std::io::Read as _;

    let mut file = File::open(path)?;
    let mut sha = Sha256::new();
    let mut buf = [0u8; 8192];

    loop {
        let read = file.read(&mut buf)?;
        if read == 0 {
            break;
        }
        sha.update(&buf[..read]);
    }

    let mut hex = String::with_capacity(64);
    for byte in sha.finalize() {
        write!(&mut hex, "{byte:02x}")?;
    }

    Ok(hex)
}

fn verify(path: &Path, expected: &str) -> Result<()> {
    ensure!(
        checksum(path)? == expected,
        "checksum mismatch for {}",
        path.display()
    );
    Ok(())
}

fn tar() -> Command {
    let mut command = Command::new("tar");
    command.env_remove("TAR_OPTIONS").env("LC_ALL", "C");
    command
}

trait Checked {
    fn checked(&mut self) -> Result<Output>;
    fn checked_text(&mut self) -> Result<String>;
}

impl Checked for Command {
    fn checked(&mut self) -> Result<Output> {
        let output = self
            .output()
            .with_context(|| format!("run {:?}", self.get_program()))?;
        ensure!(
            output.status.success(),
            "{:?} failed: {}",
            self.get_program(),
            String::from_utf8_lossy(&output.stderr).trim()
        );
        Ok(output)
    }

    fn checked_text(&mut self) -> Result<String> {
        Ok(String::from_utf8(self.checked()?.stdout)?)
    }
}

fn volume_entries(path: &Path) -> Result<Vec<String>> {
    let mut entries = fs::read_dir(path)?
        .map(|entry| {
            entry?
                .file_name()
                .into_string()
                .map_err(|_| anyhow::anyhow!("non-UTF-8 volume name"))
        })
        .collect::<Result<Vec<_>>>()?;
    entries.sort_unstable();
    Ok(entries)
}

fn archive_volume(path: &Path, archive: &Path) -> Result<Option<Volume>> {
    if !present(path)? {
        return Ok(None);
    }
    ensure!(
        fs::symlink_metadata(path)?.is_dir(),
        "{} is not a directory",
        path.display()
    );
    let entries = volume_entries(path)?;
    tar()
        .args(["--numeric-owner", "--acls", "--xattrs", "--selinux", "-cf"])
        .arg(archive)
        .arg("-C")
        .arg(path)
        .arg(".")
        .checked()?;
    check_volume_archive(archive)?;
    Ok(Some(Volume {
        sha256: checksum(archive)?,
        entries,
    }))
}

fn bundle_entries(manifest: &Manifest) -> Vec<&'static str> {
    let mut entries = vec![MANIFEST, STORE];
    if manifest.volumes.is_some() {
        entries.push(VOLUMES);
    }
    if manifest.persistent_volumes.is_some() {
        entries.push(PERSISTENT);
    }
    entries
}

fn bundle_entry(bundle: &Path, name: &str, stage: &Path) -> Result<File> {
    let dest = stage.join(name);
    if bundle.is_dir() {
        let path = bundle.join(name);
        require_file(&path)?;
        fs::copy(path, &dest)?;
    } else {
        require_file(bundle)?;
        // -O writes to stdout, ignoring any link/device metadata from the outer tar.
        tar()
            .arg("-xzOf")
            .arg(bundle)
            .arg("--")
            .arg(name)
            .stdout(Stdio::from(File::create(&dest)?))
            .checked()?;
    }
    Ok(File::open(dest)?)
}

fn check_volume_archive(archive: &Path) -> Result<()> {
    let listing = tar()
        .args(["--numeric-owner", "--quoting-style=escape", "-tvf"])
        .arg(archive)
        .checked_text()?;
    for line in listing.lines() {
        ensure!(
            matches!(line.as_bytes().first(), Some(b'-' | b'd' | b'l' | b'h')),
            "volume archive contains an unsupported file type"
        );
    }
    Ok(())
}

fn stage_volume(
    bundle: &Path,
    name: &str,
    meta: Option<Volume>,
    path: &Path,
    stage: &Path,
) -> Result<Change> {
    if present(path)? {
        ensure!(
            fs::symlink_metadata(path)?.is_dir(),
            "{} is not a directory",
            path.display()
        );
    }
    let change = Change::new(path, meta.is_some())?;
    if let Some(meta) = meta {
        bundle_entry(bundle, name, stage)?;
        let archive = stage.join(name);
        verify(&archive, &meta.sha256)?;
        check_volume_archive(&archive)?;
        fs::create_dir(change.next())?;
        tar()
            .args([
                "--numeric-owner",
                "--same-permissions",
                "--acls",
                "--xattrs",
                "--selinux",
                "-xf",
            ])
            .arg(archive)
            .arg("-C")
            .arg(change.next())
            .checked()?;
        ensure!(
            volume_entries(&change.next())? == meta.entries,
            "volume list does not match backup"
        );
    }
    Ok(change)
}

// Every rename is local to its destination filesystem. Keep the old paths until
// all replacements succeed, and roll them back on error. Not a distributed
// transaction: the operator must stop writers and avoid power loss during restore.
struct Change {
    dest: PathBuf,
    stage: Option<TempDir>,
    replace: bool,
    moved: bool,
    installed: bool,
}

impl Change {
    fn new(dest: &Path, replace: bool) -> Result<Self> {
        Ok(Self {
            dest: dest.to_path_buf(),
            stage: Some(TempDir::new_in(parent(dest))?),
            replace,
            moved: false,
            installed: false,
        })
    }

    fn path(&self, name: &str) -> PathBuf {
        self.stage
            .as_ref()
            .expect("transaction staging directory")
            .path()
            .join(name)
    }

    fn next(&self) -> PathBuf {
        self.path("new")
    }

    fn check(&self, force: bool) -> Result<()> {
        if present(&self.dest)? {
            let metadata = fs::symlink_metadata(&self.dest)?;
            ensure!(
                !metadata.is_symlink(),
                "refusing symbolic link {}",
                self.dest.display()
            );
            let empty_directory = metadata.is_dir() && fs::read_dir(&self.dest)?.next().is_none();
            ensure!(
                force || empty_directory,
                "{} already contains state; use --force to replace it",
                self.dest.display()
            );
        }
        Ok(())
    }

    fn install(&mut self) -> Result<()> {
        if present(&self.dest)? {
            fs::rename(&self.dest, self.path("old"))?;
            self.moved = true;
        }
        if self.replace {
            fs::rename(self.next(), &self.dest)?;
            self.installed = true;
        }
        Ok(())
    }

    fn undo(&self) -> Result<()> {
        if self.installed {
            fs::rename(&self.dest, self.next())?;
        }
        if self.moved {
            fs::rename(self.path("old"), &self.dest)?;
        }
        Ok(())
    }
}

struct FileTransaction(Vec<Change>);

impl FileTransaction {
    fn commit(mut self) {
        self.0.clear();
    }
}

impl Drop for FileTransaction {
    fn drop(&mut self) {
        for change in self.0.iter_mut().rev() {
            if let Err(error) = change.undo() {
                let retained = change.stage.take().unwrap().keep();
                eprintln!(
                    "Could not roll back {}: {error}; recovery files kept at {}",
                    change.dest.display(),
                    retained.display()
                );
            }
        }
    }
}
