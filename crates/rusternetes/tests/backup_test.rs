#![cfg(any(feature = "sqlite", feature = "redb"))]

#[cfg(feature = "sqlite")]
use rusternetes_storage::{Storage, StorageBackend, StorageConfig};
#[cfg(feature = "sqlite")]
use serde_json::{json, Value};
use std::fs;
#[cfg(feature = "sqlite")]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Output};

#[cfg(feature = "sqlite")]
fn cli(command: &str, option: &str, bundle: &Path, db: &Path, volumes: &Path) -> Output {
    cli_with(command, option, bundle, db, volumes, &[])
}

fn cli_with(
    command: &str,
    option: &str,
    bundle: &Path,
    db: &Path,
    volumes: &Path,
    flags: &[&str],
) -> Output {
    Command::new(env!("CARGO_BIN_EXE_rusternetes"))
        .args([command, option])
        .arg(bundle)
        .arg("--data-dir")
        .arg(db)
        .arg("--volume-dir")
        .arg(volumes)
        .args(flags)
        .output()
        .unwrap()
}

fn success(output: Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_backup_restores_live_storage_and_volume_modes() {
    for name in ["backup", "backup.tar.gz"] {
        let root = tempfile::tempdir().unwrap();
        let db = root.path().join("cluster.db");
        let volumes = root.path().join("volumes");
        let bundle = root.path().join(name);
        let config = || StorageConfig::Sqlite {
            path: db.to_str().unwrap().to_owned(),
        };
        let key = "/registry/configmaps/demo/counter";
        let store = StorageBackend::new(config()).await.unwrap();
        let original: Value = store
            .create(
                key,
                &json!({
                    "apiVersion": "v1",
                    "kind": "ConfigMap",
                    "metadata": {"name": "counter", "namespace": "demo", "uid": "fixed"},
                    "data": {"count": "3"}
                }),
            )
            .await
            .unwrap();
        let persistent = root.path().join("volumes-persistent");
        let counter = persistent.join("pvc-1/counter");
        let runtime_file = volumes.join("pod/data");
        for path in [&counter, &runtime_file] {
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, "3\n").unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o640)).unwrap();
        }

        success(cli("backup", "--output", &bundle, &db, &volumes));
        store.delete(key).await.unwrap();
        drop(store);
        fs::write(&counter, "4\n").unwrap();
        assert!(!cli("restore", "--input", &bundle, &db, &volumes)
            .status
            .success());
        assert_eq!(fs::read_to_string(&counter).unwrap(), "4\n");
        for suffix in ["", "-wal", "-shm"] {
            let path = db.with_file_name(format!("cluster.db{suffix}"));
            if path.exists() {
                fs::remove_file(path).unwrap();
            }
        }
        fs::remove_dir_all(&volumes).unwrap();
        fs::remove_dir_all(&persistent).unwrap();
        success(cli("restore", "--input", &bundle, &db, &volumes));

        let actual: Value = StorageBackend::new(config())
            .await
            .unwrap()
            .get(key)
            .await
            .unwrap();
        assert_eq!(actual, original);
        assert_eq!(fs::read_to_string(&counter).unwrap(), "3\n");
        assert_eq!(fs::read_to_string(&runtime_file).unwrap(), "3\n");
        assert_eq!(
            fs::metadata(&counter).unwrap().permissions().mode() & 0o777,
            0o640
        );
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn restore_checks_locks_and_volume_checksum_before_replacing_state() {
    let root = tempfile::tempdir().unwrap();
    let db = root.path().join("cluster.db");
    let volumes = root.path().join("volumes");
    let bundle = root.path().join("backup");
    let file = volumes.join("counter");
    let config = || StorageConfig::Sqlite {
        path: db.to_str().unwrap().to_owned(),
    };
    let store = StorageBackend::new(config()).await.unwrap();
    fs::create_dir(&volumes).unwrap();
    fs::write(&file, "old").unwrap();
    success(cli("backup", "--output", &bundle, &db, &volumes));
    drop(store);
    fs::write(&file, "new").unwrap();

    let lock = fs::File::open(root.path().join("cluster.db.backup.lock")).unwrap();
    lock.lock_shared().unwrap();
    let restore = || cli_with("restore", "--input", &bundle, &db, &volumes, &["--force"]);
    let blocked = restore();
    assert!(!blocked.status.success());
    assert!(String::from_utf8_lossy(&blocked.stderr).contains("is busy"));
    assert_eq!(fs::read_to_string(&file).unwrap(), "new");
    drop(lock);

    let archive = bundle.join("volumes.tar");
    let valid = fs::read(&archive).unwrap();
    fs::write(&archive, "tampered").unwrap();
    let corrupt = restore();
    assert!(!corrupt.status.success());
    assert!(String::from_utf8_lossy(&corrupt.stderr).contains("checksum mismatch"));
    assert_eq!(fs::read_to_string(&file).unwrap(), "new");

    fs::write(&archive, valid).unwrap();
    success(restore());
    assert_eq!(fs::read_to_string(file).unwrap(), "old");
}

#[cfg(feature = "redb")]
#[tokio::test]
async fn redb_restores_storage_and_volumes_after_wipe() {
    let root = tempfile::tempdir().unwrap();
    let db = root.path().join("cluster.redb");
    let volumes = root.path().join("volumes");
    let bundle = root.path().join("backup");
    let key = "/registry/configmaps/demo/counter";
    let open = || tunnr_etcd::Store::open(&db, tunnr_etcd::Options::main()).unwrap();
    let store = open();
    let object = &br#"{"kind":"ConfigMap","metadata":{"name":"counter"}}"#[..];
    store.put(key, object).unwrap();
    fs::create_dir(&volumes).unwrap();
    fs::write(volumes.join("counter"), b"3").unwrap();
    let flags = &["--storage-backend", "redb"];

    let busy = cli_with("backup", "--output", &bundle, &db, &volumes, flags);
    assert!(!busy.status.success());
    drop(store);
    success(cli_with(
        "backup", "--output", &bundle, &db, &volumes, flags,
    ));
    fs::remove_file(&db).unwrap();
    fs::remove_dir_all(&volumes).unwrap();
    success(cli_with(
        "restore", "--input", &bundle, &db, &volumes, flags,
    ));

    let range = open().range(&tunnr_etcd::KeySpan::key(key), 0, 1).unwrap();
    assert_eq!(&*range.kvs[0].1.value, object);
    assert_eq!(fs::read(volumes.join("counter")).unwrap(), b"3");
}
