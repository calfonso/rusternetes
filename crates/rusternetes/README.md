# Back up and restore an edge node

Starting `rusternetes` with no subcommand still starts the server.

```sh
db=/var/lib/rusternetes/rusternetes.db
volumes=/var/lib/rusternetes/volumes
backup=/var/tmp/rusternetes-backup.tar.gz

sudo rusternetes backup --storage-backend sqlite --data-dir "$db" \
  --volume-dir "$volumes" --output "$backup"

sudo systemctl stop rusternetes.service
# Stop workloads writing to those volumes, too.
sudo rusternetes restore --storage-backend sqlite --data-dir "$db" \
  --volume-dir "$volumes" --input "$backup" --force
sudo systemctl start rusternetes.service
```

Use a new output path. A name ending in `.tar.gz` gives one compressed file;
any other name gives a directory. Both contain `backup.json` with the backup
time, backend, key count, volume names, and SHA-256 checksums. Keep backups
private: they can contain Kubernetes Secrets and app data. Use only backups
from a trusted source. Checksums detect damage, not tampering.

Backups include `--volume-dir` and its `-persistent` sibling when present.
They don't include storage elsewhere, such as an external CSI volume or a
custom `hostPath`. Pause app writes during backup: the database snapshot and
volume archives are not taken at the same instant.

| Backend | Backup and restore notes |
| --- | --- |
| SQLite | Install `sqlite3`. Backup works while the server runs and includes committed WAL data. |
| redb | Build with `--features redb`. Stop Rusternetes before backup as well as restore. |
| etcd | Set `--etcd-servers` for both commands. The v3 HTTP gateway must be enabled. The backup holds current `/registry/` keys, not leases or history. Restore uses one transaction and fails if it exceeds the server transaction or request limit. Restored keys get new revisions. |
| Redis | Build with `--features redis` and install `redis-cli` or `valkey-cli`. Set `--redis-url` for both commands. The backup holds the raw Rhino keys on a standalone Redis server, not unrelated Redis keys. Use a compatible Redis version for restore. |

Both commands use GNU `tar`. Run restore as the server's user, or as root if
you need to restore different volume owners. Keep all writers stopped,
including any other clients writing to the storage backend. Restore validates
the backup before replacing data and requires `--force` to replace existing
state. It stages each file or directory beside its destination and rolls back
completed replacements if a later step fails. Multiple paths and remote
storage cannot commit as one operation across a power loss. If a remote write
times out, verify the remote store before retrying.
