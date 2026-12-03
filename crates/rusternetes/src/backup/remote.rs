//! Backend-wide updates for remote stores. Stop all API servers using the
//! destination before restoring. Do not retry a timed-out write automatically.

use super::{Backend, Options};
use anyhow::{anyhow, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::fs::File;
use std::path::Path;
use std::time::Duration;

#[derive(Deserialize, Serialize)]
struct EtcdEntry {
    key: String,
    value: String,
    #[serde(default)]
    lease: Option<String>,
}

#[derive(Deserialize)]
struct EtcdRange {
    #[serde(default)]
    kvs: Vec<EtcdEntry>,
    #[serde(default)]
    more: bool,
}

fn validate_etcd(entries: &[EtcdEntry]) -> Result<()> {
    let mut keys = BTreeSet::new();
    for entry in entries {
        let key = BASE64.decode(&entry.key)?;
        ensure!(
            key.starts_with(b"/registry/") && keys.insert(key),
            "invalid or duplicate etcd backup key"
        );
        BASE64.decode(&entry.value)?;
        ensure!(
            entry.lease.as_deref().is_none_or(|lease| lease == "0"),
            "cannot back up leased etcd keys"
        );
    }
    Ok(())
}

async fn etcd_post(
    client: &reqwest::Client,
    endpoint: &str,
    path: &str,
    body: &Value,
) -> Result<Value> {
    let url = format!("{}{}", endpoint.trim_end_matches('/'), path);
    let response = client.post(url).json(body).send().await?;
    let status = response.status();
    let body: Value = response.json().await?;
    ensure!(
        status.is_success(),
        "etcd {path}: {status}: {}",
        body.get("message").unwrap_or(&Value::Null)
    );
    Ok(body)
}

async fn etcd_range(options: &Options) -> Result<(reqwest::Client, String, Vec<EtcdEntry>)> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let args = json!({
        "key": BASE64.encode("/registry/"),
        "range_end": BASE64.encode("/registry0"),
    });
    let mut last_error = anyhow!("no etcd endpoint configured");
    for endpoint in options
        .etcd_servers
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        match etcd_post(&client, endpoint, "/v3/kv/range", &args).await {
            Ok(response) => {
                let range: EtcdRange = serde_json::from_value(response)?;
                ensure!(
                    !range.more,
                    "etcd snapshot did not return the full key range"
                );
                return Ok((client, endpoint.to_owned(), range.kvs));
            }
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}

pub(super) async fn snapshot(options: &Options, output: &Path) -> Result<u64> {
    match options.storage_backend {
        Backend::Etcd => {
            let (_, _, entries) = etcd_range(options).await?;
            validate_etcd(&entries)?;
            serde_json::to_writer(File::create(output)?, &entries)?;
            Ok(entries.len() as u64)
        }
        #[cfg(feature = "redis")]
        Backend::Redis => redis::snapshot(options, output),
        #[allow(unreachable_patterns)]
        _ => unreachable!("embedded storage handled by caller"),
    }
}

pub(super) fn count(options: &Options, store: &Path) -> Result<u64> {
    match options.storage_backend {
        Backend::Etcd => {
            let entries: Vec<EtcdEntry> = serde_json::from_reader(File::open(store)?)?;
            validate_etcd(&entries)?;
            Ok(entries.len() as u64)
        }
        #[cfg(feature = "redis")]
        Backend::Redis => redis::count(store),
        #[allow(unreachable_patterns)]
        _ => unreachable!("embedded storage handled by caller"),
    }
}

pub(super) async fn restore(options: &Options, store: &Path, force: bool) -> Result<()> {
    match options.storage_backend {
        Backend::Etcd => {
            let entries: Vec<EtcdEntry> = serde_json::from_reader(File::open(store)?)?;
            let (client, endpoint, current) = etcd_range(options).await?;
            ensure!(
                force || current.is_empty(),
                "etcd already contains state; use --force to replace it"
            );
            let keys: BTreeSet<_> = entries.iter().map(|entry| &entry.key).collect();
            let mut ops: Vec<_> = current
                .iter()
                .filter(|entry| !keys.contains(&entry.key))
                .map(|entry| json!({"request_delete_range": {"key": entry.key}}))
                .collect();
            ops.extend(
                entries
                    .iter()
                    .map(|entry| json!({"request_put": {"key": entry.key, "value": entry.value}})),
            );
            // One transaction or no change. etcd enforces its configured limits.
            let request = json!({
                "compare": if force {
                    Vec::new()
                } else {
                    vec![json!({
                        "key": BASE64.encode("/registry/"),
                        "range_end": BASE64.encode("/registry0"),
                        "target": "VERSION",
                        "result": "EQUAL",
                        "version": "0"
                    })]
                },
                "success": ops
            });
            let response = etcd_post(&client, &endpoint, "/v3/kv/txn", &request)
                .await
                .context("etcd restore transaction failed; inspect etcd before retrying")?;
            ensure!(
                response.get("succeeded").and_then(Value::as_bool) == Some(true),
                "etcd restore comparison failed"
            );
            Ok(())
        }
        #[cfg(feature = "redis")]
        Backend::Redis => redis::restore(options, store, force),
        #[allow(unreachable_patterns)]
        _ => unreachable!("embedded storage handled by caller"),
    }
}

#[cfg(feature = "redis")]
mod redis {
    use super::*;
    use crate::backup::Checked;
    use std::io::Write;
    use std::process::{Command, Stdio};

    // Read and write the raw Rhino namespace, not other Redis application keys.
    // Redis serializes the script with other commands. Rhino keys have no TTL.
    const DUMP: &str = r#"
        local entries = {}
        for _, key in ipairs(redis.call('KEYS', '{rhino}:*')) do
            if redis.call('PTTL', key) ~= -1 then
                return redis.error_reply('Rhino key unexpectedly has an expiration')
            end
            local dump = redis.call('DUMP', key)
            local hex = dump:gsub('.', function(c) return string.format('%02x', c:byte()) end)
            table.insert(entries, {key, hex})
        end
        if #entries == 0 then return '[]' end
        return cjson.encode(entries)
    "#;

    const RESTORE: &str = r#"
        local old = redis.call('KEYS', '{rhino}:*')
        if #old > 0 and ARGV[1] ~= 'force' then
            return redis.error_reply('Redis already contains state; use --force to replace it')
        end
        local entries = cjson.decode(ARGV[3])
        local staged = {}
        for i, entry in ipairs(entries) do
            local temporary = '{rhino}-restore:' .. ARGV[2] .. ':' .. i
            local dump = entry[2]:gsub('..', function(hex) return string.char(tonumber(hex, 16)) end)
            local result = redis.pcall('RESTORE', temporary, 0, dump)
            if type(result) == 'table' and result.err then
                for _, key in ipairs(staged) do redis.call('DEL', key) end
                return result
            end
            staged[i] = temporary
        end
        for _, key in ipairs(old) do redis.call('DEL', key) end
        for i, entry in ipairs(entries) do redis.call('RENAME', staged[i], entry[1]) end
        return 'OK'
    "#;

    fn cli(options: &Options) -> Result<Command> {
        let mut url =
            reqwest::Url::parse(&options.redis_url).map_err(|_| anyhow!("invalid Redis URL"))?;
        ensure!(
            matches!(url.scheme(), "redis" | "rediss"),
            "expected a redis:// or rediss:// URL"
        );
        let executable = ["redis-cli", "valkey-cli"]
            .into_iter()
            .find(|name| {
                std::env::var_os("PATH").is_some_and(|path| {
                    std::env::split_paths(&path).any(|dir| dir.join(name).is_file())
                })
            })
            .context("install redis-cli or valkey-cli for Redis backups")?;
        let mut command = Command::new("timeout");
        command.args(["35s", executable]);
        // redis-cli decodes URL escapes. Keep the password out of the argv by
        // transferring it to REDISCLI_AUTH instead.
        if let Some(password) = url.password() {
            command.env("REDISCLI_AUTH", decode_url_value(password)?);
            url.set_password(None)
                .map_err(|_| anyhow!("invalid Redis URL"))?;
        }
        if !url.username().is_empty() {
            command.arg("--user").arg(decode_url_value(url.username())?);
            url.set_username("")
                .map_err(|_| anyhow!("invalid Redis URL"))?;
        }
        command.args(["-e", "--raw", "-u", url.as_str()]);
        Ok(command)
    }

    fn decode_url_value(text: &str) -> Result<std::ffi::OsString> {
        use std::os::unix::ffi::OsStringExt;

        let mut decoded = Vec::new();
        let mut rest = text.as_bytes();
        while let Some((&byte, tail)) = rest.split_first() {
            rest = tail;
            if byte == b'%' {
                ensure!(rest.len() >= 2, "invalid Redis password encoding");
                let hex = std::str::from_utf8(&rest[..2])?;
                decoded
                    .push(u8::from_str_radix(hex, 16).context("invalid Redis password encoding")?);
                rest = &rest[2..];
            } else {
                decoded.push(byte);
            }
        }
        ensure!(!decoded.contains(&0), "invalid Redis password");
        Ok(std::ffi::OsString::from_vec(decoded))
    }

    pub(super) fn snapshot(options: &Options, output: &Path) -> Result<u64> {
        let bytes = cli(options)?.args(["EVAL", DUMP, "0"]).checked()?.stdout;
        let count = validate(&bytes)?;
        std::fs::write(output, bytes)?;
        Ok(count)
    }

    pub(super) fn count(store: &Path) -> Result<u64> {
        validate(&std::fs::read(store)?)
    }

    fn validate(bytes: &[u8]) -> Result<u64> {
        let entries: Vec<(String, String)> = serde_json::from_slice(bytes)?;
        let mut keys = BTreeSet::new();
        for (key, dump) in &entries {
            ensure!(
                key.starts_with("{rhino}:") && keys.insert(key),
                "invalid or duplicate Redis backup key"
            );
            ensure!(
                !dump.is_empty()
                    && dump.len().is_multiple_of(2)
                    && dump.bytes().all(|b| b.is_ascii_hexdigit()),
                "invalid Redis backup payload"
            );
        }
        Ok(entries.len() as u64)
    }

    pub(super) fn restore(options: &Options, store: &Path, force: bool) -> Result<()> {
        let token = tempfile::NamedTempFile::new()?;
        let token = token.path().file_name().unwrap().to_string_lossy();
        let mut child = cli(options)?
            .args([
                "-x",
                "EVAL",
                RESTORE,
                "0",
                if force { "force" } else { "" },
                &token,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("run redis-cli")?;
        let sent = child
            .stdin
            .take()
            .unwrap()
            .write_all(&std::fs::read(store)?);
        let output = child.wait_with_output()?;
        ensure!(
            output.status.success(),
            "Redis restore failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        sent?;
        ensure!(output.stdout == b"OK\n", "Redis did not confirm restore");
        Ok(())
    }
}
