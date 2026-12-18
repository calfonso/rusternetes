# Official Release Artifact & Feature Matrix

> **Status:** Proposal aligned with [ADR-0002: Official Release Artifact and Feature Matrix](adr/0002-release-artifact-and-feature-matrix.md) ([#297](https://github.com/calfonso/rusternetes/issues/297)). Automated publishing workflows are tracked under [Milestone #1: Release Tooling and Strategy](https://github.com/calfonso/rusternetes/milestone/1).

This document is the single source of truth for which container images, binary archives, target platforms, and Cargo features are built and supported in official Rusternetes releases.

## Container Images (GHCR)

All official container images are published to GitHub Container Registry as multi-arch OCI manifests supporting **`linux/amd64`** and **`linux/arm64`**.

| Image | Binary | Cargo Features | Included Assets / Runtime Deps |
|---|---|---|---|
| `ghcr.io/calfonso/rusternetes` | `rusternetes` | `sqlite,redis,redb` | Web Console (`/app/console`), CA certs |
| `ghcr.io/calfonso/rusternetes-api-server` | `api-server` | *(default: etcd)* | Web Console (`/app/console`), CA certs |
| `ghcr.io/calfonso/rusternetes-scheduler` | `scheduler` | *(default: etcd)* | CA certs |
| `ghcr.io/calfonso/rusternetes-controller-manager` | `controller-manager` | *(default: etcd)* | CA certs |
| `ghcr.io/calfonso/rusternetes-kubelet` | `kubelet` | *(default: etcd)* | Checksum-verified CNI plugins, `iproute2`, `iptables`, CA certs |
| `ghcr.io/calfonso/rusternetes-kube-proxy` | `kube-proxy` | *(default: etcd)* | `iptables`, `iproute2`, CA certs |
| `ghcr.io/calfonso/rusternetes-kubectl` | `kubectl` | *(default)* | CA certs |

> **All-in-one storage selection:** The `ghcr.io/calfonso/rusternetes` image compiles `etcd`, `sqlite`, `redis`, and `redb` support into a single binary. Select the backend at runtime with `--storage-backend <sqlite|redis|redb|etcd>`.

## Standalone Binary Archives (GitHub Releases)

Every release publishes compressed tarballs along with a `SHA256SUMS` manifest.

### Archive Naming Convention

```text
<artifact>-<version>-<target>.tar.gz
```

Example for `v0.1.0`:
- `rusternetes-v0.1.0-x86_64-unknown-linux-gnu.tar.gz`
- `rusternetes-kubectl-v0.1.0-aarch64-apple-darwin.tar.gz`
- `rusternetes-components-v0.1.0-x86_64-unknown-linux-gnu.tar.gz`
- `SHA256SUMS`

### Release Matrix by Target Triple

| Artifact | Contents | Target Triples | Cargo Features |
|---|---|---|---|
| **`rusternetes`** *(Linux)* | `rusternetes`, `rusternetes-youki-shim`, `LICENSE`, `README.md` | `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` | `sqlite,redis,redb,youki` |
| **`rusternetes`** *(macOS)* | `rusternetes`, `LICENSE`, `README.md` | `aarch64-apple-darwin`, `x86_64-apple-darwin` | `sqlite,redis,redb` |
| **`rusternetes-kubectl`** | `rusternetes-kubectl`, `LICENSE`, `README.md` | `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `aarch64-apple-darwin`, `x86_64-apple-darwin` | *(default)* |
| **`rusternetes-components`** *(Linux)* | `api-server`, `scheduler`, `controller-manager`, `kubelet`, `kube-proxy`, `rusternetes-youki-shim`, `LICENSE`, `README.md` | `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` | Default (`etcd`), plus `youki` on `kubelet` |

> **Why `rusternetes-kubectl`?** Standalone archives and OS packages name the CLI binary `rusternetes-kubectl` so installing Rusternetes does not overwrite or shadow an existing upstream Kubernetes `kubectl` binary on your `PATH`.

## Platform Support Tiers

| Tier | Platforms | Guarantee |
|---|---|---|
| **Tier 1** | `x86_64-unknown-linux-gnu` (`linux/amd64`), `aarch64-unknown-linux-gnu` (`linux/arm64`), `aarch64-apple-darwin` | Built, smoke-tested in CI, and published on every release tag |
| **Tier 2** | `x86_64-apple-darwin` | Built and published on every release tag; best-effort runtime verification |
| **Future / Out of Scope for `v0.1.0`** | `*-unknown-linux-musl`, `x86_64-pc-windows-msvc` (`kubectl` only) | Tracked as post-`v0.1.0` enhancements |

## Cargo Feature Policy

| Feature | Included in Official Releases? | Notes |
|---|---|---|
| `etcd` *(always enabled)* | Yes (all server artifacts) | Works with `etcd`, external `rhino-server`, and `rusternetes --serve-etcd` |
| `sqlite`, `redis`, `redb` | Yes (`rusternetes` all-in-one) | Runtime-selectable via `--storage-backend` |
| `youki` | Yes (Linux native archives) | Requires Linux, root, and cgroup v2; ships with `rusternetes-youki-shim` |
| `aws`, `gcp`, `azure` | No (`v0.1.0`) | Build from source with `--features aws` if needed |
| `otlp`, `tracing-full` | No (`v0.1.0`) | Build from source if OTLP export is needed; under evaluation for future releases |
| `jaeger` | No | Deprecated upstream (`opentelemetry-jaeger`) |
| `rustcrypto` | **Never** | Experimental / unaudited crypto provider; official releases use `aws-lc-rs` |

## Building Custom Feature Combinations

If you need a feature excluded from official release binaries (such as `aws` cloud provider integration or `otlp` tracing), build from source with `--locked`:

```bash
# Example: controller-manager with AWS cloud provider support
cargo build --release --locked -p rusternetes-controller-manager --features aws

# Example: all-in-one with embedded redb only
cargo build --release --locked -p rusternetes --no-default-features --features redb
```
