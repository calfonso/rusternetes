# ADR-0002: Official Release Artifact and Feature Matrix

- **Status:** Proposed
- **Date:** 2026-12-18
- **Issue:** [#297](https://github.com/calfonso/rusternetes/issues/297)
- **Milestone:** [Release Tooling and Strategy](https://github.com/calfonso/rusternetes/milestone/1)
- **Related:** [ADR-0001: Versioning Scheme and Kubernetes Compatibility Mapping](0001-versioning-and-release-strategy.md) ([#296](https://github.com/calfonso/rusternetes/issues/296))

## Context

The Rusternetes Cargo workspace compiles **8 binaries** across 7 crates (`rusternetes`, `api-server`, `scheduler`, `controller-manager`, `kubelet`, `rusternetes-youki-shim`, `kube-proxy`, `kubectl`) and exposes multiple optional Cargo features across storage backends (`sqlite`, `redis`, `redb`), container runtimes (`youki`), cloud providers (`aws`, `gcp`, `azure`), observability (`otlp`, `jaeger`, `tracing-full`), and cryptography (`rustcrypto`).

Without an explicit release matrix:
- Container ([#300](https://github.com/calfonso/rusternetes/issues/300)) and binary ([#301](https://github.com/calfonso/rusternetes/issues/301)) release pipelines risk either combinatorial build explosions (building separate images/tarballs for every storage backend × platform) or inconsistent feature flags across artifacts.
- Shipping `crates/kubectl` as a standalone binary named `kubectl` risks colliding with or overwriting upstream Kubernetes `kubectl` on user machines and in package managers such as Homebrew.
- Experimental or deprecated features (`rustcrypto`, `jaeger`) could accidentally be compiled into official release artifacts.

### Existing Codebase Facts

- **Additive storage features:** In `crates/storage/src/lib.rs`, `etcd` and `memory` are always compiled in, while `sqlite`, `redis` (via `rhino`), and `redb` (via `tunnr-etcd`) are **additive, non-mutually-exclusive** feature flags selected at runtime via `--storage-backend`.
- **Platform-specific features & binaries:**
  - `youki` (daemonless `libcontainer` backend) and its helper binary `rusternetes-youki-shim` require Linux + root + cgroup v2 (`nix`, `libcontainer`).
  - `kube-proxy` manages Linux `iptables`/`nftables` rules and is Linux-only at runtime.
  - `kubectl` and the all-in-one `rusternetes` binary (when using a Docker/Podman socket with `--disable-proxy`) are useful on macOS as well as Linux.
- **Excluded / non-production features:**
  - `rustcrypto` is explicitly documented in `crates/common/Cargo.toml` as `EXPERIMENTAL, NOT FOR PRODUCTION` (`rustls-rustcrypto 0.1.0-pre.0`, unaudited, no post-quantum key exchange).
  - `jaeger` pulls in `opentelemetry-jaeger`, which is deprecated upstream.
  - `gcp` and `azure` in `crates/cloud-providers/Cargo.toml` are currently empty stubs, while `aws` pulls in heavy AWS SDK crates (`aws-config`, `aws-sdk-ec2`, `aws-sdk-elasticloadbalancingv2`).

## Decision Drivers

- **Keep the build matrix lean:** Minimize CI build time and artifact sprawl while letting users pick their storage backend at runtime.
- **Zero surprise collisions:** Installing Rusternetes tools must not overwrite a user's existing upstream `kubectl`.
- **Production safety by default:** Official release artifacts must only include production-ready crypto (`aws-lc-rs`) and non-deprecated dependencies.
- **Clear contract for downstream issues:** Provide exact image names, tarball names, target triples, and Cargo feature sets for GHCR publishing ([#300](https://github.com/calfonso/rusternetes/issues/300)), GitHub Releases ([#301](https://github.com/calfonso/rusternetes/issues/301)), installers ([#307](https://github.com/calfonso/rusternetes/issues/307)), and OS packaging ([#308](https://github.com/calfonso/rusternetes/issues/308)).

## Options Considered

### 1. Storage Backend Packaging Strategy

- **Option 1A (Recommended): Single multi-backend artifact (`sqlite,redis,redb` + always-on `etcd`)**
  - Compile all production storage backends into the official `rusternetes` all-in-one binary/image so users choose at runtime (`--storage-backend sqlite|redis|redb|etcd`).
  - Keep standalone multi-container control-plane images (`api-server`, `scheduler`, `controller-manager`, `kubelet`, `kube-proxy`) on default features (`etcd` — compatible with external `etcd`, `rhino-server`, or `rusternetes --serve-etcd` over gRPC).
  - **Pros:** 1 all-in-one image/tarball per architecture instead of 4; matches how `Dockerfile.all-in-one` already supports `CARGO_FEATURES=sqlite,redis`; zero matrix explosion.
  - **Cons:** Slightly larger all-in-one binary size than a single-backend build.
- **Option 1B: Separate artifacts per storage backend (`-sqlite`, `-redis`, `-redb`, `-etcd`)**
  - **Pros:** Minimally sized single-purpose binaries.
  - **Cons:** 3–4× CI build time, storage, and release asset clutter; confusing download UX.

### 2. `kubectl` Release Binary Naming

- **Option 2A (Recommended): Ship as `rusternetes-kubectl` in release archives and package managers**
  - Package the binary as `rusternetes-kubectl` inside release tarballs, `.deb`/`.rpm` packages, and Homebrew formulas (users who want it as their primary `kubectl` can symlink or alias it). Keep the OCI container entrypoint image as `ghcr.io/calfonso/rusternetes-kubectl`.
  - **Pros:** Never overwrites or shadows an existing upstream `kubectl` installation on `/usr/local/bin` or via Homebrew; unambiguous in bug reports and scripts.
  - **Cons:** Differs slightly from the internal Cargo `[[bin]] name = "kubectl"` unless the bin target is also renamed or copied during packaging.
- **Option 2B: Ship as `kubectl`**
  - **Pros:** Drop-in command name without aliasing.
  - **Cons:** Breaks Homebrew formulas and Linux system packages where upstream `kubectl` already owns `/usr/bin/kubectl` or `$(brew --prefix)/bin/kubectl`.
- **Option 2C: Subcommand only (`rusternetes kubectl ...`)**
  - **Pros:** Single binary UX (similar to `k3s kubectl`).
  - **Cons:** Forces CLI-only users (e.g., macOS developers connecting to a remote Linux cluster) to download the full server binary. Can still be added later as a convenience alongside Option 2A.

### 3. Linux C Library Target (`gnu` vs. `musl`)

- **Option 3A (Recommended for the initial release): `gnu` targets (`x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`) built on an older glibc baseline (e.g., Ubuntu 22.04 / Debian Bookworm)**
  - **Pros:** Smooth compilation for C-backed dependencies (`aws-lc-rs`, SQLite via `rhino`, `bollard`/TLS) and standard dynamic linking across modern Linux distributions.
  - **Cons:** Requires glibc ≥ build-host version on target Linux hosts.
- **Option 3B: Static `musl` targets (`*-unknown-linux-musl`)**
  - **Pros:** Fully static binaries suitable for `scratch` containers and Alpine hosts.
  - **Cons:** Additional cross-compilation complexity with `aws-lc-rs` and SQLite C toolchains; can be added as a follow-up once the initial `gnu` pipelines are stable.

## Decision

Adopt **Options 1A, 2A, and 3A** as the official artifact and feature matrix for
the initial release. Release tags follow [ADR-0001](0001-versioning-and-release-strategy.md).

### 1. Official Container Images (GHCR)

Published as multi-arch OCI manifests for **`linux/amd64`** and **`linux/arm64`**:

| Image Repository | Binary | Cargo Features | Notes |
|---|---|---|---|
| `ghcr.io/calfonso/rusternetes` | `rusternetes` | `sqlite,redis,redb` | Primary all-in-one image (includes Web Console at `/app/console`) |
| `ghcr.io/calfonso/rusternetes-api-server` | `api-server` | *(default: etcd)* | Includes Web Console at `/app/console` |
| `ghcr.io/calfonso/rusternetes-scheduler` | `scheduler` | *(default: etcd)* | Multi-container control plane |
| `ghcr.io/calfonso/rusternetes-controller-manager` | `controller-manager` | *(default: etcd)* | Multi-container control plane |
| `ghcr.io/calfonso/rusternetes-kubelet` | `kubelet` | *(default: etcd)* | Includes verified CNI plugins |
| `ghcr.io/calfonso/rusternetes-kube-proxy` | `kube-proxy` | *(default: etcd)* | Requires `CAP_NET_ADMIN` / host network |
| `ghcr.io/calfonso/rusternetes-kubectl` | `kubectl` | *(default)* | Lightweight CLI container |

*Note on `rhino`:* Standalone `rhino-server` images belong to the `calfonso/rhino` repository rather than Rusternetes releases (see [#298](https://github.com/calfonso/rusternetes/issues/298)).

Use the OCI spelling of the release tag (`v1.37.2-rusternetes.1` for
`v1.37.2+rusternetes.1`). See the [release matrix](../RELEASE_MATRIX.md#image-tags)
for image reference examples by channel.

### 2. Official Standalone Binary Archives (GitHub Releases)

Archive filenames and `SHA256SUMS` entries use the full Git release tag
as `<git-tag>`, including the `v` prefix and `+rusternetes.N` suffix.

| Archive Pattern | Contents | Target Triples | Cargo Features |
|---|---|---|---|
| `rusternetes-<git-tag>-<target>.tar.gz` | `rusternetes`, `rusternetes-youki-shim` *(Linux only)*, `LICENSE`, `README.md` | `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` | `sqlite,redis,redb,youki` |
| `rusternetes-<git-tag>-<target>.tar.gz` | `rusternetes`, `LICENSE`, `README.md` | `aarch64-apple-darwin`, `x86_64-apple-darwin` | `sqlite,redis,redb` |
| `rusternetes-kubectl-<git-tag>-<target>.tar.gz` | `rusternetes-kubectl`, `LICENSE`, `README.md` | `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `aarch64-apple-darwin`, `x86_64-apple-darwin` | *(default)* |
| `rusternetes-components-<git-tag>-<target>.tar.gz` | `api-server`, `scheduler`, `controller-manager`, `kubelet`, `kube-proxy`, `rusternetes-youki-shim`, `LICENSE`, `README.md` | `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` | Default (`etcd`) + `youki` on `kubelet` |
| `SHA256SUMS` | SHA-256 checksums for all release archives | *(all)* | — |

### 3. Feature Support Classification

| Feature | Release Status | Rationale |
|---|---|---|
| `etcd` (built-in) | **Included (all server artifacts)** | Core Kubernetes storage backend; also speaks gRPC to `rhino-server` and `rusternetes --serve-etcd` |
| `sqlite`, `redis`, `redb` | **Included (all-in-one)** | Additive backends selected via `--storage-backend`; avoids multiplying release artifacts |
| `youki` | **Included (Linux native archives)** | Enables bare-metal daemonless Linux clusters; omitted from macOS and container images |
| `aws`, `gcp`, `azure` | **Excluded from the initial release** | Heavy SDK footprint (`aws`) or stub implementations (`gcp`/`azure`); build from source or add a dedicated flavor in a later release |
| `otlp`, `tracing-full` | **Excluded from the initial release (under evaluation)** | Keep initial release lean; revisit adding `otlp` once tracing defaults stabilize |
| `jaeger` | **Excluded** | Upstream `opentelemetry-jaeger` crate is deprecated |
| `rustcrypto` | **Explicitly excluded** | Marked experimental / unaudited / not for production in `Cargo.toml` |

### 4. Platform Support Tiers

- **Tier 1 (Built, smoke-tested, and released on every tag):**
  - `x86_64-unknown-linux-gnu` / `linux/amd64` (all binaries + OCI images)
  - `aarch64-unknown-linux-gnu` / `linux/arm64` (all binaries + OCI images)
  - `aarch64-apple-darwin` (`rusternetes-kubectl`, `rusternetes` all-in-one)
- **Tier 2 (Built and released on every tag; best-effort runtime verification):**
  - `x86_64-apple-darwin` (`rusternetes-kubectl`, `rusternetes` all-in-one)
- **Out of Scope for the Initial Release (Future Consideration):**
  - `*-unknown-linux-musl` static builds (candidate follow-up for `distroless`/`scratch` images)
  - `x86_64-pc-windows-msvc` (candidate follow-up for `rusternetes-kubectl` CLI only)

## Consequences

### Positive
- Establishes a compact, predictable artifact set: 7 multi-arch GHCR images and 10 GitHub Release tarballs (+ `SHA256SUMS`) per release.
- Eliminates risk of clobbering upstream `kubectl` when installing Rusternetes archives, `.deb`/`.rpm` packages, or Homebrew formulas.
- Gives `#299`, `#300`, `#301`, `#307`, and `#308` an authoritative specification to implement against.

### Trade-offs & Follow-Up
- Bundling `sqlite,redis,redb` into `rusternetes` slightly increases binary size compared to a single-backend build; we can monitor binary sizes in CI and revisit if needed.
- Web Console (`console/dist`) bundling for standalone binary archives is tracked separately in [#305](https://github.com/calfonso/rusternetes/issues/305).
- Enabling `youki` in Linux native archives requires verifying that `libcontainer` / `oci-image` cross-compile cleanly on `aarch64-unknown-linux-gnu` during [#301](https://github.com/calfonso/rusternetes/issues/301).

## Open Questions for Review

1. **Standalone component storage features:** Should multi-container component images (`api-server`, `scheduler`, `controller-manager`, `kubelet`, `kube-proxy`) stay on default `etcd` only (talking to `etcd` or `rhino-server` over gRPC), or also compile `sqlite,redis,redb`?
2. **`kubectl` binary naming:** Confirm packaging as `rusternetes-kubectl` (vs. `kubectl`), and whether to also rename the Cargo binary or handle renaming only during release packaging.
3. **`youki` in Linux release archives:** Should `youki` be compiled into the default Linux `rusternetes` tarball (shipping alongside `rusternetes-youki-shim`), or published as a separate `rusternetes-youki` archive if cross-compilation adds friction?
4. **macOS all-in-one binary:** Should the initial release ship both `rusternetes` and `rusternetes-kubectl` for macOS, or start with `rusternetes-kubectl` only on macOS?
