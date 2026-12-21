# ADR-0001: Versioning Scheme and Kubernetes Compatibility Mapping

- **Status:** Proposed
- **Date:** 2026-12-18
- **Issue:** [#296](https://github.com/calfonso/rusternetes/issues/296)
- **Milestone:** [Release Tooling and Strategy](https://github.com/calfonso/rusternetes/milestone/1)

## Context

Rusternetes currently sets `[workspace.package].version = "0.1.0"` and `[workspace.metadata.kubernetes].version = "1.37.2"` in the root `Cargo.toml`, with no git tags, published releases, or documented release policy.

Before building automated release pipelines (container images, binary tarballs, changelogs, installers, and packaging), we need a consistent, durable strategy for:

1. How Rusternetes releases are numbered and tagged.
2. How Rusternetes release versions map to the targeted upstream Kubernetes version (`v1.37.2` today).
3. What release channels exist and how upstream Kubernetes updates trigger new releases.
4. How `Cargo.toml`, git tags, OCI image tags, and runtime `/version` endpoints stay synchronized.

### Existing Codebase Constraints

- The Kubernetes compatibility version is already centralized in `Cargo.toml` under `[workspace.metadata.kubernetes].version` and compiled into `crates/common/src/kubernetes_version.rs` via `crates/common/build.rs`.
- Upstream Kubernetes clients and conformance tooling (Sonobuoy, `kubectl`, Helm) inspect `/version`, OpenAPI `info.version`, and kubelet `nodeInfo` and expect a valid Kubernetes version string (`v1.37.2`, `major: "1"`, `minor: "37"`).
- All 10 crates in the workspace inherit `version.workspace = true` from `[workspace.package].version`.
- The repository follows Conventional Commits (`feat:`, `fix:`, `docs:`, `refactor:`, `chore:`), enabling automated SemVer bumping and changelog generation.

## Decision Drivers

- **Ecosystem compatibility:** Tags and versions should work cleanly without escaping or mangling across Git, Cargo (`Cargo.toml` / crates.io), OCI registries (GHCR), `.deb`/`.rpm` packages, Homebrew, and Rust release automation tools (`release-plz`, `release-please`, `git-cliff`, `cargo-dist`).
- **Pre-1.0 clarity:** Rusternetes is an evolving `0.x` project with its own subsystems (embedded SQLite/Redis/redb storage, daemonless `youki` runtime, Web Console, CLI flags) that change independently of upstream Kubernetes releases.
- **Unambiguous Kubernetes compatibility:** Operators and tooling must be able to determine immediately which Kubernetes release a given Rusternetes release targets and conforms to.
- **Low maintenance overhead:** Cutting a release should require updating a single source of truth rather than hand-editing version strings across multiple files.

## Options Considered

### Option A: Independent SemVer (`vX.Y.Z`) + Centralized Kubernetes Compatibility Mapping (Recommended)

Rusternetes versions itself using standard [Semantic Versioning 2.0.0](https://semver.org/) (`v0.1.0`, `v0.2.0`, `v1.0.0`), independent of the upstream Kubernetes version. The targeted Kubernetes version continues to live in `[workspace.metadata.kubernetes].version` and is surfaced explicitly in:

- Runtime Kubernetes API surfaces (`/version`, OpenAPI, `nodeInfo`) as `v1.37.2` / `v1.37.2-rusternetes`
- Binary `--version` output (showing both Rusternetes version and Kubernetes compatibility version)
- OCI image labels (`org.rusternetes.kubernetes.version=1.37.2`)
- GitHub Release notes, `CHANGELOG.md`, and the compatibility matrix in `docs/RELEASING.md`

**Pros:**
- Valid SemVer everywhere with zero tag mangling: OCI/Docker tags, Git tags, `Cargo.toml`, `.deb`/`.rpm`, Homebrew, and crates.io all use the exact same version string.
- Accurately reflects Rusternetes's `0.x` maturity and lets breaking changes to Rusternetes-specific interfaces (CLI flags, storage backends, Web Console) be communicated cleanly via SemVer.
- Matches the separation already implemented in `Cargo.toml` (`workspace.package.version` vs. `workspace.metadata.kubernetes.version`).
- Works out of the box with Conventional Commits release automation (`release-plz`, `release-please`, `git-cliff`).

**Cons:**
- A tag like `v0.2.0` does not encode the Kubernetes version in the tag string itself; users check the release notes, compatibility table, `--version`, or OCI labels.

### Option B: Kubernetes-Aligned Versioning (`v1.37.2+rusternetes.1`, k3s/k0s style)

Encode the Kubernetes version directly in the release tag using SemVer build metadata (`+rusternetes.N`).

**Pros:**
- The targeted Kubernetes version is immediately visible in the git tag.
- Familiar to operators coming from k3s or k0s.

**Cons:**
- **OCI tag incompatibility:** Docker/OCI image tags forbid `+`, forcing mangling to `v1.37.2-rusternetes.1`—which SemVer parsers interpret as a *pre-release* lower than `v1.37.2`.
- **Cargo/SemVer friction:** Cargo treats `+build` metadata as non-significant for version precedence, breaking crate dependency resolution and automated SemVer tooling if multiple Rusternetes releases target the same Kubernetes patch version.
- **Misleading maturity signal:** Starting at `v1.37.x` obscures Rusternetes's `0.x` stability guarantees and makes it hard to signal Rusternetes-specific breaking changes (CLI, storage format, config schema).

### Option C: Calendar Versioning (`vYYYY.MM.N`)

Version releases by year and month (e.g., `v2026.12.0`).

**Pros:**
- Simple time-based cadence.

**Cons:**
- Does not communicate breaking vs. backwards-compatible changes.
- Poor fit for Cargo workspace versioning and Rust library consumers expecting SemVer.

## Decision

Adopt **Option A: Independent SemVer (`vX.Y.Z`) with Centralized Kubernetes Compatibility Mapping**.

### 1. Version & Tag Conventions

| Surface | Format | Example |
|---|---|---|
| Git tag (stable) | `vMAJOR.MINOR.PATCH` | `v0.1.0` |
| Git tag (pre-release) | `vMAJOR.MINOR.PATCH-(alpha\|beta\|rc).N` | `v0.2.0-rc.1` |
| `Cargo.toml` (`[workspace.package].version`) | `MAJOR.MINOR.PATCH[-(alpha\|beta\|rc).N]` (no `v` prefix) | `0.1.0` |
| `Cargo.toml` (`[workspace.metadata.kubernetes].version`) | `K8S_MAJOR.K8S_MINOR.K8S_PATCH` | `1.37.2` |
| OCI container tags (stable) | `vX.Y.Z`, `vX.Y`, `latest` | `v0.1.0`, `v0.1`, `latest` |
| OCI container tags (pre-release) | `vX.Y.Z-rc.N` (never updates `vX.Y` or `latest`) | `v0.2.0-rc.1` |
| OCI container tags (`main` branch) | `edge`, `sha-<short>` | `edge`, `sha-79d24d9` |
| OCI Kubernetes compatibility label | `org.rusternetes.kubernetes.version` | `1.37.2` |
| K8s `/version` `gitVersion` | `v<K8S_VERSION>` (unchanged for upstream client compat) | `v1.37.2` |
| Kubelet `nodeInfo` | `v<K8S_VERSION>-rusternetes` | `v1.37.2-rusternetes` |

### 2. SemVer Semantics (Pre-1.0 vs. Post-1.0)

- **During `0.x.y`:**
  - `MINOR` (`0.X.0`): New features, breaking changes to Rusternetes CLI/config/storage, or upstream Kubernetes minor-version upgrades (e.g., `1.37` → `1.38`).
  - `PATCH` (`0.x.Y`): Bug fixes, security fixes, conformance fixes, and upstream Kubernetes patch-version updates (e.g., `1.37.2` → `1.37.3`) that do not break Rusternetes interfaces.
- **Starting at `1.0.0`:** Strict SemVer 2.0.0 (`MAJOR` for breaking changes, `MINOR` for backwards-compatible features and Kubernetes minor upgrades, `PATCH` for bug/security fixes and Kubernetes patch updates).

### 3. Release Channels

1. **`edge` (Development / Nightly):** Automated builds from `main` (container images tagged `:edge` and `:sha-<short>`). No stability or upgrade guarantees.
2. **`pre-release` (`-alpha.N`, `-beta.N`, `-rc.N`):** Tagged releases used to validate major features, storage migrations, or Kubernetes minor-version upgrades before promoting to stable. Marked as GitHub Pre-releases; never advance `:latest`.
3. **`stable` (`vX.Y.Z`):** Curated releases that pass CI, release smoke tests, and documented Kubernetes conformance verification.

### 4. Kubernetes Version Tracking & Support Policy

- **Upstream Kubernetes patch updates (`1.37.x`):** Update `[workspace.metadata.kubernetes].version` in `Cargo.toml`, re-run conformance, and include in the next Rusternetes patch or minor release.
- **Upstream Kubernetes minor upgrades (`1.37` → `1.38`):** Tracked on a dedicated branch/PR, validated via at least one `-rc.N` pre-release against the official Kubernetes conformance suite, and shipped as a Rusternetes `MINOR` bump.
- **Support window:**
  - During `0.x`: Only the latest minor release line (`0.X.y`) receives bug and security fixes.
  - Upon `1.0.0`: Expand to supporting the current minor release (`N`) and previous minor release (`N-1`) for critical bug and security fixes.

## Consequences

### Positive
- Unblocks downstream Milestone #1 issues ([#297](https://github.com/calfonso/rusternetes/issues/297), [#300](https://github.com/calfonso/rusternetes/issues/300), [#301](https://github.com/calfonso/rusternetes/issues/301), [#302](https://github.com/calfonso/rusternetes/issues/302)) with unambiguous tag, Cargo, and OCI conventions.
- Keeps `/version` and kubelet `nodeInfo` 100% compatible with Sonobuoy, upstream `kubectl`, and Helm without tying Rusternetes's project version to `1.37.x`.
- Enables clean automation via Conventional Commits without custom version-mangling scripts.

### Trade-offs & Follow-Up
- Build metadata stamping ([#304](https://github.com/calfonso/rusternetes/issues/304)) should ensure `--version` and `/version` (`gitCommit`) display the Rusternetes release version alongside the Kubernetes compatibility version so users can always inspect both from a running cluster.
- `docs/RELEASING.md` must maintain the Rusternetes ↔ Kubernetes compatibility table as part of every release cut.

## Open Questions for Review

1. **Option A vs. Option B:** Do maintainers agree with independent SemVer (`v0.1.0` + K8s compatibility mapping), or is k3s-style (`v1.37.2+rusternetes.1`) strongly preferred despite OCI tag mangling and Cargo SemVer constraints?
2. **`edge` build cadence:** Should `:edge` container images build on every merge to `main` or on a nightly schedule to manage CI runner time?
3. **Kubernetes version alias tags on GHCR:** Beyond OCI labels, should stable images also publish a convenience tag like `v0.1.0-k8s1.37` or keep tags strictly `v0.1.0` / `v0.1` / `latest`?
