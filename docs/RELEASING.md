# Releasing Rusternetes

> **Status:** Proposal aligned with [ADR-0001: Versioning Scheme and Kubernetes Compatibility Mapping](adr/0001-versioning-and-release-strategy.md) ([#296](https://github.com/calfonso/rusternetes/issues/296)). Release automation workflows referenced below are tracked under [Milestone #1: Release Tooling and Strategy](https://github.com/calfonso/rusternetes/milestone/1).

This document defines how Rusternetes versions releases, maps them to upstream Kubernetes versions, manages release channels, and cuts new releases.

## Versioning Policy

Rusternetes uses [Semantic Versioning 2.0.0](https://semver.org/) (`vMAJOR.MINOR.PATCH`) independently of the upstream Kubernetes version it targets.

### Single Source of Truth

All version metadata is centralized in the root [`Cargo.toml`](../Cargo.toml):

- **`[workspace.package].version`** — The Rusternetes release version (e.g., `0.1.0`). All workspace crates inherit this via `version.workspace = true`.
- **`[workspace.metadata.kubernetes].version`** — The targeted upstream Kubernetes compatibility version (e.g., `1.37.2`). `crates/common/build.rs` reads this at compile time and exports it to `/version`, OpenAPI discovery, `kubectl version`, and kubelet `nodeInfo`.

Never hardcode version strings in source files, Dockerfiles, or scripts.

### Pre-1.0 vs. Post-1.0 Rules

| Bump | Pre-1.0 (`0.x.y`) | Post-1.0 (`1.x.y+`) |
|---|---|---|
| **MAJOR** (`X.0.0`) | `1.0.0` graduation milestone | Breaking changes to Rusternetes CLI, config, storage format, or public APIs |
| **MINOR** (`x.Y.0`) | New features, breaking Rusternetes CLI/config/storage changes, or upstream Kubernetes minor upgrades (e.g., `1.37` → `1.38`) | Backwards-compatible features or upstream Kubernetes minor upgrades |
| **PATCH** (`x.y.Z`) | Bug fixes, security fixes, conformance fixes, or upstream Kubernetes patch updates (e.g., `1.37.2` → `1.37.3`) | Bug fixes, security fixes, or upstream Kubernetes patch updates |

### Tagging Conventions

| Artifact / Surface | Stable (`v0.1.0`) | Pre-Release (`v0.2.0-rc.1`) | Development (`main`) |
|---|---|---|---|
| **Git tag** | `v0.1.0` | `v0.2.0-rc.1` | *(untagged)* |
| **`Cargo.toml` version** | `0.1.0` | `0.2.0-rc.1` | `0.1.0` / next dev |
| **GHCR container tags** | `v0.1.0`, `v0.1`, `latest` | `v0.2.0-rc.1` | `edge`, `sha-<short>` |
| **GitHub Release** | Published release (Latest) | Marked as Pre-release | *(none)* |
| **OCI K8s label** | `org.rusternetes.kubernetes.version=1.37.2` | `org.rusternetes.kubernetes.version=1.37.2` | `org.rusternetes.kubernetes.version=1.37.2` |

Pre-releases (`-alpha.N`, `-beta.N`, `-rc.N`) **never** update floating tags (`vX.Y` or `latest`).

## Kubernetes Compatibility Matrix

Each Rusternetes release targets a specific upstream Kubernetes release and records its official `[Conformance]` pass rate (see [CONFORMANCE.md](CONFORMANCE.md)).

| Rusternetes Release | Kubernetes Compatibility | Conformance Status | Support Status |
|---|---|---|---|
| `main` (`edge`) | `v1.37.2` | 462/462 (100.0%) | Active development |
| `v0.1.0` *(upcoming)* | `v1.37.2` | TBD (verified at release cut) | Planned initial release |

## Release Channels & Support Window

- **`edge`:** Automated development builds from `main` for testing the latest changes. Not recommended for production; no upgrade guarantees.
- **`pre-release` (`-alpha.N`, `-beta.N`, `-rc.N`):** Feature-complete candidates used to validate major features, storage changes, and Kubernetes minor-version upgrades before a stable release.
- **`stable` (`vX.Y.Z`):** Production-targeted releases that pass CI, release smoke tests, and conformance verification.

### Support Policy

- **During `0.x`:** Only the latest minor release line (`0.X.y`) receives bug fixes and security patches.
- **Starting at `1.0.0`:** The current minor release (`N`) and previous minor release (`N-1`) receive critical bug and security fixes.

## Tracking Upstream Kubernetes Releases

### Kubernetes Patch Updates (e.g., `1.37.2` → `1.37.3`)
1. Update `[workspace.metadata.kubernetes].version` in `Cargo.toml`.
2. Verify any upstream conformance or API changes and run `scripts/run-conformance.sh`.
3. Update `docs/CONFORMANCE.md` and `README.md` / `CLAUDE.md` version references if applicable.
4. Ship in the next Rusternetes patch (or minor) release.

### Kubernetes Minor Upgrades (e.g., `1.37.x` → `1.38.0`)
1. Track API and conformance deltas in a dedicated issue/PR.
2. Bump `[workspace.metadata.kubernetes].version` in `Cargo.toml` and pass the official upstream conformance suite for the new minor version.
3. Cut at least one release candidate (`vX.Y.0-rc.1`) for validation before promoting to `vX.Y.0`.
4. Update the Kubernetes Compatibility Matrix in this document.

## Release Checklist (Process Overview)

> Automated workflows for changelog generation, multi-arch GHCR images, binary archives, and pre-release smoke tests are being implemented under [Milestone #1](https://github.com/calfonso/rusternetes/milestone/1).

1. **Verify `main` health**
   - All CI checks pass on `main` (`cargo nextest`, `cargo fmt`, `cargo clippy`).
   - External dependencies (such as `rhino`) are pinned to reproducible revisions/tags.
   - Conformance results are up to date in [CONFORMANCE.md](CONFORMANCE.md).
2. **Prepare version bump & changelog**
   - Bump `[workspace.package].version` in `Cargo.toml` and refresh `Cargo.lock`.
   - Update `CHANGELOG.md` from Conventional Commits since the previous tag.
   - Update the Kubernetes Compatibility Matrix in `docs/RELEASING.md`.
   - Open and merge the release preparation PR (`chore(release): prepare vX.Y.Z`).
3. **Tag and build release artifacts**
   - Create an annotated git tag on the release commit on `main`:
     ```bash
     git tag -a vX.Y.Z -m "Release vX.Y.Z (Kubernetes v1.37.2)"
     git push upstream vX.Y.Z
     ```
   - Release CI builds multi-arch container images (GHCR), cross-compiled binary archives, and `SHA256SUMS`, attaching them to a draft GitHub Release.
4. **Verify and publish**
   - Confirm automated pre-release smoke tests pass against the built container images and binaries.
   - Review the draft GitHub Release notes (including Kubernetes compatibility version and conformance pass rate).
   - Publish the GitHub Release (marking `-alpha`/`-beta`/`-rc` tags as Pre-releases).
