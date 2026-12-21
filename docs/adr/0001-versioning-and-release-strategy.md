# ADR-0001: Versioning Scheme and Kubernetes Compatibility Mapping

- **Status:** Proposed
- **Date:** 2026-12-18
- **Issue:** [#296](https://github.com/calfonso/rusternetes/issues/296)
- **Milestone:** [Release Tooling and Strategy](https://github.com/calfonso/rusternetes/milestone/1)

## Context

Rusternetes currently has a development Cargo workspace version (`0.1.0`) and a
separate Kubernetes compatibility target (`1.37.2`). Before publishing images
and binaries, we need one release identifier that lets operators see the exact
Kubernetes target and distinguish Rusternetes releases that share that target.

The compatibility target already lives in `[workspace.metadata.kubernetes].version`
in the root `Cargo.toml`. The build reads it to populate Kubernetes-facing
surfaces such as `/version`, OpenAPI, and kubelet `nodeInfo`.

## Options Considered

- **Independent SemVer (`v0.1.0`):** Works directly with Cargo and OCI tags and
  can signal Rusternetes-specific breaking changes, but operators must look up
  the Kubernetes version separately.
- **Kubernetes-aligned versioning (`v1.37.2+rusternetes.1`):** Follows
  [K3s's `vX.Y.Z+k3sN` convention](https://docs.k3s.io/upgrades/manual#upgrade-k3s-using-the-installation-script).
  The version identifies the Kubernetes patch directly and adds a revision for
  releases that target the same patch. OCI tags need a different separator,
  and SemVer precedence does not account for the revision in build metadata.
- **Calendar versioning (`v2026.12.0`):** Shows when a release was made but
  still requires a separate lookup for Kubernetes compatibility.

## Decision

Use **`vX.Y.Z+rusternetes.N`** for stable Git tags and GitHub Releases. `X.Y.Z`
is the exact Kubernetes compatibility target. `N` starts at `1` for each new
Kubernetes patch target and increments for each new stable release targeting
that same patch. For example, a Rusternetes-only fix can go from
`v1.37.2+rusternetes.1` to `v1.37.2+rusternetes.2`; moving to Kubernetes
`1.37.3` starts at `v1.37.3+rusternetes.1`.

### Release Identity and Compatibility

- Use `vX.Y.Z-rc.K+rusternetes.N` for a release candidate for revision `N`.
  Alpha and beta tags follow the same pattern. Within each stage, number
  candidates starting at `1`; candidates do not consume a stable revision.
- For tagged releases, set `[workspace.package].version` to the full release
  version without the leading `v` and refresh `Cargo.lock`. Derive the
  Kubernetes part from `[workspace.metadata.kubernetes].version` and validate
  that the tag, workspace package version, and compatibility target agree.
  The current development package version can stay in place until the first
  tagged release is prepared.
- Preserve the existing Kubernetes-facing version strings, including
  `/version` `gitVersion` (`v1.37.2`) and kubelet `nodeInfo`
  (`v1.37.2-rusternetes`). Expose the full Rusternetes release identifier in
  release notes and product `--version` output once build metadata stamping
  ([#304](https://github.com/calfonso/rusternetes/issues/304)) is implemented.
- Replace `+` with `-` in the exact GHCR tag, for example
  `v1.37.2-rusternetes.1`. Publish stable-only, floating Kubernetes aliases
  for both the minor (`v1.37`) and patch (`v1.37.2`), as well as `latest`.
  Keep the exact Kubernetes target in the `org.rusternetes.kubernetes.version`
  OCI label.

### Channels and Upstream Tracking

- **Stable:** Publish after CI, release smoke tests, and Kubernetes conformance
  verification. Record the conformance result for the release.
- **Pre-release:** Publish alpha, beta, and RC builds as GitHub Pre-releases
  using only their exact image tags. They do not advance stable aliases.
- **Edge:** Publish development images from `main` as `edge` and `sha-<short>`.
  Start with nightly builds unless a cached image build and push is light
  enough to run after every merge. Edge has no upgrade guarantees.

Track upstream patches by updating the compatibility target and validating
against that patch before publishing revision `1`. Track a new Kubernetes
minor in a dedicated PR and cut at least one RC before publishing it as stable.
Initially, bug and security fixes target the latest stable Kubernetes minor
line. Announce the end of support for the previous line in the new minor's
release notes, and document any Rusternetes-specific deprecations and required
upgrade steps in release notes.

## Consequences

- The release identifier gives the exact Kubernetes target. Conformance status
  is reported separately in the release notes and compatibility matrix.
- Upstream version numbers do not signal Rusternetes-specific API, config, or
  storage compatibility. Release notes must call out breaking changes and
  migrations.
- For stable releases, automation must compare the numeric Kubernetes version
  first and then the numeric Rusternetes revision. SemVer precedence alone treats
  `+rusternetes.1` and `+rusternetes.2` as equal. The OCI spelling is an image
  tag, not a SemVer pre-release.
- Cargo accepts the release spelling, but dependency requirements cannot select
  by build metadata. This policy covers images and binaries; publishing workspace
  crates would need a separate versioning decision.

See [Releasing Rusternetes](../RELEASING.md) for the tag rules and release checklist.
