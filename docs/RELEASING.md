# Releasing Rusternetes

> **Status:** Proposal aligned with [ADR-0001: Versioning Scheme and Kubernetes Compatibility Mapping](adr/0001-versioning-and-release-strategy.md) ([#296](https://github.com/calfonso/rusternetes/issues/296)). Release automation is tracked under [Milestone #1: Release Tooling and Strategy](https://github.com/calfonso/rusternetes/milestone/1).

## Versioning Policy

Rusternetes follows K3s-style release numbering: `vX.Y.Z+rusternetes.N`.
`X.Y.Z` is the exact Kubernetes version the release targets, and `N` is the
Rusternetes revision for that target.

| Change | Example |
|---|---|
| First stable release for a Kubernetes target | `v1.37.2+rusternetes.1` |
| Rusternetes change on the same Kubernetes patch | `v1.37.2+rusternetes.2` |
| First stable release targeting a new Kubernetes patch | `v1.37.3+rusternetes.1` |
| First stable release targeting a new Kubernetes minor | `v1.38.0+rusternetes.1` |
| First release candidate for revision 2 | `v1.37.2-rc.1+rusternetes.2` |

Increment `N` on each stable release for the same `X.Y.Z`, regardless of the
change type. Start it at `1` the first time a Kubernetes target is released. For
pre-releases use `vX.Y.Z-<stage>.K+rusternetes.N`, where `<stage>` is `alpha`,
`beta`, or `rc`. Number candidates from `1` within each stage for the planned
revision. Publishing a candidate does not increment `N`.

### Cargo and Runtime Versions

- `[workspace.metadata.kubernetes].version` in the root
  [`Cargo.toml`](../Cargo.toml) is the source for the Kubernetes target. It
  contains only `X.Y.Z`. It continues to drive `/version`, OpenAPI,
  `kubectl version`, and kubelet `nodeInfo`.
- For a tagged release, `[workspace.package].version` is the full tag without
  the leading `v` (for example, `1.37.2+rusternetes.1`). All workspace crates
  inherit this value. Update it and `Cargo.lock` in the release preparation PR.
  Untagged development builds do not represent published release revisions.
- Validate that the Git tag matches the workspace package version exactly after
  stripping `v`, and that its `X.Y.Z` matches the Kubernetes target. Use the
  canonical tag in artifact names and release notes. Kubernetes-facing version
  fields keep their existing formats.

### Tags and Channels

| Surface | Stable | Pre-release | Development (`main`) |
|---|---|---|---|
| Git tag and GitHub Release version | `v1.37.2+rusternetes.1` | `v1.37.2-rc.1+rusternetes.1` | — |
| Exact GHCR tag | `v1.37.2-rusternetes.1` | `v1.37.2-rc.1-rusternetes.1` | `sha-<short>` |
| Floating GHCR tags | `v1.37.2`, `v1.37`, `latest` (where applicable) | — | `edge` |
| OCI Kubernetes label | `org.rusternetes.kubernetes.version=1.37.2` | Same | Set from the build's target |

Replace the `+` with `-` for the exact OCI tag because OCI tags do not allow
`+`. Keep exact release tags fixed. The Kubernetes patch alias (`v1.37.2`)
selects the highest stable Rusternetes revision for that patch; the minor alias
(`v1.37`) selects the highest stable patch and revision in that minor. `latest`
selects the highest stable release overall. Order by the numeric tuple
`(Kubernetes major, minor, patch, Rusternetes revision)` so that revision `10`
sorts after `9` and publishing an older-line fix cannot move `latest` backwards.
Ordinary SemVer comparisons ignore build metadata.

- **Stable:** Cut after CI, artifact smoke tests, and conformance verification.
  Update stable aliases only after verification and only if the release is
  newer within the alias's scope. Apply the same ordering as `latest` when
  marking a GitHub Release as Latest.
- **Pre-release:** Mark as a GitHub Pre-release. Publish the exact OCI tag
  without advancing any stable aliases.
- **Edge:** Publish `edge` and `sha-<short>` from `main` nightly until the
  cached image build and registry push are measured to be light enough to run
  on each merge. The edge build only publishes development images; binary
  packaging, release smoke tests, and conformance are part of tagged releases.
  Edge builds have no upgrade guarantees.

## Kubernetes Compatibility Matrix

Record the conformance result for each release against its advertised target.
See [CONFORMANCE.md](CONFORMANCE.md) for current results.

| Rusternetes Release | Kubernetes Target | Conformance Status | Support Status |
|---|---|---|---|
| `main` (`edge`) | `v1.37.2` | See [CONFORMANCE.md](CONFORMANCE.md) | Active development |
| `v1.37.2+rusternetes.1` *(example initial release)* | `v1.37.2` | Verify at release cut | Unreleased |

## Upstream Tracking and Support

- **New Kubernetes patch:** Update `[workspace.metadata.kubernetes].version`,
  review upstream API and conformance changes, and run
  `scripts/run-conformance.sh` against the new target. Publish revision `1`
  for that patch after validation.
- **New Kubernetes minor:** Track upstream changes in a dedicated issue/PR,
  update the compatibility target, and verify it with the official conformance
  suite. Cut at least one RC (for example, `v1.38.0-rc.1+rusternetes.1`) before
  publishing the first stable revision.
- **Support:** Initially, only the latest stable Kubernetes minor line receives
  bug and security fixes. Announce the prior line's end of support when the
  new minor becomes stable. Document deprecations, breaking changes, and any
  required migrations in the release notes.

## Release Checklist

1. **Verify the release branch.** Check CI, pin external dependencies to
   reproducible revisions, and update [CONFORMANCE.md](CONFORMANCE.md) with the
   results for the target Kubernetes version.
2. **Prepare the release.** Choose the next Rusternetes revision for the
   target (and stage and candidate number if applicable). Update the workspace
   package version and `Cargo.lock`, the changelog, and the compatibility
   matrix. Merge the release preparation PR.
3. **Tag the release commit.** For example:
   ```bash
   tag='v1.37.2+rusternetes.1'
   git tag -a "$tag" -m "Release $tag"
   git push upstream "refs/tags/$tag"
   ```
   Release CI builds the exact-tagged multi-arch images and attaches the binary
   archives and `SHA256SUMS` to a draft GitHub Release.
4. **Verify and publish.** Confirm smoke tests pass against the built images
   and binaries. Review the release notes, including the Kubernetes target,
   conformance result, and upgrade impact. Publish with the appropriate GitHub
   Release status and advance only the stable aliases this release qualifies for.
