---
name: release
description: Cut a release the way this repo does it. Use when the user wants to publish a new version, review or edit the pending release PR, or asks what the next version will be. Covers release-please's release PR, editing its changelog, and what merging it does.
---

# Release

Releases are cut by **release-please** (`.github/workflows/release-please.yml`). Every
push to `main` updates one open release PR (`chore(main): release …`). Merging it:

- bumps `version` in `pyproject.toml`, the package entry in `uv.lock`, and
  `.release-please-manifest.json`;
- prepends a `## [X.Y.Z]` section to `CHANGELOG.md`, built from the conventional
  commit subjects since the last release;
- creates the `vX.Y.Z` tag and a GitHub Release;
- runs production Dataform, if `definitions/`, `includes/` or `workflow_settings.yaml`
  changed since the last release. That also starts the ML pipeline, then `publish`.

No version bump or changelog entry is written by hand, and there is no manual `git tag`.

## How the version is chosen

From the commit types since the last release (pre-1.0, `bump-minor-pre-major`):

- `feat` → minor (0.6.7 → 0.7.0)
- `fix`, `perf` → patch (0.6.7 → 0.6.8)
- a breaking change (`feat!:` or a `BREAKING CHANGE:` footer) → minor while below 1.0

To force a version, add a `Release-As: X.Y.Z` footer to a commit on `main`.

## Steps

1. **Check the release PR.** Read its changelog section. Sections follow the commit
   type, not the scope: `fix(ci):` lands under Bug Fixes, `feat(ci):` under Features.
   Only a bare `ci:` commit lands under **Operations**. `docs` and `chore` commits are
   hidden.
2. **Edit the changelog if it needs it.** Entries are commit subjects, terser than the
   old hand-written ones. Push edits to the release PR's branch; release-please keeps
   them unless a new commit lands on `main` first, which regenerates the PR.
3. **Merge the release PR.** Confirm the `vX.Y.Z` tag and the GitHub Release appear
   (`gh release list -L 1`).
4. **If Dataform changed, check that it ran.** `gh run list --workflow dataform.yml -L 3`
   should show a run whose summary names the new tag. GitHub keeps only one queued run, so
   a release cut during the daily run can be dropped. If so, start it by hand:
   `gh workflow run dataform.yml --ref main -f piece=full`.

## Rolling back Dataform

Check first that nothing on `main` needs the newer models: the warehouse API deploys from
`main` and may read columns the older release doesn't build.

1. Pin the earlier release: `gh variable set DATAFORM_RELEASE --body vX.Y.Z`.
2. Run it: `gh workflow run dataform.yml --ref main -f piece=full`.
3. Once a fixed release is out, unpin: `gh variable delete DATAFORM_RELEASE`, then
   repeat step 2, or wait for the next daily run. Until you unpin, production stays on the
   pinned tag, and later releases just run that tag again.

This rolls back the models, not the data. An incremental table keeps rows and columns
already written, and may need a full refresh.

## Notes

- Merging a release PR redeploys the warehouse API: `pyproject.toml` and `uv.lock` are
  in `deploy-warehouse-api.yml`'s path filter. Harmless, as with the old hand bumps.
- The release PR runs no checks. It is pushed with `GITHUB_TOKEN`, which does not
  trigger workflows.
- Only Dataform is gated by a release. Every other surface keeps its own trigger; see
  **Releases gate production** in `CLAUDE.md`.
- `test_versions_agree` fails any PR where `pyproject.toml`, `uv.lock` and the manifest
  disagree. The 0.6.6 release bumped `pyproject.toml` without `uv.lock`, which stalled
  the home box's `git pull` for two months.
