# bgg-data-warehouse

## Releases gate production

Releases are cut by release-please (`.github/workflows/release-please.yml`; the
`release` skill covers the mechanics). **Its purpose is to gate production.** Merging
a release PR should be the step that puts changes into production. Merging a feature PR
to `main` should not.

Dataform is the first surface behind the gate. The others still deploy from `main`:

| Surface | Reaches production on | Gated by a release? |
|---|---|---|
| Dataform models | a release that changes them; the daily chain runs the latest release | **yes** |
| Firestore sync (`sync_games`) | a release; `dataform.yml` runs the latest release's job after each publish | **yes** |
| Warehouse API | push to `main` (`deploy-warehouse-api.yml` path filter) | no |
| Pipeline jobs | push to `main` (`deploy.yml`) | no |
| Workflows, Terraform | merge (`terraform.yml` applies on push) | no |

Rules:

- **New or changed deploy triggers move toward the gate.** Deploy on `release_created`, or
  run against the latest release tag, not `main`. Never add a new push-to-`main`
  production deploy.
- **When a change touches a deploy or pipeline trigger, say how it relates to the
  gate.** Does it move a surface behind the gate, keep it as-is, or work against it?
- **Python and Dataform go live at different times**: Python jobs on merge, models on
  release. When one depends on the other, both versions have to work in between.
- **Workflow files can't be gated.** GitHub runs scheduled, `workflow_run` and dispatched
  workflows from `main`. Gate what they run, as `dataform.yml` does by compiling the tag.

## Changing a Dataform model

Merge to `main`, check it with **Run Dataform (dev)** (writes `*_dev` datasets only), then
merge the release PR. See `docs/superpowers/specs/2026-12-17-dataform-release-gate-design.md`.
