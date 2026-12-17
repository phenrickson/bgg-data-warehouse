# Production Dataform runs from releases — design

## Goal

Merging to `main` stops changing production Dataform. Cutting a release does.

| | Code it runs | Writes to | Runs when |
|---|---|---|---|
| **Dev** | `main` (or a branch) | `*_dev` datasets | someone starts it |
| **Production** | the latest release tag | the real datasets | the daily chain, and when a release changes Dataform |

This gives model changes a place to be checked between merge and production. It comes
before moving response parsing into Dataform, which needs that path.

This reverses the "Data model — not gated" decision in
`2026-09-22-release-please-design.md`, and is the first surface to follow the rule drafted
in PR #155.

## Today

- `dataform.yml` compiles `{"gitCommitish": "main"}` on every run: the daily `core` and
  `publish` runs, manual runs, and pushes to `main` that touch `definitions/**`,
  `includes/**`, `workflow_settings.yaml` or the workflow itself.
- `dataform-dev.yml` compiles any ref (default `main`) with a `dev` schema suffix and
  refuses targets outside `*_dev`. GitHub lists no runs of it, and no `_dev` datasets exist.
- release-please tags and publishes releases. Nothing runs from them.
- The admin lineage view uses the newest clean compilation whose `gitCommitish` is `main`.

## Decisions

Made by Phil:

1. Production Dataform changes only when a release is cut.
2. Dev builds `_dev` datasets from `main`. It is started by hand, not scheduled.
3. Dataform only. The Python jobs, warehouse API and Terraform deploy as they do now.
4. A release runs production Dataform right away, unless it has no Dataform changes.

## Approaches

| Approach | Trade-off |
|---|---|
| **Workflow compiles the latest release tag** (chosen) | Small change to the existing workflow. The released version is visible in GitHub. |
| A `production` branch that each release moves forward | A second long-lived branch to keep in step, and a second answer to "what is live?" |
| Dataform's own release configurations | Moves the choice into GCP and Terraform, away from release-please, and duplicates scheduling the daily chain already does. |

## Design

### Production: `dataform.yml`

- **Pick the release.** A new first step uses the repository variable `DATAFORM_RELEASE`
  if it is set, otherwise GitHub's latest release. The compile step uses that tag. The tag
  is printed in the run summary.
- **Never fall back to `main`.** If no release is found, or the tag does not compile, the
  run fails.
- **Remove the `push` trigger.** The daily chain, `ml_complete` and manual triggers stay.

Only the models are gated. GitHub always runs the workflow file itself from `main`, so a
change to `dataform.yml` still takes effect on merge.

### On release: `release-please.yml`

When a release is created, a second job:

1. Compares the new tag with the previous one for `definitions/`, `includes/` and
   `workflow_settings.yaml`.
2. If any changed, starts `dataform.yml` with `piece=full`. If none did, it says so and stops.

It starts the workflow explicitly because releases made with `GITHUB_TOKEN` do not trigger
`on: release` workflows. Starting it, rather than calling it as a reusable workflow, keeps
every production run listed under Run Dataform. The job needs `actions: write`.

As with a Dataform push today, a full run also starts the ML pipeline and then `publish`.

### Rollback

Set `DATAFORM_RELEASE` to the earlier tag, then run Run Dataform by hand with `piece=full`.
Production stays on that tag, through later releases too, until the variable is removed.

This rolls back the models, not the data. A table rebuilt by the older code is correct
again. An incremental table keeps rows already written and any columns already added, and
may need a full refresh.

### Dev: `dataform-dev.yml`

No behaviour change, and the gate does not depend on it. Its first run comes after the
gate, before the first model change that needs it. It has to settle two open points:

- **Sources.** Whether the suffix leaves declared sources (`core.*`, `raw.*`) alone. If it
  points them at `core_dev`, dev has nothing to read and needs a fix.
- **Creating datasets.** Whether Dataform's service account can create the `_dev` datasets.

### Lineage view

`latest_compilation_name` in `src/monitoring/lineage.py` matches a release tag
(`vX.Y.Z`) instead of `main`, and skips compilations with a schema suffix.

The suffix check also fixes an existing problem: a dev run compiles `main`, so today it
would show `_dev` tables in the admin view until the next production run.

### Documentation

- `CLAUDE.md`: the "Releases gate production" rule from PR #155, with Dataform marked as
  gated. This PR replaces #155.
- `release` skill and the comment in `release-please.yml`: a release now runs Dataform.
- `dataform-model` skill: merge, check in dev, then release.

## Working with it

1. Merge the model change. Production does not change.
2. Run Run Dataform (dev) and check the `_dev` tables.
3. Merge the release PR. Production runs the new models.

- **Commit type matters.** Use `feat`, `fix` or `perf` for a model change that should ship.
  Types hidden from the changelog (`chore`, `refactor`, `docs`) are not meant to open a
  release on their own, so the change waits for the next one.
- **A release ships everything merged.** To hold one model back, don't merge it.
- **Python and Dataform can drift.** Python changes go live on merge and Dataform changes
  on release. When one depends on the other, both versions have to work in between.

## Rollout

1. Merge the v0.9.0 release PR (#157). `definitions/deployed_models.sqlx` has changed since
   v0.8.0, so gating before this would roll that model back and break
   `/monitoring/pipeline`, which reads its new columns. **Do not merge the gate first.**
2. Before merging the gate, check that Dataform can compile the `v0.9.0` tag, that it
   resolves to the tag's commit, and that its models match what `main` compiles to.
   Compiling writes no tables.
3. Merge the gate PR, outside the daily run (about 06:00–07:00 UTC).
4. Run Run Dataform by hand with `piece=core` and confirm it used `v0.9.0`. The lineage view
   returns an error from the merge until this run has compiled.
5. Check the next daily run end to end.
6. Run dev on `main`. Settle the two open points and fix them if needed. This comes after the
   gate because the lineage change stops dev runs showing in the admin view.

**To undo the gate:** revert the PR. Production goes back to compiling `main`.

## Testing

- **Workflow tests** (`tests/test_dataform_workflow.py`): no `push` trigger, no compile of
  `main`, the variable wins over the latest release, and a missing release fails.
- **Release workflow tests:** the Dataform job runs only when a release was created, and
  only starts a run when Dataform paths changed.
- **Lineage tests:** picks a release tag, ignores `main`, branches and suffixed
  compilations.
- **Real runs:** the rollout steps above.

## Success criteria

- A merged model change leaves production unchanged until a release.
- Every production run names the release it used.
- A release with Dataform changes runs production once. A release without them does not.
- The daily chain and lineage view work as before.

## Not included

- Gating the Python jobs, warehouse API or Terraform.
- Scheduling dev, or running only some models in it.
- Moving response parsing into Dataform. That has its own spec.

## Calls made while writing this, to check

- Rollback through a repository variable, so it survives the next daily run.
- Starting the production run as a separate workflow run, not a reusable workflow.
- Closing #155 in favour of this PR.
