# Dataform Release Gate Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Production Dataform runs the latest release instead of `main`, and dev is proven to work before the first model change that needs it.

**Architecture:** `dataform.yml` resolves a release tag at the start of every run and compiles that tag. `release-please.yml` starts `dataform.yml` after a release that changed Dataform files. The lineage reader matches release tags instead of `main`.

**Tech Stack:** GitHub Actions, `gh` CLI, Dataform REST API (`v1beta1`), Python 3.12 (`uv`), pytest, release-please-action v4.

**Spec:** `docs/superpowers/specs/2026-12-17-dataform-release-gate-design.md`

## Global Constraints

- **Branch:** `feat/dataform-release-gate`, one PR with the spec and plan. Phil merges every PR, including the release PR. Never run `gh pr merge`.
- **Live actions need Phil's OK each time:** starting a workflow, calling the Dataform API, setting a repository variable.
- **Never fall back to `main`** in production.
- **Release tags match** `^v[0-9]+\.[0-9]+\.[0-9]+$`.
- **Dataform paths:** `definitions`, `includes`, `workflow_settings.yaml`.
- **No changes** to `definitions/`, Terraform, or the Python jobs. A fix dev turns out to need (Task 6) is the only exception, as its own PR.
- **Tests:** `uv run --extra test python -m pytest <file> -q`.
- **Commits:** conventional and scoped, e.g. `feat(dataform): …`.

## Review Focus

- **`DATAFORM_RELEASE` set to a branch or a typo** (`main`, `0.9.0`). Expected: the run fails before compiling. Pinned in Task 1.
- **A tag that compiles with errors.** The API still returns a compilation name. Expected: the run fails before running any model. Pinned in Task 1.
- **A dev compilation of a release tag.** Expected: the lineage view ignores it, because it has a schema suffix. Pinned in Task 3.
- **A release cut during the daily run.** The `dataform` concurrency group queues it, but GitHub keeps only one queued run and cancels an older one. Expected: the release skill says to check that the run happened. Covered in Task 4.
- **A release while `DATAFORM_RELEASE` is pinned.** Expected: production stays on the pinned tag, and the run summary says so. Pinned in Task 1.

## Files

| File | Change |
|---|---|
| `.github/workflows/dataform.yml` | Resolve and compile a release tag; drop `push` |
| `.github/workflows/release-please.yml` | Start Dataform after a release that changed it |
| `src/monitoring/lineage.py` | Match release tags, skip suffixed compilations |
| `src/warehouse/readers/lineage.py` | Wording and error message only |
| `tests/test_dataform_workflow.py`, `tests/test_release_please.py`, `tests/test_lineage.py`, `tests/test_lineage_reader.py` | Tests for the above |
| `CLAUDE.md` (new), `README.md`, `.claude/skills/release/SKILL.md`, `.claude/skills/dataform-model/SKILL.md` | The rule and the new way of working |

---

### Task 1: Production compiles a release

**Files:** Modify `.github/workflows/dataform.yml`; test `tests/test_dataform_workflow.py`

**Interfaces:**
- Produces: step id `release` with output `tag`; repository variable `DATAFORM_RELEASE`.

- [ ] **Step 1: Write the failing tests**

```python
STEPS = WF["jobs"]["dataform"]["steps"]


def _step(step_id):
    return next(s for s in STEPS if s.get("id") == step_id)


def test_merging_to_main_does_not_run_production():
    assert "push" not in ON
    assert "github.event_name == 'push'" not in WF["jobs"]["dataform"]["if"]


def test_the_pinned_release_wins_over_the_latest():
    step = _step("release")
    assert step["env"]["PINNED"] == "${{ vars.DATAFORM_RELEASE }}"
    assert 'TAG="${PINNED:-$(gh release view --json tagName --jq .tagName)}"' in step["run"]


def test_only_a_release_tag_is_accepted():
    run = _step("release")["run"]
    assert "^v[0-9]+\\.[0-9]+\\.[0-9]+$" in run
    assert "exit 1" in run


def test_the_run_names_its_release():
    assert "GITHUB_STEP_SUMMARY" in _step("release")["run"]


def test_compiles_the_release_and_never_main():
    step = _step("compile")
    assert step["env"]["TAG"] == "${{ steps.release.outputs.tag }}"
    assert "gitCommitish: $t" in step["run"]
    assert '"gitCommitish": "main"' not in TEXT


def test_compile_errors_stop_the_run():
    assert ".compilationErrors" in _step("compile")["run"]
```

- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Add the `release` step** before the compile step, with env `GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}`, `GH_REPO: ${{ github.repository }}` and `PINNED`. It sets `TAG` as in the test, exits 1 with an `::error::` unless it matches the pattern, writes `tag=` to `$GITHUB_OUTPUT`, and writes the tag, and whether it is pinned, to `$GITHUB_STEP_SUMMARY`.
- [ ] **Step 4: Change the compile step** to take `TAG` from env and build its body with `jq -n --arg t "${TAG}" '{gitCommitish: $t}'`. Exit 1 if `.compilationErrors` is not empty, as `dataform-dev.yml` does.
- [ ] **Step 5: Remove the `push` trigger**, its clause in the job's `if`, and "push" from the notify step's comment.
- [ ] **Step 6: Run the tests, then commit:** `feat(dataform): run production from the latest release`.

---

### Task 2: A release starts production Dataform

**Files:** Modify `.github/workflows/release-please.yml`; test `tests/test_release_please.py`

**Interfaces:**
- Consumes: `dataform.yml`'s `workflow_dispatch` input `piece`.

- [ ] **Step 1: Write the failing test.** Leave `test_workflow` as it is: the workflow-level permissions do not change.

```python
def test_a_release_starts_dataform_only_when_it_changed():
    wf = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    outputs = wf["jobs"]["release-please"]["outputs"]
    assert outputs["release_created"] == "${{ steps.release.outputs.release_created }}"
    assert outputs["tag_name"] == "${{ steps.release.outputs.tag_name }}"

    job = wf["jobs"]["dataform"]
    assert job["needs"] == "release-please"
    assert job["if"] == "needs.release-please.outputs.release_created == 'true'"
    assert job["permissions"] == {"contents": "read", "actions": "write"}
    checkout, start = job["steps"]
    assert checkout["with"] == {"ref": "${{ needs.release-please.outputs.tag_name }}", "fetch-depth": 0}
    assert 'git describe --tags --abbrev=0 "${TAG}^"' in start["run"]
    assert '"${PREVIOUS}" "${TAG}" -- definitions includes workflow_settings.yaml' in start["run"]
    assert "gh workflow run dataform.yml --ref main -f piece=full" in start["run"]
```

- [ ] **Step 2: Run it and see it fail.**
- [ ] **Step 3: Implement.** Give the release-please step `id: release` and add the two outputs. In the new `dataform` job, use `git diff --quiet` for the comparison: exit 0 means no Dataform change, so print that and stop; exit 1 starts the run; any other exit code fails the job. Update the header comment, which says nothing deploys from a release.
- [ ] **Step 4: Check the comparison on real tags:** `git diff --quiet v0.7.0 v0.8.0 -- definitions includes workflow_settings.yaml; echo $?`, and confirm that the answer agrees with `git diff --stat` for the same range.
- [ ] **Step 5: Run the tests, then commit:** `feat(release): start production Dataform when a release changes it`.

---

### Task 3: Lineage follows releases

**Files:** Modify `src/monitoring/lineage.py`, `src/warehouse/readers/lineage.py`; test `tests/test_lineage.py`, `tests/test_lineage_reader.py`

**Interfaces:**
- `latest_compilation_name(results: list[dict[str, Any]]) -> str | None` keeps its signature.

- [ ] **Step 1: Replace `test_latest_compilation_skips_branches_and_errors`**

```python
def test_latest_compilation_is_the_newest_clean_release():
    results = [
        {"name": "c6", "gitCommitish": "main"},
        {"name": "c5", "gitCommitish": "feat/x"},
        {"name": "c4", "gitCommitish": "v0.9.1", "codeCompilationConfig": {"schemaSuffix": "dev"}},
        {"name": "c3", "gitCommitish": "v0.9.1", "compilationErrors": [{"message": "boom"}]},
        {"name": "c2", "gitCommitish": "v0.9.0"},
        {"name": "c1", "gitCommitish": "v0.8.0"},
    ]
    assert lineage.latest_compilation_name(results) == "c2"
    assert lineage.latest_compilation_name([]) is None
```

- [ ] **Step 2: Update the reader tests.** In `test_fetch_compilation_picks_clean_main_and_joins_pages`, change `c1`'s `gitCommitish` to `v0.9.0` and rename the test to `…picks_the_release_and_joins_pages`. In the test that raises, use `main` as the commitish and expect `match="release"`.
- [ ] **Step 3: Run both files and see them fail.**
- [ ] **Step 4: Implement** the tag pattern and suffix check in `latest_compilation_name`. Update the docstrings and the `RuntimeError` text to say "release" instead of "main".
- [ ] **Step 5: Run both files, then commit:** `fix(monitor): show the released Dataform graph in lineage`.

---

### Task 4: Write down the rule

**Files:** Create `CLAUDE.md`; modify `README.md` and the two skills

- [ ] **Step 1: `CLAUDE.md`:** start from `git show origin/docs/release-gate-rule:CLAUDE.md`. Mark Dataform models as gated, and the other surfaces as not. Replace the known hard parts that no longer apply.
- [ ] **Step 2: `release` skill:** a release that changes Dataform runs production. Add three things: check that the run started and finished, how to pin and unpin `DATAFORM_RELEASE`, and the limit that rollback does not undo data.
- [ ] **Step 3: `dataform-model` skill:** merge, check in dev, then release. Use `feat`, `fix` or `perf` for a change that should ship.
- [ ] **Step 4: `README.md`:** lineage shows the latest compiled release, not `main`.
- [ ] **Step 5: Search for leftovers:** `git grep -nE "compilation of main|Nothing deploys from a release" -- ':!docs'` finds nothing.
- [ ] **Step 6: Run the full suite, then commit:** `docs(release): releases gate production Dataform`.

---

### Task 5: Release, check and switch over

- [ ] **Step 1: Phil merges release PR #157.** Confirm `gh release view` shows `v0.9.0`.
- [ ] **Step 2: Compare the release with `main`**, after Phil's OK. Compile `v0.9.0` and `main` through the Dataform API, which writes no tables. Confirm that:
  - neither has compilation errors;
  - `resolvedGitCommitSha` for the tag equals `git rev-list -n 1 v0.9.0`;
  - the two sets of actions match. If `definitions/` has changed on `main` since the release, stop: another release is needed first.
- [ ] **Step 3: Push the branch and open the PR.** It lists the rollout steps, says it replaces #155, and says not to merge between about 06:00 and 07:00 UTC.
- [ ] **Step 4: Phil merges.** Wait for Deploy Warehouse API to finish.
- [ ] **Step 5: Run production once**, after Phil's OK: `gh workflow run dataform.yml --ref main -f piece=core`. Tell him this also starts the ML pipeline and then `publish`, like any manual core run. Confirm that the summary says `v0.9.0`, the run is green and the lineage view loads.
- [ ] **Step 6: Check the next daily run:** core, ML and publish are all green, and both Dataform runs name `v0.9.0`.
- [ ] **Step 7: Close #155**, after Phil's OK.
- [ ] **Step 8: At the next release that changes Dataform,** confirm that production did not change on merge and ran once after the release.

**To undo:** revert the PR. Production goes back to compiling `main`.

---

### Task 6: Prove dev works

No code. After the gate, so the lineage change keeps `_dev` tables out of the admin view, and before the first model change that needs dev.

- [ ] **Step 1: Run dev on `main`**, after Phil's OK: `gh workflow run dataform-dev.yml --ref main -f ref=main`.
- [ ] **Step 2: Check the result.**
  - The run is green.
  - `bq ls` shows `analytics_dev`, `predictions_dev` and `staging_dev`.
  - Row counts in `analytics_dev.games_active` and `analytics.games_active` match.
  - The admin lineage view still shows production tables.
  - `core.games` and `analytics.games_active` have the same last-modified time as before the run.
- [ ] **Step 3: If it failed, stop and report the error to Phil.** The two known risks are declared sources resolving to `core_dev`, and the service account not being allowed to create datasets. Fix it in a separate PR.
- [ ] **Step 4: Record the outcome** in the spec, replacing the two open points under "Dev", and commit: `docs(spec): record the first Dataform dev run`.
