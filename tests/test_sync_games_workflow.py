"""sync_games.yml runs the latest release's Firestore sync, after publish or by hand."""

from pathlib import Path

import yaml

WORKFLOWS = Path(__file__).resolve().parents[1] / ".github/workflows"
WF = yaml.safe_load((WORKFLOWS / "sync_games.yml").read_text(encoding="utf-8"))
ON = WF[True] if True in WF else WF["on"]  # PyYAML parses the key `on` as True
JOB = WF["jobs"]["sync-games"]
STEPS = JOB["steps"]


def _step(name):
    return next(s for s in STEPS if s["name"] == name)


def test_called_by_dataform_or_run_by_hand_with_an_optional_full():
    assert set(ON) == {"workflow_call", "workflow_dispatch"}
    for trigger in ("workflow_call", "workflow_dispatch"):
        full = ON[trigger]["inputs"]["full"]
        assert full["type"] == "boolean" and full["default"] is False


def test_one_sync_at_a_time_with_a_time_limit():
    assert JOB["concurrency"]["group"] == "sync-games"
    assert JOB["timeout-minutes"] == 30


def test_runs_the_latest_release_not_main():
    assert "gh release view --json tagName" in _step("Choose release")["run"]
    assert _step("Checkout the release")["with"]["ref"] == "${{ steps.release.outputs.tag }}"


def test_skips_when_the_release_predates_the_job():
    assert "src/pipeline/sync_games.py" in _step("Check the release has the job")["run"]
    after = STEPS[STEPS.index(_step("Check the release has the job")) + 1 :]
    assert after and all(s.get("if") == "steps.job.outputs.present == 'true'" for s in after)


def test_passes_full_only_when_asked():
    sync = _step("Sync games to Firestore")
    assert sync["env"]["FULL"] == "${{ inputs.full }}"
    assert 'if [ "${FULL}" == "true" ]; then ARGS="--full"; fi' in sync["run"]
    assert "uv run python -m src.pipeline.sync_games ${ARGS}" in sync["run"]
