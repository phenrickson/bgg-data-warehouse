"""fetch_hot_games.yml runs the latest release's job beside the daily chain, not in it."""

from pathlib import Path

import yaml

WORKFLOWS = Path(__file__).resolve().parents[1] / ".github/workflows"
WF = yaml.safe_load((WORKFLOWS / "fetch_hot_games.yml").read_text(encoding="utf-8"))
ON = WF[True] if True in WF else WF["on"]  # PyYAML parses the key `on` as True
STEPS = WF["jobs"]["fetch-hot-games"]["steps"]


def _step(name):
    return next(s for s in STEPS if s["name"] == name)


def test_runs_after_fetch_thing_ids_whatever_its_conclusion():
    assert ON["workflow_run"] == {"workflows": ["Fetch Thing IDs"], "types": ["completed"]}
    assert "workflow_dispatch" in ON
    assert "if" not in WF["jobs"]["fetch-hot-games"]
    assert "push" not in ON and "schedule" not in ON


def test_runs_the_latest_release_not_main():
    assert "gh release view --json tagName" in _step("Choose release")["run"]
    checkout = _step("Checkout the release")
    assert checkout["with"]["ref"] == "${{ steps.release.outputs.tag }}"


def test_skips_when_the_release_predates_the_job():
    assert "src/pipeline/fetch_hot_games.py" in _step("Check the release has the job")["run"]
    after = STEPS[STEPS.index(_step("Check the release has the job")) + 1 :]
    assert after and all(s.get("if") == "steps.job.outputs.present == 'true'" for s in after)


def test_runs_the_job_with_the_api_token():
    fetch = _step("Fetch hot games")
    assert fetch["run"] == "uv run python -m src.pipeline.fetch_hot_games"
    assert fetch["env"]["BGG_API_TOKEN"] == "${{ secrets.BGG_API_TOKEN }}"


def test_nothing_chains_off_it():
    for path in WORKFLOWS.glob("*.yml"):
        if path.name == "fetch_hot_games.yml":
            continue
        assert "Fetch Hot Games" not in path.read_text(encoding="utf-8"), path.name
