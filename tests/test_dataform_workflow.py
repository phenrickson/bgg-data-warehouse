# tests/test_dataform_workflow.py
"""dataform.yml routes each event to the right Dataform tag."""

from pathlib import Path

import yaml

WF = yaml.safe_load((Path(__file__).resolve().parents[1] / ".github/workflows/dataform.yml").read_text(encoding="utf-8"))
ON = WF[True] if True in WF else WF["on"]  # PyYAML parses the key `on` as True
TEXT = (Path(__file__).resolve().parents[1] / ".github/workflows/dataform.yml").read_text(encoding="utf-8")


def test_ml_complete_is_accepted():
    assert "ml_complete" in ON["repository_dispatch"]["types"]


def test_manual_runs_choose_a_piece():
    piece = ON["workflow_dispatch"]["inputs"]["piece"]
    assert piece["default"] == "full"
    assert piece["options"] == ["full", "core", "publish"]


def test_invocation_passes_included_tags():
    assert '"includedTags"' in TEXT
    assert "steps.piece.outputs.tag" in TEXT


def test_catalog_refresh_follows_ml_complete():
    assert "github.event.action == 'ml_complete'" in TEXT
def test_old_callbacks_retired():
    assert ON["repository_dispatch"]["types"] == ["ml_complete"]
    for event in ["text_embeddings_complete", "complexity_complete", "embeddings_complete",
                  "dataform_complexity_ready", "dataform_text_embeddings_ready"]:
        assert event not in TEXT, event


def test_post_fetch_runs_core():
    assert 'github.event_name }}" == "workflow_run" ]; then PIECE="core"' in TEXT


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


def test_the_full_refresh_recipe_compiles_the_live_release():
    """It writes production tables, so it must not bring in unreleased models."""
    recipe = (Path(__file__).resolve().parents[1] / "docs/dataform_operations.md").read_text(encoding="utf-8")
    assert '"gitCommitish": "main"' not in recipe
    assert "gh variable get DATAFORM_RELEASE" in recipe
    assert "gh release view --json tagName" in recipe


# --- after publish: the Firestore sync, then the viewer ------------------------------

JOBS = WF["jobs"]


def test_the_dataform_job_shares_its_state_and_piece():
    outputs = JOBS["dataform"]["outputs"]
    assert outputs["invocation_state"] == "${{ steps.execute.outputs.invocation_state }}"
    assert outputs["piece"] == "${{ steps.piece.outputs.tag }}"


def test_games_are_synced_after_publish_only():
    job = JOBS["sync-games"]
    assert job["needs"] == "dataform"
    assert job["uses"] == "./.github/workflows/sync_games.yml"
    assert job["secrets"] == "inherit"
    assert "needs.dataform.outputs.invocation_state == 'SUCCEEDED'" in job["if"]
    assert "needs.dataform.outputs.piece == 'publish'" in job["if"]
    assert "github.ref == 'refs/heads/main'" in job["if"]


def test_the_viewer_hears_after_the_sync_even_if_it_failed():
    job = JOBS["notify-viewer"]
    assert set(job["needs"]) == {"dataform", "sync-games"}
    assert "!cancelled()" in job["if"]
    assert "github.event.action == 'ml_complete'" in job["if"]
    assert "needs.dataform.outputs.invocation_state == 'SUCCEEDED'" in job["if"]
    assert "success()" not in job["if"] and "needs.sync-games" not in job["if"]
    assert [s["name"] for s in job["steps"]] == ["Notify viewer (catalog artifact)"]
    assert job["steps"][0]["continue-on-error"] is True


def test_the_viewer_step_left_the_dataform_job():
    names = [s.get("name") for s in JOBS["dataform"]["steps"]]
    assert "Notify viewer (catalog artifact)" not in names
