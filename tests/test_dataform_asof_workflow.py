"""dataform-asof.yml builds core as of a past date, only ever into *_asof_YYYYMMDD datasets."""

from pathlib import Path

import pytest
import yaml

WORKFLOWS = Path(__file__).resolve().parents[1] / ".github/workflows"


def _load(name: str) -> dict:
    return yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))


def _steps(name: str) -> list[dict]:
    (job,) = _load(name)["jobs"].values()
    return job["steps"]


def _scripts(name: str) -> list[str]:
    return [s["run"] for s in _steps(name) if "run" in s]


def _inputs(name: str) -> dict:
    return _load(name)[True]["workflow_dispatch"]["inputs"]  # YAML reads `on` as True


def test_asof_date_is_validated_before_use():
    first = _scripts("dataform-asof.yml")[0]
    assert "^[0-9]{4}-[0-9]{2}-[0-9]{2}$" in first
    assert 'date -u -d "${AS_OF}" +%F' in first
    assert "$(date -u +%F)" in first
    assert "suffix=asof_" in first


def test_asof_date_is_required_and_passed_to_the_models():
    assert _inputs("dataform-asof.yml")["as_of"]["required"] is True
    compile_script = _scripts("dataform-asof.yml")[1]
    assert "schemaSuffix: $s, vars: {as_of: $d}" in compile_script
    assert ".compilationErrors" in compile_script


def test_asof_refuses_other_datasets():
    compile_script = _scripts("dataform-asof.yml")[1]
    assert 'endswith("_" + $suffix) | not' in compile_script
    assert "Refusing" in compile_script and "exit 1" in compile_script
    assert "nextPageToken" in compile_script


def test_asof_builds_core_and_games_features_only():
    text = "\n".join(_scripts("dataform-asof.yml"))
    assert '.schema == "core_" + $suffix or .name == "games_features"' in text
    assert "transitiveDependenciesIncluded: true" in text
    assert "transitiveDependentsIncluded: false" in text


def test_asof_always_builds_from_scratch():
    assert "fullyRefreshIncrementalTablesEnabled: true" in _scripts("dataform-asof.yml")[-1]


def test_asof_polls_to_a_terminal_state():
    for state in ("SUCCEEDED", "FAILED", "CANCELLED"):
        assert state in _scripts("dataform-asof.yml")[-1]


@pytest.mark.parametrize("name", ["dataform-asof.yml", "dataform-dev.yml"])
def test_inputs_are_not_interpolated_into_scripts(name):
    assert [s for s in _scripts(name) if "github.event.inputs" in s or "inputs." in s] == []


def test_dev_full_refresh_is_off_by_default():
    option = _inputs("dataform-dev.yml")["full_refresh"]
    assert (option["type"], option["default"]) == ("boolean", False)
    invoke = next(s for s in _steps("dataform-dev.yml") if s.get("name") == "Invoke full graph")
    assert invoke["env"]["FULL_REFRESH"] == "${{ github.event.inputs.full_refresh }}"
    assert "fullyRefreshIncrementalTablesEnabled: $full" in invoke["run"]


def test_dev_can_stop_at_a_date():
    option = _inputs("dataform-dev.yml")["as_of"]
    assert (option["required"], option["default"]) == (False, "")
    compile_step = next(s for s in _steps("dataform-dev.yml") if s.get("id") == "compile")
    assert compile_step["env"]["AS_OF"] == "${{ github.event.inputs.as_of }}"
    assert 'schemaSuffix: "dev", vars: {as_of: $d, reload_from: $f}' in compile_step["run"]


def test_dev_can_reload_from_a_date():
    assert _inputs("dataform-dev.yml")["reload_from"]["default"] == ""
    compile_step = next(s for s in _steps("dataform-dev.yml") if s.get("id") == "compile")
    assert compile_step["env"]["RELOAD_FROM"] == "${{ github.event.inputs.reload_from }}"
