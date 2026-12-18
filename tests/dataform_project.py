"""Compile the Dataform project for tests. Offline: no credentials, no BigQuery."""

import json
import shutil
import subprocess
import tempfile
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


@lru_cache(maxsize=None)
def _project_copy() -> tempfile.TemporaryDirectory:
    """Only the Dataform files: the CLI copies its whole folder, .venv and all, on each run."""
    copy = tempfile.TemporaryDirectory(prefix="dataform-test-")
    for folder in ("definitions", "includes"):
        shutil.copytree(ROOT / folder, Path(copy.name) / folder)
    shutil.copy(ROOT / "workflow_settings.yaml", copy.name)
    return copy


class DataformCompileError(Exception):
    pass


@lru_cache(maxsize=None)
def compile_project(suffix: str | None = None, as_of: str | None = None, reload_from: str | None = None) -> dict:
    command = [shutil.which("npx"), "-y", "@dataform/cli@3.0.0", "compile", ".", "--json"]
    if suffix:
        command.append(f"--schema-suffix={suffix}")
    variables = {"as_of": as_of, "reload_from": reload_from}
    if given := [f"{k}={v}" for k, v in variables.items() if v is not None]:
        command.append(f"--vars={','.join(given)}")
    run = subprocess.run(command, cwd=_project_copy().name, capture_output=True, text=True, encoding="utf-8")
    start = run.stdout.find("{")
    if start < 0:
        raise DataformCompileError(run.stdout + run.stderr)
    graph = json.loads(run.stdout[start:])
    if errors := graph.get("graphErrors", {}).get("compilationErrors"):
        raise DataformCompileError("; ".join(e["message"] for e in errors))
    if run.returncode:
        raise DataformCompileError(run.stderr)
    return graph


def models(graph: dict) -> dict[str, dict]:
    """Every table, view, operation and assertion, keyed schema.name."""
    actions = [a for kind in ("tables", "operations", "assertions") for a in graph.get(kind, [])]
    return {f"{a['target']['schema']}.{a['target']['name']}": a for a in actions}


def reads(model: dict) -> set[str]:
    return {f"{d['schema']}.{d['name']}" for d in model.get("dependencyTargets", [])}
