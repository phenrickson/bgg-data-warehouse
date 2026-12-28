"""The core tables Dataform builds must have the shape Terraform gives them today."""

import json
import re

import pytest

from tests.dataform_project import ROOT, compile_project, models

TERRAFORM = (ROOT / "terraform/bigquery.tf").read_text(encoding="utf-8")
HISTORY = {"games", "rankings"}


def _terraform_core() -> dict[str, dict]:
    tables = {}
    for block in re.findall(r'resource "google_bigquery_table" "\w+" \{\n(.*?)\n\}', TERRAFORM, re.S):
        if "google_bigquery_dataset.bgg_data.dataset_id" not in block:
            continue
        schema = re.search(r"schemas/(\w+\.json)", block).group(1)
        partition = re.search(r'field\s*=\s*"(\w+)"', block)
        cluster = re.search(r"clustering\s*=\s*(\[.*?\])", block)
        tables[re.search(r'table_id\s*=\s*"(\w+)"', block).group(1)] = {
            "columns": [c["name"] for c in json.loads((ROOT / "terraform/schemas" / schema).read_text())],
            "partition": f"DATE({partition.group(1)})" if partition else None,
            "cluster": json.loads(cluster.group(1)) if cluster else None,
        }
    return tables


EXPECTED = _terraform_core()


def _core(suffix: str | None = None) -> dict[str, dict]:
    schema = f"core_{suffix}" if suffix else "core"
    built = models(compile_project(suffix=suffix))
    return {n.split(".")[1]: m for n, m in built.items() if n.split(".")[0] == schema}


def _columns(query: str) -> list[str]:
    """Names in the last top-level SELECT."""
    query = re.sub(r"--.*", "", query)
    depth, start, end = 0, None, None
    for token in re.finditer(r"\(|\)|\bSELECT\b|\bFROM\b", query):
        text = token.group()
        depth += {"(": 1, ")": -1}.get(text, 0)
        if depth == 0 and text == "SELECT":
            start, end = token.end(), None
        elif depth == 0 and text == "FROM" and end is None:
            end = token.start()
    names, depth, item = [], 0, ""
    for char in query[start:end] + ",":
        depth += {"(": 1, ")": -1}.get(char, 0)
        if char == "," and depth == 0:
            names.append(re.search(r"(\w+)\s*$", item).group(1))
            item = ""
        else:
            item += char
    return names


def test_dataform_builds_exactly_the_terraform_core_tables():
    assert len(EXPECTED) == 20
    assert set(_core()) == set(EXPECTED)
    declared = {d["target"]["schema"] for d in compile_project()["declarations"]}
    assert "core" not in declared


@pytest.mark.parametrize("table", sorted(EXPECTED))
def test_core_columns_match_terraform(table):
    assert _columns(_core()[table]["query"]) == EXPECTED[table]["columns"]


@pytest.mark.parametrize("table", sorted(EXPECTED))
def test_core_layout_matches_terraform(table):
    layout = _core()[table].get("bigquery", {})
    assert layout.get("partitionBy") == EXPECTED[table]["partition"]
    assert layout.get("clusterBy") == EXPECTED[table]["cluster"]


def test_history_is_protected_in_production_only():
    assert {n for n, m in _core().items() if m.get("protected")} == HISTORY
    assert {n for n, m in _core("dev").items() if m.get("protected")} == set()


def test_incremental_models_declare_a_lookback():
    built = models(compile_project())
    for name in ("core.games", "core.rankings", "staging.latest_responses", "staging.link_names"):
        script = built[name]["incrementalPreOps"][0].strip()
        assert script.startswith("DECLARE since") and "INTERVAL 7 DAY" in script, name


def test_implementations_keep_one_direction():
    one_way = {n for n, m in _core().items() if "NOT link.inbound" in m["query"]}
    assert one_way == {"game_implementations"}


def test_links_are_distinct():
    links = {n: m["query"] for n, m in _core().items() if "UNNEST(r.links)" in m["query"]}
    assert len(links) == 8
    publishers = links.pop("game_publishers")
    assert "GROUP BY r.game_id, link.id" in publishers
    assert all("SELECT DISTINCT" in q for q in links.values())


def test_publishers_keep_their_place_in_bggs_list():
    query = _core()["game_publishers"]["query"]
    assert "UNNEST(r.links) AS link WITH OFFSET spot" in query
    assert "ROW_NUMBER() OVER (PARTITION BY r.game_id ORDER BY MIN(spot)) AS position" in query


def test_latest_responses_stores_links_in_bggs_order():
    model = models(compile_project())["staging.latest_responses"]
    for query in (model["query"], model["incrementalQuery"]):
        links = query[:query.index("AS links")]
        assert re.search(r"'\$\.link'\)\)\) AS l WITH OFFSET spot\s+WHERE .*\s+ORDER BY spot\s+\)\s*$", links)
