"""A build can be limited to responses downloaded up to a date, in one place only."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from tests.dataform_project import DataformCompileError, compile_project, models, reads


def _query(**kwargs) -> str:
    name = f"staging_{kwargs['suffix']}" if "suffix" in kwargs else "staging"
    return models(compile_project(**kwargs))[f"{name}.responses"]["query"]


def test_no_date_means_no_filter():
    assert "WHERE" not in _query()


def test_date_is_included():
    expected = 'fetch_timestamp < TIMESTAMP_ADD(TIMESTAMP("2026-06-30"), INTERVAL 1 DAY)'
    assert expected in _query(suffix="asof_20260630", as_of="2026-06-30")


def test_bad_dates_stop_the_build():
    def error(value: str) -> str:
        with pytest.raises(DataformCompileError) as caught:
            compile_project(as_of=value)
        return str(caught.value)

    values = ["junk", "06/30/2026", "2026-6-30", "2026-02-31"]
    with ThreadPoolExecutor(4) as pool:
        for value, message in zip(values, pool.map(error, values)):
            assert f'as_of must be a date (YYYY-MM-DD), got "{value}"' in message


def test_a_bad_reload_date_stops_the_build():
    with pytest.raises(DataformCompileError, match="reload_from must be a date"):
        compile_project(reload_from="2026-02-31")


def test_reload_from_replaces_the_lookback_everywhere():
    normal, reloading = models(compile_project()), models(compile_project(reload_from="2026-06-30"))
    for name in ("staging.responses_json", "staging.latest_responses", "staging.link_names", "core.games", "core.rankings"):
        assert "INTERVAL 7 DAY" in normal[name]["incrementalPreOps"][0], name
        assert 'DECLARE since TIMESTAMP DEFAULT TIMESTAMP "2026-06-30"' in reloading[name]["incrementalPreOps"][0], name


def test_suffix_moves_every_target():
    graph = compile_project(suffix="asof_20260630", as_of="2026-06-30")
    schemas = {name.split(".")[0] for name in models(graph)}
    assert [s for s in schemas if not s.endswith("_asof_20260630")] == []


def test_only_known_models_bypass_the_filter():
    readers = {"raw.raw_responses": set(), "staging.responses_json": set()}
    for name, model in models(compile_project()).items():
        for source in readers.keys() & reads(model):
            readers[source].add(name.split(".")[1])
    assert readers["raw.raw_responses"] == {"responses_json"}
    assert readers["staging.responses_json"] == {"responses", "link_names", "responses_untranslated"}
