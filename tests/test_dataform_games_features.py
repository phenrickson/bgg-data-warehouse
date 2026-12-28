"""games_features is rebuilt whole, with stable list order and each game's own update time."""

import re

from tests.dataform_project import compile_project, models, reads

LINKS = {
    "categories": "category_id", "mechanics": "mechanic_id", "publishers": "publisher_id",
    "designers": "designer_id", "artists": "artist_id", "families": "family_id",
}
BUILT = models(compile_project())
FEATURES = BUILT["analytics.games_features"]


def test_games_features_is_a_full_table():
    assert FEATURES["type"] == "table"
    assert "analytics.games_features" not in FEATURES["query"].replace("`", "")


def test_lists_are_ordered_by_id_and_publishers_by_bggs_order():
    lists = re.findall(r"ARRAY_AGG\(([^)]*)\)", FEATURES["query"])
    assert len(lists) == 12
    by_position = [a for a in lists if a.endswith("ORDER BY gp.position")]
    assert [a.split()[0] for a in by_position] == ["pub.name", "gp.publisher_id"]
    assert [a for a in lists if a not in by_position and not re.search(r"ORDER BY \w+\.\w+_id$", a)] == []


def test_empty_lists_are_not_null():
    for plural, id_column in LINKS.items():
        for column in (plural, f"{id_column}s"):
            assert re.search(rf"IFNULL\(\w+\.{column}, \[\]\) AS {column}\b", FEATURES["query"]), column


def test_last_updated_comes_from_games_active():
    assert "g.last_updated" in FEATURES["query"]
    assert "CURRENT_TIMESTAMP()" not in FEATURES["query"]


def test_games_active_does_not_compare_with_the_overall_maximum():
    query = BUILT["analytics.games_active"]["incrementalQuery"].replace("`", "")
    assert "MAX(load_timestamp) FROM bgg-data-warehouse.analytics.games_active" not in query
    assert "stored.load_timestamp >= g.load_timestamp" in query


def test_run_checks_read_the_responses_and_core():
    expected = {
        "responses_untranslated": {"staging.responses_json"},
        "responses_without_a_game": {"staging.responses", "core.games"},
        "most_downloads_unusable": {"staging.responses", "core.games"},
    }
    for name, sources in expected.items():
        check = BUILT[f"analytics_assertions.{name}"]
        assert reads(check) == sources
        # No longer than the lookback, so a run can still fix whatever a check reports
        assert "TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)" in check["query"]
