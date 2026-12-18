"""fetch_hot_games: BGG's daily hot list into raw.hot_games. No network."""

import json
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

import pytest
import xmltodict

from src.pipeline import fetch_hot_games
from src.pipeline.fetch_hot_games import SCHEMA, parse_hot, run

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = xmltodict.parse((ROOT / "tests/fixtures/hot_boardgame.xml").read_text(encoding="utf-8"))
NOW = datetime(2026, 12, 17, 6, 5, tzinfo=UTC)
HOT_LIST_SIZE = 50  # BGG returns its top 50


def _client(data):
    client = mock.Mock()
    client.get_hot.return_value = data
    return client


class TestParse:
    def test_the_saved_list_gives_50_ranked_games(self):
        rows = parse_hot(FIXTURE, NOW)

        assert len(rows) == HOT_LIST_SIZE
        assert [r["rank"] for r in rows] == list(range(1, HOT_LIST_SIZE + 1))
        assert {r["fetch_timestamp"] for r in rows} == {NOW.isoformat()}
        assert rows[0] == {
            "fetch_timestamp": NOW.isoformat(),
            "rank": 1,
            "game_id": 404883,
            "name": "Lairs",
            "year_published": 2026,
            "thumbnail": rows[0]["thumbnail"],
        }
        assert rows[0]["thumbnail"].startswith("https://cf.geekdo-images.com/")
        assert (rows[-1]["game_id"], rows[-1]["name"], rows[-1]["year_published"]) == (
            338960,
            "Slay the Spire: The Board Game",
            2024,
        )

    def test_missing_year_and_thumbnail_are_null(self):
        data = {"items": {"item": {"@id": "7", "@rank": "1", "name": {"@value": "X"}}}}

        (row,) = parse_hot(data, NOW)

        assert row["year_published"] is None
        assert row["thumbnail"] is None
        assert row["name"] == "X"

    @pytest.mark.parametrize("data", [None, {}, {"items": None}, {"items": {"@termsofuse": "x"}}])
    def test_no_items_parse_to_no_rows(self, data):
        assert parse_hot(data, NOW) == []


class TestRun:
    def test_a_good_list_is_one_append_load_of_50_rows(self):
        bq = mock.Mock()

        assert run(_client(FIXTURE), bq, "proj", NOW) == HOT_LIST_SIZE

        ((rows, table_id), kwargs) = bq.load_table_from_json.call_args
        assert table_id == "proj.raw.hot_games"
        assert len(rows) == HOT_LIST_SIZE
        config = kwargs["job_config"]
        assert config.write_disposition == "WRITE_APPEND"
        assert config.schema == SCHEMA
        bq.load_table_from_json.return_value.result.assert_called_once()

    @pytest.mark.parametrize(
        "data",
        [
            None,  # the request failed
            {"items": {"@termsofuse": "x"}},  # an empty list
            {"items": {"item": [{"@rank": "1"}]}},  # an item with no id
        ],
        ids=["no-response", "empty", "malformed"],
    )
    def test_failures_write_nothing_and_raise(self, data):
        bq = mock.Mock()

        with pytest.raises((RuntimeError, KeyError, ValueError)):
            run(_client(data), bq, "proj", NOW)

        bq.load_table_from_json.assert_not_called()

    def test_main_exits_non_zero_on_failure(self, monkeypatch):
        monkeypatch.setattr(fetch_hot_games, "BGGAPIClient", lambda: _client(None))
        monkeypatch.setattr(fetch_hot_games.bigquery, "Client", mock.Mock())
        monkeypatch.setattr(
            fetch_hot_games, "get_bigquery_config", lambda: {"project": {"id": "proj"}}
        )

        with pytest.raises(SystemExit) as exit_:
            fetch_hot_games.main()

        assert exit_.value.code == 1


def test_schema_matches_terraform():
    terraform = json.loads((ROOT / "terraform/schemas/raw_hot_games.json").read_text())

    assert [(f.name, f.field_type, f.mode) for f in SCHEMA] == [
        (f["name"], f["type"], f["mode"]) for f in terraform
    ]
