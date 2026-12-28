"""What the core models do with made-up responses, run by BigQuery itself.

Reads and writes only temporary tables. Needs credentials that can run a query:

  uv run --all-extras python -m pytest -m integration tests/test_core_models_bigquery.py
"""

from datetime import UTC, datetime, timedelta

import pytest

from tests.dataform_run import Replay

pytestmark = pytest.mark.integration

NOW = datetime.now(UTC).replace(microsecond=0)


def ago(days: float) -> datetime:
    return NOW - timedelta(days=days)


def link(kind: str, id_: int, name: str, **extra) -> dict:
    return {"@type": f"boardgame{kind}", "@id": str(id_), "@value": name, **extra}


def item(id_: int, name: str, links: list[dict], rank: str = "Not Ranked", year: str = "2020") -> dict:
    return {
        "@type": "boardgame",
        "@id": str(id_),
        "name": [{"@type": "primary", "@sortindex": "1", "@value": name}],
        "yearpublished": {"@value": year},
        "minplayers": {"@value": "2"},
        "maxplayers": {"@value": "5"},
        "description": "It's a \"test\"\n",
        "link": links,
        "statistics": {"ratings": {
            "usersrated": {"@value": "50"},
            "average": {"@value": "7.5"},
            "ranks": {"rank": {"@type": "subtype", "@name": "boardgame", "@value": rank}},
        }},
    }


def response(*items: dict) -> str:
    """The text the downloader saves: Python's repr of the parsed XML."""
    return repr({"items": {"@termsofuse": "x", "item": items[0] if len(items) == 1 else list(items)}})


DICE, CARDS = link("mechanic", 1, "Dice"), link("mechanic", 2, "Cards")
# As BGG lists them: the original first, then the rest by name. IDs are in another order.
KOSMOS, NINES, ALBI = (link("publisher", i, n) for i, n in [(37, "KOSMOS"), (267, "999 Games"), (4, "Albi")])
PUBLISHERS = [KOSMOS, NINES, ALBI, NINES]
UNREADABLE = "{'items': OrderedDict()}"


def several_days() -> Replay:
    r = Replay(["core.rankings", "analytics.games_features"])

    # Day one, built from scratch
    r.download("a-old", 1, ago(6), response(item(1, "Old name", [link("mechanic", 1, "Dice (old)"), CARDS], "9")))
    r.download("a-new", 1, ago(5), response(item(1, "Game one", [DICE, *PUBLISHERS, link("category", 10, "Travel")], "8")))
    r.download("a-new-twin", 1, ago(5), response(item(1, "Game one", [DICE, *PUBLISHERS, link("category", 10, "Travel")], "8")))
    r.download("b", 2, ago(5), response(item(2, "Game two", [CARDS], year="-300")))
    r.download("c", 3, ago(5), UNREADABLE)
    r.download("d", 4, ago(5), response(item(99, "Not game four", [DICE])))
    r.download("e", 5, ago(5), "")
    r.run("first")

    # Day two
    r.download("a-late", 1, ago(5.5), response(item(1, "Late name", [CARDS], "7")))
    r.download("a-blank", 1, ago(2), "")
    r.download("a-itemless", 1, ago(1), repr({"items": {"@termsofuse": "x"}}))
    r.download("b-bare", 2, ago(1), response(item(2, "Game two, renamed", [])))
    r.download("f-missed", 6, ago(20), response(item(6, "Game six", [link("mechanic", 1, "Dice (older)")], "3")))
    r.run("second")

    r.run("nothing new")

    r.correct("c", response(item(3, "Game three", [CARDS])))
    r.run("readable")

    r.run("reloaded", reload_from=ago(21).date().isoformat())
    return r


def a_bad_day() -> Replay:
    r = Replay(["core.games"])
    for n in range(1, 13):
        r.download(f"good-{n}", n, ago(2), response(item(n, f"Game {n}", [])))
    r.run("good day")
    for n in range(1, 13):
        r.download(f"bad-{n}", n, ago(0.5), UNREADABLE)
    r.run("bad day")
    return r


@pytest.fixture(scope="module")
def replays():
    """Both started at once; each takes BigQuery a minute or so."""
    return {"several days": several_days().start(), "bad day": a_bad_day().start()}


@pytest.fixture(scope="module")
def seen(replays):
    return replays["several days"].results()


def rows(seen, run: str, table: str, *columns: str) -> list[tuple]:
    return sorted(tuple(row[c] for c in columns) for row in seen.get((run, table), []))


def features(seen, run: str, game_id: int) -> dict:
    (row,) = [f for f in seen[(run, "games_features")] if int(f["game_id"]) == game_id]
    return row


def test_one_games_row_per_download(seen):
    assert rows(seen, "first", "games", "game_id", "primary_name") == [
        (1, "Game one"), (1, "Old name"), (2, "Game two"),
    ]


def test_game_columns_come_from_the_right_fields(seen):
    (game,) = [g for g in seen[("first", "games")] if g["primary_name"] == "Game two"]
    expected = {
        "min_players": 2, "max_players": 5, "year_published": -300, "users_rated": 50,
        "average_rating": 7.5, "description": "It's a \"test\"\n",
    }
    assert {k: game[k] for k in expected} == expected


def test_links_come_from_the_newest_response(seen):
    assert rows(seen, "first", "game_mechanics", "game_id", "mechanic_id") == [(1, 1), (2, 2)]
    assert rows(seen, "first", "game_categories", "game_id", "category_id") == [(1, 10)]


def test_publishers_keep_bggs_order(seen):
    for run in ("first", "second", "reloaded"):
        assert rows(seen, run, "game_publishers", "game_id", "position", "publisher_id") == [
            (1, 1, 37), (1, 2, 267), (1, 3, 4),
        ]
        one = features(seen, run, 1)
        assert one["publishers"] == ["KOSMOS", "999 Games", "Albi"]
        assert one["publisher_ids"] == [37, 267, 4]


def test_names_are_the_newest(seen):
    for run in ("first", "second", "reloaded"):
        assert rows(seen, run, "mechanics", "mechanic_id", "name") == [(1, "Dice"), (2, "Cards")]


def test_another_games_item_is_not_used(seen):
    assert 4 not in {g[0] for g in rows(seen, "reloaded", "games", "game_id")}
    assert 99 not in {g[0] for g in rows(seen, "reloaded", "games", "game_id")}


def test_a_late_response_joins_the_history_only(seen):
    assert (1, "Late name") in rows(seen, "second", "games", "game_id", "primary_name")
    assert 7 in {r[0] for r in rows(seen, "second", "rankings", "value")}
    one = features(seen, "second", 1)
    assert (one["name"], one["mechanics"]) == ("Game one", ["Dice"])


def test_blank_and_itemless_responses_keep_the_last_good_data(seen):
    assert (1, 1) in rows(seen, "second", "game_mechanics", "game_id", "mechanic_id")
    assert features(seen, "second", 1)["mechanic_ids"] == [1]


def test_a_game_that_loses_its_mechanics_has_none(seen):
    assert 2 not in {g[0] for g in rows(seen, "second", "game_mechanics", "game_id")}
    two = features(seen, "second", 2)
    assert (two["mechanics"], two["mechanic_ids"]) == ([], [])


def test_a_newer_response_replaces_the_current_row(seen):
    assert features(seen, "first", 2)["name"] == "Game two"
    assert features(seen, "second", 2)["name"] == "Game two, renamed"
    assert len(seen[("second", "games_active")]) == 2


def test_a_run_with_nothing_new_changes_nothing(seen):
    def content(run: str, table: str) -> list[str]:
        return sorted(str({k: v for k, v in row.items() if k != "last_updated"}) for row in seen[(run, table)])

    tables = {name for run, name in seen if run == "second"}
    assert {"games", "rankings", "latest_responses", "games_features"} <= tables
    for table in tables:
        assert content("nothing new", table) == content("second", table), table


def test_an_unreadable_response_is_reported_until_it_can_be_read(seen):
    for run in ("first", "second", "nothing new"):
        assert rows(seen, run, "responses_untranslated", "record_id") == [("c",)], run
    assert rows(seen, "readable", "responses_untranslated", "record_id") == []
    assert features(seen, "readable", 3)["mechanics"] == ["Cards"]


def test_a_response_that_gives_no_game_is_reported_once(seen):
    assert rows(seen, "first", "responses_without_a_game", "record_id") == [("d",)]
    assert rows(seen, "second", "responses_without_a_game", "record_id") == [("a-itemless",), ("d",)]


def test_a_few_bad_responses_do_not_stop_the_run(seen):
    for run in ("first", "second", "reloaded"):
        assert (run, "most_downloads_unusable") not in seen


def test_reloading_from_a_date_adds_what_was_missed(seen):
    assert 6 not in {g[0] for g in rows(seen, "readable", "games", "game_id")}
    added = set(rows(seen, "reloaded", "games", "game_id", "load_timestamp")) - set(
        rows(seen, "readable", "games", "game_id", "load_timestamp"))
    assert {g[0] for g in added} == {6}
    assert features(seen, "reloaded", 6)["mechanics"] == ["Dice"]


def test_reloading_repeats_nothing(seen):
    for table in ("games", "rankings"):
        found = rows(seen, "reloaded", table, "game_id", "load_timestamp")
        assert len(found) == len(set(found)), table
        assert len(found) == len(rows(seen, "readable", table, "game_id")) + 1, table


def test_a_day_when_nothing_can_be_read_stops_the_run(replays):
    found = replays["bad day"].results()
    assert ("good day", "most_downloads_unusable") not in found
    assert [(int(r["downloads"]), int(r["unusable"])) for r in found[("bad day", "most_downloads_unusable")]] == [(12, 12)]
    assert len(found[("bad day", "responses_untranslated")]) == 12
