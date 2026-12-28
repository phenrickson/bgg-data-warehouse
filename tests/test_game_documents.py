"""The Firestore game record: what the sync writes and what the API reads back.

See docs/superpowers/plans/2026-12-21-game-data-serving.md, Task 2.
"""

import json
from datetime import UTC, datetime

from fastapi.encoders import jsonable_encoder

from src.warehouse.game_documents import decode_record, encode_record

STAMP = datetime(2026, 12, 21, 7, 0, tzinfo=UTC)
LISTS = {
    "similar": [{"game_id": 21, "name": "Carcassonne", "distance": 0.11, "geek_rating": 7.3}],
    "recommender": [],
    "sicko": [],
}
DOC = {
    "game_id": 13,
    "features": {"name": "Catan", "load_timestamp": STAMP},
    "predictions": None,
    "embedding": {"embedding_version": 6},
    "provenance": None,
}


def test_record_fields():
    record = encode_record(DOC, LISTS, STAMP)
    assert set(record) == {"document", "similar", "embedding_version", "synced_at"}
    assert json.loads(record["similar"]) == {
        "similar": [{"game_id": 21, "distance": 0.11}],
        "recommender": [],
        "sicko": [],
    }
    assert record["embedding_version"] == 6 and record["synced_at"] == STAMP


def test_round_trip_is_the_api_response_without_similar_names():
    got = decode_record(encode_record(DOC, LISTS, STAMP), "similar")
    ids = {"similar": [{"game_id": 21, "distance": 0.11}], "recommender": [], "sicko": []}
    assert got == jsonable_encoder({**DOC, "similar": ids["similar"], "similar_profiles": ids})


def test_no_embedding_means_no_version():
    assert encode_record({**DOC, "embedding": None}, LISTS, STAMP)["embedding_version"] is None


def test_nan_and_infinity_become_null():
    doc = {**DOC, "predictions": {"a": float("nan"), "b": [float("inf")]}}
    assert decode_record(encode_record(doc, LISTS, STAMP), "similar")["predictions"] == {
        "a": None,
        "b": [None],
    }


# --- load_game: Firestore behind GAME_SOURCE, BigQuery behind that ------------------

import logging  # noqa: E402

import pytest  # noqa: E402
from google.api_core.exceptions import ServiceUnavailable  # noqa: E402

from src.warehouse import game_documents  # noqa: E402
from src.warehouse.game_documents import load_game  # noqa: E402
from src.warehouse.readers import games  # noqa: E402

FROM_BIGQUERY = {"game_id": 13, "source": "bigquery"}


class _Snap:
    def __init__(self, data):
        self._data, self.exists = data, data is not None

    def to_dict(self):
        return self._data


class _FS:
    """One collection, one document; records every read and its arguments."""

    def __init__(self, record=None, error=None):
        self.record, self.error, self.reads = record, error, []

    def collection(self, name):
        assert name == "games"
        return self

    def document(self, doc_id):
        self.doc_id = doc_id
        return self

    def get(self, **kwargs):
        self.reads.append((self.doc_id, kwargs))
        if self.error:
            raise self.error
        return _Snap(self.record)


@pytest.fixture
def bigquery(monkeypatch):
    calls = []

    def fake(game_id, client=None, profile="similar"):
        calls.append((game_id, profile))
        return None if game_id == 999999 else FROM_BIGQUERY

    monkeypatch.setattr(games, "get_game", fake)
    return calls


@pytest.fixture
def firestore(monkeypatch):
    def use(fs=None, error=None):
        def client():
            if error:
                raise error
            return fs

        monkeypatch.setattr(game_documents, "get_firestore_client", client)
        monkeypatch.setenv("GAME_SOURCE", "firestore")
        return fs

    return use


@pytest.mark.parametrize("value", [None, "Firestor", "FIRESTORE", ""])
def test_bigquery_is_the_default(monkeypatch, bigquery, value):
    created = []
    monkeypatch.setattr(game_documents, "get_firestore_client", lambda: created.append(1))
    if value is None:
        monkeypatch.delenv("GAME_SOURCE", raising=False)
    else:
        monkeypatch.setenv("GAME_SOURCE", value)

    assert load_game(13) == FROM_BIGQUERY
    assert created == [] and bigquery == [(13, "similar")]


def test_firestore_answers_with_one_read(bigquery, firestore):
    fs = firestore(_FS(encode_record(DOC, LISTS, STAMP)))

    got = load_game(13)

    assert fs.reads == [("13", {"timeout": 2, "retry": None})]
    assert bigquery == []
    assert got["features"]["name"] == "Catan"


def test_profile_picks_the_top_level_list(bigquery, firestore):
    lists = {**LISTS, "sicko": [{"game_id": 99, "distance": 0.5}]}
    firestore(_FS(encode_record(DOC, lists, STAMP)))

    got = load_game(13, profile="sicko")

    assert got["similar"] == got["similar_profiles"]["sicko"] == [{"game_id": 99, "distance": 0.5}]


def _assert_fell_back(got, bigquery, caplog, reason):
    assert got == FROM_BIGQUERY and bigquery == [(13, "similar")]
    assert f"game_document_fallback reason={reason} game_id=13" in caplog.text


def test_missing_record_asks_bigquery(bigquery, firestore, caplog):
    firestore(_FS(None))
    with caplog.at_level(logging.WARNING):
        got = load_game(13)
    _assert_fell_back(got, bigquery, caplog, "missing")


def test_firestore_error_asks_bigquery(bigquery, firestore, caplog):
    firestore(_FS(error=ServiceUnavailable("down")))
    with caplog.at_level(logging.WARNING):
        got = load_game(13)
    _assert_fell_back(got, bigquery, caplog, "error")
    assert "down" in caplog.text


def test_client_failure_asks_bigquery(bigquery, firestore, caplog):
    firestore(error=RuntimeError("no credentials"))
    with caplog.at_level(logging.WARNING):
        got = load_game(13)
    _assert_fell_back(got, bigquery, caplog, "error")


@pytest.mark.parametrize(
    "record",
    [
        {"document": "{", "similar": "{}", "embedding_version": 6, "synced_at": STAMP},
        {"similar": "{}", "embedding_version": 6, "synced_at": STAMP},
    ],
)
def test_broken_record_asks_bigquery(bigquery, firestore, caplog, record):
    firestore(_FS(record))
    with caplog.at_level(logging.WARNING):
        got = load_game(13)
    _assert_fell_back(got, bigquery, caplog, "error")


def test_unknown_profile_raises_before_any_read(bigquery, firestore):
    fs = firestore(_FS(encode_record(DOC, LISTS, STAMP)))
    with pytest.raises(ValueError):
        load_game(13, profile="bogus")
    assert fs.reads == [] and bigquery == []
