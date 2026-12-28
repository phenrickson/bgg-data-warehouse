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
