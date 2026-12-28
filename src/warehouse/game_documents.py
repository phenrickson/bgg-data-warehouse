"""One game's record in Firestore: what the sync writes and what the API reads back.

A record is the game document ``/games/{id}`` returns, minus the names on its similar
games: the viewer takes those from its catalog. Both parts are stored as JSON text,
which is smaller than nested Firestore values, and nothing searches inside them.

    document           JSON text: game_id, features, predictions, embedding, provenance
    similar            JSON text: {profile: [{game_id, distance}, ...]} for every profile
    embedding_version  the embedding the similar lists came from, or None
    synced_at          when the sync wrote the record

The JSON is written the way FastAPI's ``jsonable_encoder`` writes the same values, so a
page read from Firestore is the response BigQuery would have given. NaN and infinity
become null: JSON has no way to write them, and one bad value must not stop the sync.

See docs/superpowers/plans/2026-12-21-game-data-serving.md.
"""

import json
import math
from datetime import date, datetime, time
from decimal import Decimal
from functools import lru_cache
from typing import Any

from google.cloud import firestore

from src.warehouse.bq import _cfg

COLLECTION = "games"


@lru_cache(maxsize=1)
def get_firestore_client() -> firestore.Client:
    """Return a Firestore client for the ``(default)`` database of the configured project."""
    return firestore.Client(project=_cfg()["project"]["id"])


def _plain(value: Any) -> Any:
    """``value`` as JSON-ready data, as ``jsonable_encoder`` writes the types BigQuery returns."""
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, list | tuple | set | frozenset):
        return [_plain(v) for v in value]
    if isinstance(value, datetime | date | time):
        return value.isoformat()
    if isinstance(value, Decimal):
        # jsonable_encoder's rule: whole numbers as int, the rest as float.
        if value.is_finite() and value.as_tuple().exponent >= 0:
            return int(value)
        value = float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def _json(value: Any) -> str:
    return json.dumps(_plain(value), separators=(",", ":"), allow_nan=False)


def encode_record(
    document: dict[str, Any],
    similar_profiles: dict[str, list[dict[str, Any]]],
    synced_at: datetime,
) -> dict[str, Any]:
    """The Firestore record for one game.

    ``document`` is ``games.shape_document``'s result; ``similar_profiles`` maps each
    profile to its neighbour rows, of which only ``game_id`` and ``distance`` are kept.
    """
    lists = {
        name: [{"game_id": r["game_id"], "distance": r["distance"]} for r in rows]
        for name, rows in similar_profiles.items()
    }
    embedding = document.get("embedding") or {}
    return {
        "document": _json(document),
        "similar": _json(lists),
        "embedding_version": embedding.get("embedding_version"),
        "synced_at": synced_at,
    }


def decode_record(record: dict[str, Any], profile: str) -> dict[str, Any]:
    """The ``/games/{id}`` response from a record, with ``profile``'s list as ``similar``.

    Raises ``KeyError`` or ``ValueError`` on a record that is missing a field or holds
    broken JSON; the caller falls back to BigQuery.
    """
    document = json.loads(record["document"])
    lists = json.loads(record["similar"])
    return {**document, "similar": lists[profile], "similar_profiles": lists}
