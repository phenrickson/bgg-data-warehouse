"""Fetch BGG's hot list and append it to raw.hot_games.

One request a day for BGG's current top 50 board games, ranked by its own measure of
attention. Every fetch is kept: a rerun on the same day adds a second list, and
anything built on the table takes the latest list per day.
See docs/superpowers/specs/2026-12-17-hot-games-design.md.

Environment variables:
- BGG_API_TOKEN: required (BGG's XML API rejects anonymous requests)
"""

import logging
import sys
from datetime import UTC, datetime

from dotenv import load_dotenv
from google.cloud import bigquery

from ..api_client.client import BGGAPIClient
from ..config import get_bigquery_config
from ..utils.logging_config import setup_logging

load_dotenv()

logger = logging.getLogger(__name__)
setup_logging()

RAW_DATASET = "raw"
HOT_GAMES_TABLE = "hot_games"

# Mirrors terraform/schemas/raw_hot_games.json (a test keeps them in step).
SCHEMA = [
    bigquery.SchemaField("fetch_timestamp", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("rank", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("game_id", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("year_published", "INTEGER", mode="NULLABLE"),
    bigquery.SchemaField("thumbnail", "STRING", mode="NULLABLE"),
]


def _value(item: dict, key: str) -> str | None:
    """The value attribute of one child element, None if it is missing."""
    child = item.get(key)
    return child.get("@value") if isinstance(child, dict) else None


def parse_hot(data: dict | None, fetch_timestamp: datetime) -> list[dict]:
    """Rows for raw.hot_games from a parsed hot-list response.

    Raises KeyError or ValueError on an item without a usable id or rank.
    """
    items = (data or {}).get("items") or {}
    items = items.get("item", []) if isinstance(items, dict) else []
    if isinstance(items, dict):  # xmltodict gives a lone item as a dict
        items = [items]

    rows = []
    for item in items:
        year = _value(item, "yearpublished")
        rows.append(
            {
                "fetch_timestamp": fetch_timestamp.isoformat(),
                "rank": int(item["@rank"]),
                "game_id": int(item["@id"]),
                "name": _value(item, "name"),
                "year_published": int(year) if year else None,
                "thumbnail": _value(item, "thumbnail"),
            }
        )
    return rows


def run(client: BGGAPIClient, bq_client: bigquery.Client, project_id: str, now: datetime) -> int:
    """Fetch, parse and append one hot list. Returns the number of games written.

    Raises before writing anything if the request fails, the list is empty or an item
    can't be parsed.
    """
    data = client.get_hot()
    if data is None:
        raise RuntimeError("BGG hot-list request failed")

    rows = parse_hot(data, now)
    if not rows:
        raise RuntimeError("BGG returned an empty hot list")

    table_id = f"{project_id}.{RAW_DATASET}.{HOT_GAMES_TABLE}"
    job_config = bigquery.LoadJobConfig(
        schema=SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )
    bq_client.load_table_from_json(rows, table_id, job_config=job_config).result()
    logger.info("Wrote %d hot games to %s", len(rows), table_id)
    return len(rows)


def main() -> None:
    """Main entry point: exits 1, having written nothing, if the fetch fails."""
    project_id = get_bigquery_config()["project"]["id"]
    try:
        run(BGGAPIClient(), bigquery.Client(project=project_id), project_id, datetime.now(UTC))
    except Exception as e:
        logger.error("Hot-list fetch failed: %s", e)
        sys.exit(1)


if __name__ == "__main__":
    main()
