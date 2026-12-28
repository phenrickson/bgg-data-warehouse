"""Sync changed games from BigQuery to Firestore, one record per game.

Runs once a day after Dataform publishes. Each game's contents are fingerprinted in
BigQuery and compared with the fingerprint saved at its last sync, so only games that
changed are downloaded and written. raw.game_syncs keeps one row per game written or
deleted; the latest row per game is what Firestore holds.

Stops before writing anything if game_profile or game_neighbors is empty, or has fewer
than 90% of the rows it had at the last sync (a half-built table). ``--full`` rewrites
every record and deletes any record not in game_profile: the repair when the record
count is wrong, and the way through a real drop. It skips the 90% check but never the
empty check.

See docs/superpowers/plans/2026-12-21-game-data-serving.md, Task 3.
"""

import argparse
import logging
import os
import sys
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from dotenv import load_dotenv
from google.cloud import bigquery

from ..utils.logging_config import setup_logging
from ..warehouse.bq import dataset, get_client
from ..warehouse.game_documents import COLLECTION, encode_record, get_firestore_client
from ..warehouse.readers.games import PROFILE_NAMES, shape_document

load_dotenv()

logger = logging.getLogger(__name__)
setup_logging()

# Part of every fingerprint. Raise it when the record's shape changes, and the next
# sync rewrites every record.
RECORD_FORMAT = "1"
BATCH_SIZE = 250  # writes per Firestore batch; each batch is all or nothing
SAVE_EVERY = 20  # batches between saves of tracking rows
MIN_SHARE = 0.9  # of the last sync's rows, below which the sync refuses
SAMPLE_SIZE = 20  # records read back after writing

# Mirrors terraform/schemas/raw_game_syncs.json (a test keeps them in step).
SCHEMA = [
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("game_id", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("fingerprint", "INTEGER", mode="NULLABLE"),
    bigquery.SchemaField("similar_lists", "INTEGER", mode="NULLABLE"),
]


class SyncRefused(RuntimeError):  # noqa: N818 (named in the plan)
    """A source table is empty or much smaller than at the last sync."""


@dataclass
class SyncResult:
    written: int
    deleted: int
    records: int  # records in Firestore after the sync
    expected: int  # rows in game_profile
    sample_mismatches: list[int] = field(default_factory=list)  # read back different


def _latest_syncs() -> str:
    return f"""latest AS (
  SELECT game_id, fingerprint, similar_lists FROM `{dataset('raw')}.game_syncs`
  WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY game_id ORDER BY synced_at DESC) = 1
)"""


def _last_sync_sql() -> str:
    return f"""-- sync:last
WITH {_latest_syncs()}
SELECT COUNTIF(fingerprint IS NOT NULL) AS games,
  IFNULL(SUM(IF(fingerprint IS NOT NULL, similar_lists, 0)), 0) AS lists
FROM latest"""


def _changes_sql() -> str:
    analytics = dataset("analytics")
    return f"""-- sync:changes
WITH lists AS (
  SELECT game_id, COUNT(*) AS similar_lists,
    ARRAY_AGG(STRUCT(profile, ARRAY(
      SELECT AS STRUCT s.game_id, s.distance
      FROM UNNEST(similar) s WITH OFFSET o ORDER BY o) AS similar) ORDER BY profile) AS lists
  FROM `{analytics}.game_neighbors` GROUP BY game_id
),
games AS (
  SELECT p AS profile_row, IFNULL(l.similar_lists, 0) AS similar_lists, l.lists,
    FARM_FINGERPRINT(CONCAT(@format, TO_JSON_STRING(p), TO_JSON_STRING(l.lists))) AS fingerprint
  FROM `{analytics}.game_profile` p LEFT JOIN lists l USING (game_id)
),
{_latest_syncs()}
SELECT g.* FROM games g LEFT JOIN latest c ON c.game_id = g.profile_row.game_id
WHERE @full OR c.fingerprint IS NULL OR c.fingerprint != g.fingerprint"""


def _gone_sql() -> str:
    return f"""-- sync:gone
WITH {_latest_syncs()}
SELECT l.game_id FROM latest l
LEFT JOIN `{dataset('analytics')}.game_profile` p USING (game_id)
WHERE l.fingerprint IS NOT NULL AND p.game_id IS NULL"""


def _ids_sql() -> str:
    return f"-- sync:ids\nSELECT game_id FROM `{dataset('analytics')}.game_profile`"


def _num_rows(bq: bigquery.Client, table: str) -> int:
    """Row count from table metadata, which costs nothing."""
    return bq.get_table(f"{dataset('analytics')}.{table}").num_rows or 0


def _guard(bq: bigquery.Client, full: bool) -> int:
    """Refuse a sync from empty or shrunken tables. Returns game_profile's row count."""
    profile = _num_rows(bq, "game_profile")
    neighbors = _num_rows(bq, "game_neighbors")
    for table, rows in (("game_profile", profile), ("game_neighbors", neighbors)):
        if rows == 0:
            raise SyncRefused(f"{table} is empty")
    if full:
        return profile

    last = next(iter(bq.query(_last_sync_sql()).result()))
    if last["games"]:  # nothing to compare with before the first sync
        for table, rows, before in (
            ("game_profile", profile, last["games"]),
            ("game_neighbors", neighbors, last["lists"]),
        ):
            if rows < MIN_SHARE * before:
                raise SyncRefused(
                    f"{table} has {rows:,} rows, under {MIN_SHARE:.0%} of the "
                    f"{before:,} at the last sync; run with --full if the drop is real"
                )
    return profile


def _similar_profiles(lists: list[dict] | None) -> dict[str, list[dict[str, Any]]]:
    by_profile = {item["profile"]: list(item["similar"]) for item in lists or []}
    return {name: by_profile.get(name, []) for name in PROFILE_NAMES}


def _save(bq: bigquery.Client, rows: list[dict]) -> None:
    """Append tracking rows with a load job, which costs nothing."""
    if not rows:
        return
    job_config = bigquery.LoadJobConfig(
        schema=SCHEMA, write_disposition=bigquery.WriteDisposition.WRITE_APPEND
    )
    bq.load_table_from_json(rows, f"{dataset('raw')}.game_syncs", job_config=job_config).result()
    rows.clear()


def _write(bq, fs, changes: Iterable[dict], now: datetime) -> tuple[int, list[tuple[str, dict]]]:
    """Write changed games in batches. Returns the count and a sample to read back.

    Tracking rows are saved every few batches and, if a batch fails, for the batches
    already committed; the error then comes out.
    """
    collection = fs.collection(COLLECTION)
    pending: list[dict] = []
    batch, staged = fs.batch(), []
    written, batches, sample = 0, 0, []
    try:
        for row in changes:
            game_id = row["profile_row"]["game_id"]
            record = encode_record(
                shape_document(dict(row["profile_row"])), _similar_profiles(row["lists"]), now
            )
            batch.set(collection.document(str(game_id)), record)
            staged.append(
                {
                    "synced_at": now.isoformat(),
                    "game_id": game_id,
                    "fingerprint": row["fingerprint"],
                    "similar_lists": row["similar_lists"],
                }
            )
            if len(sample) < SAMPLE_SIZE:
                sample.append((str(game_id), record))
            if len(staged) == BATCH_SIZE:
                batch.commit()
                written += len(staged)
                pending.extend(staged)
                batch, staged = fs.batch(), []
                batches += 1
                if batches % SAVE_EVERY == 0:
                    _save(bq, pending)
        if staged:
            batch.commit()
            written += len(staged)
            pending.extend(staged)
    finally:
        _save(bq, pending)
    return written, sample


def _delete(bq, fs, game_ids: list[int], now: datetime) -> int:
    collection = fs.collection(COLLECTION)
    pending: list[dict] = []
    try:
        for start in range(0, len(game_ids), BATCH_SIZE):
            chunk = game_ids[start : start + BATCH_SIZE]
            batch = fs.batch()
            for game_id in chunk:
                batch.delete(collection.document(str(game_id)))
            batch.commit()
            pending.extend(
                {"synced_at": now.isoformat(), "game_id": g, "fingerprint": None,
                 "similar_lists": None}
                for g in chunk
            )
    finally:
        _save(bq, pending)
    return len(game_ids)


def _strays(bq, fs) -> set[int]:
    """Records in Firestore for games not in game_profile, tracked or not (``--full`` only)."""
    ids = {r["game_id"] for r in bq.query(_ids_sql()).result()}
    stored = {ref.id for ref in fs.collection(COLLECTION).list_documents()}
    odd = sorted(i for i in stored if not i.isdigit())
    if odd:  # the sync only writes game IDs; leave anything else for a person to look at
        logger.warning("Records with IDs that are not game IDs, left alone: %s", odd[:10])
    return {int(i) for i in stored if i.isdigit() and int(i) not in ids}


def _params(full: bool) -> bigquery.QueryJobConfig:
    return bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("format", "STRING", RECORD_FORMAT),
            bigquery.ScalarQueryParameter("full", "BOOL", full),
        ]
    )


def run(bq, fs, now: datetime, full: bool = False) -> SyncResult:
    """Sync changed games, delete games that left game_profile, and check the result.

    Raises SyncRefused, having written nothing, if a source table is empty or shrank.
    """
    expected = _guard(bq, full)

    changes = bq.query(_changes_sql(), job_config=_params(full)).result()
    written, sample = _write(bq, fs, changes, now)

    gone = {r["game_id"] for r in bq.query(_gone_sql()).result()}
    if full:
        gone |= _strays(bq, fs)
    deleted = _delete(bq, fs, sorted(gone), now)

    collection = fs.collection(COLLECTION)
    records = collection.count().get()[0][0].value
    mismatches = [
        int(doc_id)
        for doc_id, record in sample
        if (collection.document(doc_id).get().to_dict() or {}) != record
    ]
    return SyncResult(written, deleted, records, expected, mismatches)


def _report(result: SyncResult) -> None:
    lines = [
        "### Firestore sync",
        "",
        f"- Written: {result.written:,}",
        f"- Deleted: {result.deleted:,}",
        f"- Records: {result.records:,} (game_profile has {result.expected:,})",
    ]
    if result.sample_mismatches:
        lines.append(f"- Read back different: {result.sample_mismatches}")
    for line in lines[2:]:
        logger.info(line[2:])
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")


def main(argv: list[str] | None = None, *, bq=None, fs=None, now: datetime | None = None) -> int:
    """Entry point. Returns 1 on a refusal, an error, a wrong count or a bad read-back."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--full", action="store_true", help="rewrite every record")
    args = parser.parse_args(argv)
    try:
        result = run(
            bq or get_client(), fs or get_firestore_client(), now or datetime.now(UTC), args.full
        )
    except SyncRefused as e:
        logger.error("Sync refused: %s", e)
        return 1
    except Exception as e:
        logger.error("Sync failed: %s", e)
        return 1
    _report(result)
    if result.records != result.expected:
        logger.error(
            "Firestore holds %d records but game_profile has %d rows; run with --full",
            result.records, result.expected,
        )
        return 1
    if result.sample_mismatches:
        logger.error("Records read back different from what was written")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
