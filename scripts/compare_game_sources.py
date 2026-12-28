"""Compare /games/{id} pages from BigQuery and from Firestore, before switching GAME_SOURCE.

Samples 1,000 games: the 400 most rated, 400 random games with under 30 ratings and 200
upcoming. Fetches each from both sources, 16 at a time, and reports every game whose
pages differ, by field path. BigQuery's similar games are cut to ``game_id`` and
``distance`` first, since that is all a record keeps. The Firestore side reads the
record directly, not through ``load_game``, so a fallback to BigQuery can't pass as a
match. Then times 100 games from each source, one at a time with BigQuery's cache off,
and prints both medians.

Reads about 20 GB of BigQuery (each lookup is billed at the 10 MB minimum) and about
1,100 Firestore records. Exits 1 on any difference or missing record.

    uv run --extra api python -m scripts.compare_game_sources

See docs/superpowers/plans/2026-12-21-game-data-serving.md, Task 6.
"""

import argparse
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from fastapi.encoders import jsonable_encoder
from google.cloud import bigquery

from src.warehouse.bq import _cfg, dataset
from src.warehouse.game_documents import COLLECTION, decode_record, get_firestore_client
from src.warehouse.readers import games

SIMILAR_KEYS = ("game_id", "distance")
WORKERS = 16
SHOWN = 20  # differing games listed in the report

SAMPLE_SQL = """
WITH p AS (SELECT game_id, users_rated, year_published FROM `{table}`)
(SELECT game_id FROM p ORDER BY users_rated DESC LIMIT @top)
UNION ALL
(SELECT game_id FROM p WHERE IFNULL(users_rated, 0) < 30 ORDER BY RAND() LIMIT @few)
UNION ALL
(SELECT game_id FROM p WHERE year_published > EXTRACT(YEAR FROM CURRENT_DATE())
 ORDER BY RAND() LIMIT @upcoming)
"""


def _cut(rows: list[dict] | None) -> list[dict] | None:
    if rows is None:
        return None
    return [{k: r.get(k) for k in SIMILAR_KEYS} for r in rows]


def _as_firestore_keeps(page: dict[str, Any]) -> dict[str, Any]:
    """A BigQuery page with similar games cut to what a record keeps."""
    page = dict(page)
    if "similar" in page:
        page["similar"] = _cut(page["similar"])
    if isinstance(page.get("similar_profiles"), dict):
        page["similar_profiles"] = {k: _cut(v) for k, v in page["similar_profiles"].items()}
    return page


def _paths(a: Any, b: Any, path: str) -> list[str]:
    if isinstance(a, dict) and isinstance(b, dict):
        out = []
        for key in sorted(set(a) | set(b)):
            sub = f"{path}.{key}" if path else str(key)
            if key not in a or key not in b:
                out.append(sub)
            else:
                out.extend(_paths(a[key], b[key], sub))
        return out
    return [] if a == b else [path]  # lists are compared whole: order matters


def differences(bigquery_page: dict[str, Any], firestore_page: dict[str, Any]) -> list[str]:
    """Field paths where the two pages differ, after cutting BigQuery's similar games."""
    left = jsonable_encoder(_as_firestore_keeps(bigquery_page))
    right = jsonable_encoder(firestore_page)
    return _paths(left, right, "")


def _sample(bq: bigquery.Client, top: int, few: int, upcoming: int) -> list[int]:
    job = bq.query(
        SAMPLE_SQL.format(table=f"{dataset('analytics')}.game_profile"),
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("top", "INT64", top),
                bigquery.ScalarQueryParameter("few", "INT64", few),
                bigquery.ScalarQueryParameter("upcoming", "INT64", upcoming),
            ]
        ),
    )
    return [r["game_id"] for r in job.result()]


def _from_firestore(fs, game_id: int) -> dict[str, Any] | None:
    snap = fs.collection(COLLECTION).document(str(game_id)).get(timeout=10)
    return decode_record(snap.to_dict(), games.DEFAULT_PROFILE) if snap.exists else None


def _compare(bq, fs, game_id: int) -> tuple[int, list[str]]:
    bq_page = games.get_game(game_id, client=bq)
    fs_page = _from_firestore(fs, game_id)
    if bq_page is None and fs_page is None:
        return game_id, []
    if bq_page is None or fs_page is None:
        return game_id, ["<missing in " + ("BigQuery" if bq_page is None else "Firestore") + ">"]
    return game_id, differences(bq_page, fs_page)


def _median_ms(fn, ids: list[int]) -> float:
    times = []
    for game_id in ids:
        start = time.perf_counter()
        fn(game_id)
        times.append((time.perf_counter() - start) * 1000)
    return statistics.median(times)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--top", type=int, default=400)
    parser.add_argument("--few", type=int, default=400)
    parser.add_argument("--upcoming", type=int, default=200)
    parser.add_argument("--timed", type=int, default=100)
    args = parser.parse_args(argv)

    project = _cfg()["project"]["id"]
    bq = bigquery.Client(project=project)
    fs = get_firestore_client()

    ids = _sample(bq, args.top, args.few, args.upcoming)
    print(f"Comparing {len(ids):,} games ({args.top} most rated, {args.few} under 30 "
          f"ratings, {args.upcoming} upcoming)")
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        results = list(pool.map(lambda g: _compare(bq, fs, g), ids))
    bad = [(g, d) for g, d in results if d]
    print(f"Matching: {len(results) - len(bad):,}   Different: {len(bad):,}")
    for game_id, paths in bad[:SHOWN]:
        print(f"  {game_id}: {', '.join(paths)}")

    uncached = bigquery.Client(
        project=project, default_query_job_config=bigquery.QueryJobConfig(use_query_cache=False)
    )
    timed = ids[: args.timed]
    bq_ms = _median_ms(lambda g: games.get_game(g, client=uncached), timed)
    fs_ms = _median_ms(lambda g: _from_firestore(fs, g), timed)
    print(f"Median over {len(timed)} games, one at a time: BigQuery {bq_ms:.0f} ms "
          f"(cache off), Firestore {fs_ms:.0f} ms")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
