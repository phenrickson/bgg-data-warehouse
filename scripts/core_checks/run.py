"""Compare two builds of core, row by row. Read-only.

  python scripts/core_checks/run.py --dry-run                 # bytes only
  python scripts/core_checks/run.py                           # core against core_dev
  python scripts/core_checks/run.py --left core_dev --right core_asof_20261223
  python scripts/core_checks/run.py --right core_asof_20260630 --through 2026-06-30

Uses the bq CLI's own login. Temporary: goes away with the Python processor.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

PROJECT = "bgg-data-warehouse"
SCHEMAS = Path(__file__).resolve().parents[2] / "terraform/schemas"
HISTORY = ["games", "rankings"]
NAMES = {
    "categories": "category_id", "mechanics": "mechanic_id", "families": "family_id",
    "designers": "designer_id", "artists": "artist_id", "publishers": "publisher_id",
}
CURRENT = [f"game_{n}" for n in [*NAMES, "expansions", "implementations"]] + [
    "alternate_names", "player_counts", "language_dependence", "suggested_ages",
]
FEATURES = [
    "name", "year_published", "bayes_average", "average_rating", "average_weight", "users_rated",
    "hurdle", "geek_rating", "complexity", "rating", "log_users_rated", "num_weights", "min_players",
    "max_players", "min_playtime", "max_playtime", "min_age", "image", "thumbnail", "description",
    "load_timestamp",
]


def columns(table: str) -> str:
    names = [c["name"] for c in json.loads((SCHEMAS / f"{table}.json").read_text())]
    # Only Dataform fills in position
    return ", ".join(n for n in names if (table, n) != ("game_publishers", "position"))


def difference(left: str, right: str, ctes: str = "") -> str:
    """Rows on one side only, with total and distinct counts, and examples."""
    return f"""WITH {ctes}
l AS ({left}),
r AS ({right}),
only_left AS (SELECT * FROM l EXCEPT DISTINCT SELECT * FROM r),
only_right AS (SELECT * FROM r EXCEPT DISTINCT SELECT * FROM l)
SELECT
  (SELECT COUNT(*) FROM l) AS left_rows,
  (SELECT COUNT(*) FROM r) AS right_rows,
  (SELECT COUNT(*) FROM only_left) AS only_left,
  (SELECT COUNT(*) FROM only_right) AS only_right,
  ARRAY(SELECT SUBSTR(TO_JSON_STRING(x), 1, 400) FROM only_left x ORDER BY 1 LIMIT 20) AS left_examples,
  ARRAY(SELECT SUBSTR(TO_JSON_STRING(x), 1, 400) FROM only_right x ORDER BY 1 LIMIT 20) AS right_examples"""


def queries(left: str, right: str, through: str | None) -> dict[str, str]:
    def newest(dataset: str) -> str:
        return f"SELECT game_id, MAX(load_timestamp) AS t FROM `{PROJECT}.{dataset}.games` GROUP BY game_id"

    # Both sides up to the older of the two newest downloads
    limit = (
        f'TIMESTAMP_ADD(TIMESTAMP("{through}"), INTERVAL 1 DAY)' if through else
        "TIMESTAMP_ADD(LEAST("
        f"(SELECT MAX(load_timestamp) FROM `{PROJECT}.{left}.games`), "
        f"(SELECT MAX(load_timestamp) FROM `{PROJECT}.{right}.games`)), INTERVAL 1 MICROSECOND)"
    )
    # With --through, the right side is not limited: it must not hold anything later
    right_limit = "" if through else f" WHERE load_timestamp < {limit}"
    same = f"same AS (SELECT game_id FROM ({newest(left)}) JOIN ({newest(right)}) USING (game_id, t)),"
    found = {}
    for t in HISTORY:
        found[t] = difference(
            f"SELECT {columns(t)} FROM `{PROJECT}.{left}.{t}` WHERE load_timestamp < {limit}",
            f"SELECT {columns(t)} FROM `{PROJECT}.{right}.{t}`{right_limit}",
        )
    if through:
        return found
    for t in CURRENT:
        sides = [
            f"SELECT {columns(t)} FROM `{PROJECT}.{d}.{t}` WHERE game_id IN (SELECT game_id FROM same)"
            for d in (left, right)
        ]
        found[t] = difference(*sides, same)
    for t, key in NAMES.items():
        found[t] = difference(*(f"SELECT {key} FROM `{PROJECT}.{d}.{t}`" for d in (left, right)))
        found[f"{t} (names)"] = difference(*(f"SELECT {key}, name FROM `{PROJECT}.{d}.{t}`" for d in (left, right)))

    # games_features, leaving out names that differ between the two sides
    renamed = " UNION DISTINCT ".join(
        f"SELECT n FROM `{PROJECT}.{left}.{t}` a JOIN `{PROJECT}.{right}.{t}` b USING ({key}), "
        "UNNEST([a.name, b.name]) n WHERE a.name != b.name"
        for t, key in NAMES.items()
    )
    lists = ", ".join(
        f"TO_JSON_STRING(ARRAY(SELECT n FROM UNNEST({t}) n WHERE n NOT IN UNNEST(renamed.names) ORDER BY n)) AS {t}"
        for t in NAMES
    )
    found["games_features"] = difference(
        *(
            f"SELECT game_id, {', '.join(FEATURES)}, {lists} "
            f"FROM `{PROJECT}.{d.replace('core', 'analytics', 1)}.games_features`, renamed "
            "WHERE game_id IN (SELECT game_id FROM same)"
            for d in (left, right)
        ),
        f"{same}\nrenamed AS (SELECT IFNULL(ARRAY_AGG(n), []) AS names FROM ({renamed})),",
    )
    if right == "core_dev":
        found["translation"] = difference(
            f"SELECT record_id FROM `{PROJECT}.raw.raw_responses` WHERE TRIM(response_data) != '' "
            f"AND fetch_timestamp <= (SELECT MAX(fetch_timestamp) FROM `{PROJECT}.staging_dev.responses_json`)",
            f"SELECT record_id FROM `{PROJECT}.staging_dev.responses_json`",
        )
    return found


def bq(sql: str, dry_run: bool) -> dict:
    assert sql.startswith("WITH"), "read-only"
    command = [shutil.which("bq.cmd") or shutil.which("bq"), f"--project_id={PROJECT}", "--format=json",
               "query", "--use_legacy_sql=false"] + (["--dry_run"] if dry_run else [])
    run = subprocess.run(command, input=sql, capture_output=True, text=True, encoding="utf-8",
                         env={**os.environ, "PYTHONUTF8": "1"})
    if run.returncode:
        raise RuntimeError(run.stdout + run.stderr)
    result = json.loads(run.stdout[min(i for i in (run.stdout.find("["), run.stdout.find("{")) if i >= 0):])
    return result if dry_run else result[0]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--left", default="core")
    parser.add_argument("--right", default="core_dev")
    parser.add_argument("--through", help="compare history up to this day; right must hold nothing later")
    parser.add_argument("--only", nargs="*")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    found = queries(args.left, args.right, args.through)
    if args.only:
        found = {k: v for k, v in found.items() if k in args.only}

    with ThreadPoolExecutor(4) as pool:
        results = dict(zip(found, pool.map(lambda q: bq(q, args.dry_run), found.values())))
    if args.dry_run:
        sizes = {k: int(v["statistics"]["totalBytesProcessed"]) / 1e9 for k, v in results.items()}
        for k, gb in sizes.items():
            print(f"{k:28} {gb:7.2f} GB")
        print(f"{'total':28} {sum(sizes.values()):7.2f} GB")
        return

    print(f"{'table':28} {args.left:>12} {args.right:>20} {'only left':>10} {'only right':>10}")
    for k, v in results.items():
        print(f"{k:28} {v['left_rows']:>12} {v['right_rows']:>20} {v['only_left']:>10} {v['only_right']:>10}")
    differs = [k for k, v in results.items() if v["left_rows"] != v["right_rows"] or v["only_left"] != "0" or v["only_right"] != "0"]
    for k in differs:
        for side in ("left", "right"):
            for example in results[k][f"{side}_examples"][:5]:
                print(f"  {k} only {side}: {example}")
    sys.exit(1 if differs else 0)


if __name__ == "__main__":
    main()
