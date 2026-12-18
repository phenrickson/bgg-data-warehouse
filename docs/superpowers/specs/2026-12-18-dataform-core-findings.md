# Dataform builds core: findings

Results for the checks in [the spec](2026-12-17-dataform-core-design.md). Comparisons come
from `scripts/core_checks/run.py`.

## First dev build, 2026-12-18

Branch `feat/dataform-core` at `ceb2d56`, workflow run 50351788207. The whole graph built in
2 minutes 20 seconds, and both run checks passed. The comparison reads 7.8 GB.

**No difference found so far comes from the new models.** For every download both sides
hold, all 26 `games` columns match, except 21 publication years that are wrong in `core`.

| Table | Rows in core | Rows in core_dev | Result |
|---|---|---|---|
| Responses translated | 792,408 | 792,408 | Equal |
| `games` | 785,825 | 785,059 | Differences 1 to 5 |
| `rankings` | 204,780 | 204,499 | Differences 1, 3 and 5 |
| 8 link tables | | | Same links; duplicates in two of them (6) |
| `alternate_names` | 71,782 | 71,780 | Same names; 2 duplicates (6) |
| `player_counts`, `language_dependence`, `suggested_ages` | | | Equal |
| 6 name tables | | | Same IDs, plus 3 recovered (2); names differ as designed (7) |
| `games_features` | 143,855 | 143,855 | 497 games: 486 from duplicates (6), 11 out of date (8) |

### Differences

Each is an error in `core` that the new build doesn't repeat, or deliberate.

1. **Rows saved under a different time.** 1,012 rows on 2025-12-05 and 999 on 2026-01-06 have no
   response in `raw` at their time. For all but 2 of them, `raw` has a download of the same
   game with identical contents within a day. Dataform uses the download time.
2. **Responses the processor failed on.** 733 downloads, from 2025-06-25 to 2026-11-23, are
   recorded as `failed` and never reached `core`. Dataform loads them. They bring 2 designer
   IDs and 1 publisher ID that `core` lacks.
3. **Downloads loaded more than once.** 486 extra `games` rows, on 2025-06-25 and 26,
   2026-06-19, 07-01 and 07-10.
4. **21 ancient games with no year.** The processor dropped negative (BC) years until #119.
   These rows are from June 2025, before that fix.
5. **One unexplained row**, on 2026-02-23: no response at that time, and none with the same
   contents within 10 days.
6. **Duplicate links.** 483 games have repeated categories (1,242 extra rows) and 3 have a
   repeated publisher, all loaded on 2026-11-10. `games_features` repeats them.
7. **Newest names, on purpose.** `core` keeps the first name it saw. Families 78, designers
   124, artists 98, publishers 143; mechanics and categories 0.
8. **11 games out of date in production `games_active`.** Their 2026-12-15 download was
   loaded late, and `games_active` only looks past its newest row. They stay out of date
   until their next download. The new filter handles this.

### What it means for the cutover

- Production `core.games` and `core.rankings` keep their rows, including those in 1 and 3.
  Dataform would add the 733 downloads in 2 only if they fall within its 7-day lookback, so
  the older ones need a one-time load.
- A past-date build uses the real download times, not the ones in 1.

## Daily updates

| Run | New responses since the last run | Read | Result |
|---|---|---|---|
| 2026-12-18, first build (50351788207) | all | 19.8 GB | Compared with `core` above |
| 2026-12-18, second run (50353995141) | none | 5.9 GB | No row count, timestamp or fingerprint changed |

### Replaying the last week

Instead of waiting for new mornings, dev was rebuilt from scratch as of 2026-12-11
(run 50355270698), then updated once for each day from 12-12 to 12-18 (last run
50358296907). Dev runs now take an `as_of` date for this.

**The result is identical to the from-scratch build of the same day**, compared by row count
and a fingerprint of every row, in 25 tables: the 20 `core` tables, `responses_json` (without
the JSON itself), `latest_responses`, `link_names`, and `games_active` and `games_features`
(without `last_updated`).

- **Tables the date doesn't limit:** rows from 12-12 on were deleted from `responses_json`
  (40,959) and `link_names` (47,982) before the first update, which put them all back.
- **A batch saved late:** 2026-12-15 was deleted from `responses_json` (5,021), `games`
  (5,021) and `rankings` (325). The next run (50358819808) put it back, and all 25 tables
  matched again. This doesn't cover `latest_responses` and `games_active`, which already held
  that batch's data.

## Past date: 2026-06-30

"Run Dataform (as of)" (run 50376391689) built `feat/dataform-core` into
`staging_asof_20260630`, `core_asof_20260630` and `analytics_asof_20260630`. It took about
2 minutes and billed 12.5 GB.

- The newest download in it is from 2026-06-30 08:23 UTC, so nothing later got in.
- `games_features` has 139,438 rows, one for each game, all from that game's newest download
  up to that date.

Compared with production rows up to the end of that day:

| Table | `core` | As of June 30 |
|---|---|---|
| `games` | 390,019 | 389,129 |
| `rankings` | 97,104 | 96,847 |

Every difference is one already listed above:

| Difference | `games` | `rankings` |
|---|---|---|
| Saved under a different time, only in `core` (1) | 2,011 | 251 |
| The 2026-01-06 rows at their real download time, only in the new build (1) | 999 | 0 |
| Failed in the processor, only in the new build (2) | 409 | 0 |
| Extra copies in `core` from double loading (3) | 286 | 4 |
| BC years, different on both sides (4) | 21 | 0 |
| The unexplained 2026-02-23 download, only in `core` (5) | 1 | 2 |

The history tables are the only ones compared, because production keeps no past version of
the others. Names are the newest known, not the names on that date, by design.

## Still to do

- Decide how to load the older downloads in difference 2 at the cutover.
