# Dataform builds core — design

## Goal

Python downloads from BGG and saves to `raw`. Dataform does every transformation after that.

Two reasons:

1. **Simpler.** SQL models replace a Python processor, its batching, its tracking table
   and its delete-then-insert loading.
2. **Historical datasets.** Rebuild `core` and `games_features` as they stood on a past
   date, to train models on what the data looked like then.

The second follows from the first. A build from a past date is the normal build with later
responses ignored.

## Scope

**In:** every table the Python processor writes, with the same names, columns and contents,
an optional as-of date for the build, name tables that stay current, and a `games_features`
that is rebuilt in full and carries IDs as well as names.

**Out:**

- Change-only history tables. Phil may want them later. Every response is kept, so they can
  be built then, going back to June 2025.
- Any change to the columns of `core`.
- How often games are refreshed (a separate piece of work).
- Training on the historical datasets (bgg-predictive-models).
- Retiring bgg-dash-viewer. Neither piece of work waits for the other.

## Today

- `response_fetcher.py` saves each response to `raw.raw_responses` as the text of a Python
  dict, not JSON. BigQuery can't read it.
- The fetch and refresh jobs then run `ResponseProcessor`, which writes 20 `core` tables
  and records each response in `raw.processed_responses`.
- Terraform defines the `core` tables. Dataform declares them as sources.
- October's proof (branch `feat/sql-response-parsing`) converted all 497,879 responses to
  JSON without loss. Its SQL matched `core` on a 5,000-game sample, except for 15 duplicate
  `language_dependence` rows that were wrong in `core`. The full comparison and the as-of
  test were never run.

## Design

```
BGG API ─> Python ─> raw.game_responses (JSON)
                          │
                staging.responses              as-of filter
                  │                  │
      core.games, core.rankings   staging.latest_responses    one row per game
      (one set per response)         │
                                  12 current core tables
                                     │          the 6 name tables read raw.game_responses
                                     │          directly and join in at games_features
                     games_active ─> games_features ─> everything else, unchanged
```

### Saved responses: `raw.game_responses`

A new table: `record_id`, `game_id`, `fetch_timestamp`, `response` (JSON). Partitioned by
day on `fetch_timestamp`, clustered by `game_id`, defined in Terraform.

- The fetcher writes it alongside `raw.raw_responses`, with the same `record_id`.
- Blank responses are not written. `raw.fetched_responses` already records them.
- A one-time conversion fills in the old responses, reusing October's `convert.py` and its
  checks. It converts only the `record_id`s that are missing, so it can be rerun to fill a
  gap. It runs as a manual GitHub workflow.
- `raw.raw_responses` is not changed or removed.

### Models

| Model | Type | Contents |
|---|---|---|
| `staging.responses` | view | Responses up to the as-of date, or all of them |
| `staging.latest_responses` | incremental, one row per game | The parsed links, names and polls from each game's latest response |
| `core.games`, `core.rankings` | incremental, append only | One set of rows per response, as now |
| the 8 `game_*` link tables, `alternate_names`, `player_counts`, `language_dependence`, `suggested_ages` | table | Rebuilt each run from `latest_responses` |
| `categories`, `mechanics`, `families`, `designers`, `artists`, `publishers` | incremental, one row per ID | Every ID ever seen, with its newest name |
| `analytics.games_features` | table (incremental today) | As now, plus `mechanic_ids`, `category_ids`, `family_ids`, `publisher_ids`, `designer_ids` and `artist_ids` |

Tables with one row or a few rows per game are rebuilt whole. Only tables that grow with
every download, and the step that finds each game's newest one, are updated in pieces.

The link tables are rebuilt whole, so a mechanic BGG removes disappears with no delete step.
Only `latest_responses`, `games`, `rankings` and the six name tables read JSON, and on a
daily run they read only recent days.

**Finding new responses.** Incremental models look back 7 days before their newest row and
skip responses they already have. Comparing only with the newest timestamp would lose a
response saved late by an overlapping job.

**Rules kept from the processor:**

- A blank or failed response changes nothing. The game keeps its last good data.
- `type` is always `boardgame`, and `load_timestamp` is the download time.
- Missing or unreadable numbers become 0, and an unknown year becomes null.
- "Not Ranked" ranks are left out.
- `game_implementations` keeps one direction of each link.

**Deliberate differences:**

- The duplicate `language_dependence` rows are not reproduced.
- **Name tables stay current.** Each ID has one row, overwritten with the newest name from
  BGG. Today the first name saved is kept for good. Since June 2025, BGG has renamed 148
  publishers, 125 designers, 97 artists and 78 families, but no mechanics or categories.
- **`games_features` is rebuilt in full every run.** Today it copies names in only when a
  game is downloaded, so a rename would reach games over months, and a wrong link would
  stay until the next download. It is about 130,000 rows.
- **`games_features` adds ID lists**, so models can use features that survive a rename.
  The existing name lists stay. The ID columns can ship earlier, in a release of their own,
  to be ready for the retraining planned for the Christmas break.
- **Lists in `games_features` are sorted by ID.** Their order is arbitrary today, and the
  fingerprint that triggers rescoring depends on it.

**One full rescore.** Sorting the lists in a full rebuild changes every game's fingerprint
at once, so every game the models score is rescored. Time this with the retraining, which
needs a full rescore anyway. After that, a rename rescores only the games it touches.

### Building from a past date

A manual workflow, **Run Dataform (as of)**, takes a date.

- `as_of` is a Dataform compilation variable, empty by default and validated as
  `YYYY-MM-DD`. The date is included, in UTC.
- The filter is in `staging.responses` only. The name tables skip it on purpose, so an ID
  has the same name in every build. A test fails if any other model reads
  `raw.game_responses`.
- Results go to their own datasets, such as `core_asof_20260630` and
  `analytics_asof_20260630`. As in the dev workflow, the run refuses any target outside them.
- It builds `games_features` and what it depends on, and nothing after it.
- It always builds from scratch, so rerunning a date gives the same result.

Each game appears as of its last download on or before the date.

### Ownership

Dataform takes over the `core` tables it builds. Terraform drops them from its state with
`removed` blocks and `destroy = false`, which leaves the tables and their data in place.
Terraform keeps the `core` dataset. Nothing here touches `core.users`.

Models keep the current partitioning and clustering, because BigQuery won't replace a
table with a different layout. `core.games` and `core.rankings` are marked `protected`, so
a full refresh can't rebuild them in production by accident.

### Downloader

Its retry logic doesn't change. It already treats a successful download with no row in
`raw.processed_responses` as usable, so that table simply stops growing. Once Python stops
processing, failing to save the JSON must fail the job.

## Rollout

Each step is its own PR and can be undone by itself.

1. **Save JSON.** Add `raw.game_responses`, write to it, convert the old responses. This
   does add to production, but nothing reads the new table and `core` is unaffected.
2. **Build in dev.** The models stay on a branch, because anything on `main` ships with the
   next release. Dev runs write `core_dev`, while Python keeps running production.
3. **Switch on.** Merge and release once every check below passes. Python still processes
   too. Dataform skips the responses Python has already loaded, so they can overlap.
4. **Switch Python off.** The jobs stop calling `ResponseProcessor`.
5. **Delete the processor** after 30 clean days.

**To undo:** after step 3, pin `DATAFORM_RELEASE` to the previous release. After step 4,
also turn processing back on. Python would then reload responses Dataform already loaded,
which adds identical rows to `core.games` and `core.rankings`. `games_active` already
handles identical rows; the duplicates would be removed afterwards.

## Checks before the switch

1. **Conversion:** every non-blank response is in `raw.game_responses`, and reads back equal
   to the original.
2. **Full comparison:** `core_dev` against `core`, every table and every game. Each
   difference is explained as a deliberate difference above or a processor bug, or it is
   fixed.
3. **Daily updates:** after at least 5 daily runs, the incremental tables equal a build from
   scratch.
4. **Downstream:** `games_features` in dev matches production, apart from list order, the
   new ID columns and renamed entries.
5. **Past date:** every row in an as-of `core.games` is dated on or before the date, and the
   rows equal production `core.games` up to that date. That table only ever gains rows, so
   it is an independent record of the past.
6. **Cost:** bytes read by a daily run and by a full build are measured with dry runs, and
   Phil sees the numbers before the first full build.

## Risks

- **Dataform becomes a single point of failure for `core`.** If it fails, `core` stays at
  its last good state, the responses are safe in `raw`, and the next good run catches up.
- **A response BigQuery can't parse** must not stop every other game. Values are read with
  safe conversions, and a check fails the run if a response produces no game row.
- **Both writing at once (step 3):** if Python fails on a response that Dataform loads,
  Python's retry adds a duplicate row. Keep this step to a few days.
