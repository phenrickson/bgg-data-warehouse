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
- Any change to `raw` or to the downloader.
- When and how production switches over. See [Cutover](#cutover-later).
- How often games are refreshed (a separate piece of work).
- Training on the historical datasets (bgg-predictive-models).
- Retiring bgg-dash-viewer. Neither piece of work waits for the other.

## Today

- `response_fetcher.py` saves each response to `raw.raw_responses` as the text of a Python
  dict, not JSON. BigQuery's JSON functions can't read it.
- The fetch and refresh jobs then run `ResponseProcessor`, which writes 20 `core` tables
  and records each response in `raw.processed_responses`.
- Terraform defines the `core` tables. Dataform declares them as sources.
- October's proof (branch `feat/sql-response-parsing`) parsed the responses with SQL, after
  converting them to JSON in Python. Its SQL matched `core` on a 5,000-game sample, except
  for 15 duplicate `language_dependence` rows that were wrong in `core`. The full comparison
  and the as-of test were never run.

## Design

```
BGG API ─> Python ─> raw.raw_responses (unchanged)
                          │
                staging.responses_json         Python text translated to JSON
                          │
                staging.responses              as-of filter
                  │                  │
      core.games, core.rankings   staging.latest_responses    one row per game
      (one set per response)         │
                                  12 current core tables
                                     │          staging.link_names reads responses_json
                                     │          directly; the 6 name tables come from it
                     games_active ─> games_features ─> everything else, unchanged
```

### Translating responses: `staging.responses_json`

An incremental table: `record_id`, `game_id`, `fetch_timestamp`, `response` (JSON).
Partitioned by day on `fetch_timestamp`, clustered by `game_id`. Each response is translated
once, and everything else reads the JSON.

- A JavaScript function inside BigQuery turns the Python text into JSON. It lives in
  `includes/`, so it can be unit tested outside BigQuery.
- It returns null for anything it doesn't recognise, never a guess.
- Blank responses are left out. One it can't translate is kept with no JSON, so a check can
  report it, and each run tries it again for 7 days. After that, a run with `reload_from`
  picks it up.
- The table holds nothing that isn't in `raw`, so it can be rebuilt at any time.

**Tested on 2026-12-18** against every saved response. All 792,408 responses with content
came out identical to Python's own parse (`ast.literal_eval`, compared by hash), and the
other 5,461 were blank. Translating all of them took 24 seconds and read 4.3 GB. It also
matched on 50,000 generated cases full of quotes, escapes and unusual characters.

**Considered instead:** saving JSON from Python. That needs a new `raw` table, a downloader
change and a one-time conversion of the old responses, and gains nothing now that the
translation is proven.

### Models

| Model | Type | Contents |
|---|---|---|
| `staging.responses_json` | incremental, one row per response | Every response with content, as JSON |
| `staging.responses` | view | Responses up to the as-of date, or all of them |
| `staging.latest_responses` | incremental, one row per game | The parsed links, names and polls from each game's latest response |
| `core.games`, `core.rankings` | incremental, append only | One set of rows per response, as now |
| the 8 `game_*` link tables, `alternate_names`, `player_counts`, `language_dependence`, `suggested_ages` | table | Rebuilt each run from `latest_responses` |
| `staging.link_names` | incremental, one row per link type and ID | Every ID ever seen, with its newest name and when it was seen |
| `categories`, `mechanics`, `families`, `designers`, `artists`, `publishers` | table | The ID and name columns of `link_names`, one type each |
| `analytics.games_active` | incremental, as now | As now, but a response saved late is no longer skipped |
| `analytics.games_features` | table (incremental today) | As now, plus `mechanic_ids`, `category_ids`, `family_ids`, `publisher_ids`, `designer_ids` and `artist_ids` |

Tables with one row or a few rows per game are rebuilt whole. Only tables that grow with
every download, and the step that finds each game's newest one, are updated in pieces.

The link tables are rebuilt whole, so a mechanic BGG removes disappears with no delete step.
Only `latest_responses`, `games`, `rankings` and `link_names` parse JSON, and on a daily run
they read only recent days.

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
  stay until the next download. It is about 130,000 rows. `last_updated` is carried from
  `games_active`, so the viewer still shows when each game last changed.
- **`games_features` adds ID lists**, so models can use features that survive a rename.
  The existing name lists stay.
- **Lists in `games_features` are sorted by ID.** Their order is arbitrary today, and the
  fingerprint that triggers rescoring depends on it.
- **Publishers are in BGG's order instead.** BGG usually lists a game's original publisher
  first, then the rest alphabetically. `core.game_publishers` has a new `position` column, and
  `publishers` and `publisher_ids` in `games_features` are sorted by it. If BGG only reorders a
  game's publishers, that game is rescored.

**One full rescore.** Sorting the lists in a full rebuild changes every game's fingerprint
at once, so every game the models score is rescored. This happens once, when the new
`games_features` goes live. After that, a rename rescores only the games it touches.

### Building from a past date

A manual workflow, **Run Dataform (as of)**, takes a date.

- `as_of` is a Dataform compilation variable, empty by default and validated as
  `YYYY-MM-DD`. The date is included, in UTC.
- The filter is in `staging.responses` only. `staging.link_names` skips it on purpose, so an
  ID has the same name in every build. A test fails if any other model reads
  `staging.responses_json`, or if anything but `responses_json` reads `raw.raw_responses`.
- Results go to their own datasets, such as `core_asof_20260630` and
  `analytics_asof_20260630`. As in the dev workflow, the run refuses any target outside them.
- It builds every `core` table and `games_features`, and nothing after them.
- It always builds from scratch, so rerunning a date gives the same result.

Each game appears as of its last download on or before the date.

### Table layout

Models keep the current partitioning and clustering, because BigQuery won't replace a
table with a different layout. `core.games` and `core.rankings` are marked `protected`, so
a full refresh can't rebuild them in production by accident.

## Building it in dev

All the work stays on a branch, because anything on `main` ships with the next release. Dev
runs read production `raw` and write only `_dev` datasets, such as `core_dev`. Python keeps
running production, and nothing in production changes.

As-of builds also write only to their own datasets, so they can be used as soon as the
models pass the comparison below, without waiting for the cutover.

## Cutover, later

Not decided here. It gets its own plan once the checks below pass. What it has to cover:

- **Table ownership.** Terraform defines the `core` tables today. It would drop them from
  its state with `removed` blocks and `destroy = false`, which leaves the tables and their
  data in place, and keep the `core` dataset. `core.users` is not touched.
- **Turning Python processing off.** The downloader itself doesn't change: it already treats
  a successful download with no row in `raw.processed_responses` as usable.
- **Going back.** Pin `DATAFORM_RELEASE` to the previous release, and turn Python processing
  back on if it was off.
- **The one full rescore** described above.

## Checks before the cutover

1. **Translation:** every response with content is in `staging.responses_json`. (Done once
   for the whole history; the check then runs on every build.)
2. **Full comparison:** `core_dev` against `core`, every table and every game. Each
   difference is explained as a deliberate difference above or a processor bug, or it is
   fixed.
3. **Daily updates:** after at least 5 dev runs on different days, the incremental tables equal a
   build from scratch.
4. **Downstream:** `games_features` in dev matches production, apart from list order, the
   new ID columns and renamed entries.
5. **Past date:** every row in an as-of `core.games` is dated on or before the date, and the
   rows equal production `core.games` up to that date. That table only ever gains rows, so
   it is an independent record of the past.
6. **Cost:** bytes read by a daily run and by a full build are measured with dry runs, and
   Phil sees the numbers before the first full build.

## Risks

- **After the cutover, Dataform is a single point of failure for `core`.** If it
  fails, `core` stays at its last good state, the responses are safe in `raw`, and the next
  good run catches up.
- **A response BigQuery can't translate or parse** must not stop every other game. Values are
  read with safe conversions. Two checks report any response that gives no game row. They run
  at the end of the daily run, after scoring has been told to start, and turn it red. A third
  check stops the run before scoring when more than 10% of the newest day's downloads, and at
  least 10, give no game row.
- **A download that stays broken for more than 7 days** would never reach `games` and
  `rankings`, which production doesn't rebuild. Starting the run with `reload_from` set to a
  date goes back over everything since then and adds only what's missing.
