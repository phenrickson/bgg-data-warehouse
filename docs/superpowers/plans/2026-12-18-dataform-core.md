# Dataform builds core — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Dataform builds every `core` table from `raw.raw_responses` in `_dev` datasets, proven equal to production `core`, and can build the same tables as of a past date.

**Architecture:** One incremental model translates each saved response from Python text to JSON. A view over it holds the as-of filter. Incremental models hold what grows (`games`, `rankings`, newest response per game, newest name per ID); everything else in `core` is a plain table rebuilt from them. Production is not touched: the cutover is a separate plan.

**Tech Stack:** Dataform core 3.0.0, BigQuery SQL with one JavaScript UDF, GitHub Actions, pytest.

**Spec:** `docs/superpowers/specs/2026-12-17-dataform-core-design.md`

## Pick up here

**Status on 2026-12-18: built and tested in dev, not merged.** Production still builds `core`
with the Python processor.

**Why it waits:** it changes some publisher, designer, artist and family names, which the
current models use as features. Switch when models trained on the new data are ready. Build
their features from the ID columns, not the names.

**Coming back to it:**

1. Merge `origin/main` into this branch and run the tests. If the Python processor
   (`src/data_processor/`) has changed since, make the same change here.
2. Run "Run Dataform (dev)" with `ref=feat/dataform-core`, then `python scripts/core_checks/run.py`.
   Compare the result with the [findings](../specs/2026-12-18-dataform-core-findings.md). Dev only
   updates when someone runs it; the next run loads everything downloaded in between.
3. Write the cutover plan. The findings list what it has to cover.

**Usable before then:** "Run Dataform (as of)" with `ref=feat/dataform-core` builds the data as it
stood on a past date, for training snapshots. `*_asof_20260630` is one such build.

## Global Constraints

- Work on `feat/dataform-core`. **It is not merged by this plan**: anything in `definitions/` on `main` ships with the next release. Task 1 is the only PR to `main`. Phil merges it.
- No change to `raw`, the downloader, Terraform, `core.users`, or the columns of any `core` table. (Later exception: `game_publishers.position`.)
- Workflow runs and BigQuery reads or writes need Phil's OK. Ask once per task, naming the runs. Use the `bq` CLI (`PYTHONUTF8=1`), not Python's default login, which cannot read `raw`.
- Every model carries `tags: ["core"]`. Config and `ref()` style follow the existing `.sqlx` files.
- `core` layouts: `games` and `rankings` partition by `DATE(load_timestamp)` and cluster by `game_id`; `game_*`, `alternate_names`, `player_counts`, `language_dependence` and `suggested_ages` cluster by `game_id`; name tables have neither.
- Partition filters use a `DECLARE`d variable. BigQuery does not prune partitions on a subquery.
- Commits: `type(scope): subject`, trailer `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Commit and push after each task.
- Tests: `uv run --extra test python -m pytest -m "not integration" -q`.

## Review Focus

- **A response saved late** (older timestamp than the newest row): it must reach `games`, and must not replace newer links. Task 4 and Task 7.
- **A game BGG stops returning** (blank or itemless latest response): it keeps its last good data. Task 4.
- **A game that loses all its mechanics:** no `game_mechanics` rows remain, and `games_features.mechanics` is `[]`, not null. Task 5 and Task 6.
- **Dev builds run after more than 7 idle days:** nothing downloaded in between is missed, because lookbacks start from each table's own newest row. Task 4.
- **A typo in the as-of date** (`2026-02-31`, `06/30/2026`): the build stops; it never falls back to "all data". Task 3.

## Files

| File | Responsibility |
|---|---|
| `.github/workflows/dataform-asof.yml`, `dataform-dev.yml` | Build as of a date; add a full-refresh option to dev |
| `includes/repr_json.js` | Python text to JSON, as a function and as the UDF's SQL |
| `includes/as_of.js` | Validate the date, give the filter |
| `includes/bgg.js` | Shared SQL: helper functions, the item lookup, the link tables |
| `definitions/staging/*.sqlx` | `responses_json`, `responses`, `latest_responses`, `link_names` |
| `definitions/core/*.sqlx` | The 20 `core` tables |
| `definitions/assertions/*.sqlx` | Two checks that fail a run |
| `tests/dataform_project.py` | Compile the project for tests |
| `scripts/core_checks/` | Comparison queries, removed at the cutover |

---

### Task 1: Workflows on `main`

GitHub only starts a manual workflow that exists on `main`, so this is its own small PR. It adds no model.

**Files:**
- Create: `.github/workflows/dataform-asof.yml`, `tests/test_dataform_asof_workflow.py`
- Modify: `.github/workflows/dataform-dev.yml`, `tests/test_dataform_dev_workflow.py`

**Interfaces:**
- Produces: workflow "Run Dataform (as of)" with inputs `as_of` (required) and `ref` (default `main`); `full_refresh` boolean input (default `false`) on "Run Dataform (dev)". Suffix is `asof_YYYYMMDD`. The date is passed as the compilation variable `as_of`.

- [ ] **Step 1:** Branch `ci/dataform-asof` from `origin/main`.
- [ ] **Step 2: Write the failing tests.** Load each workflow with `yaml.safe_load` and check:
  - `test_asof_refuses_other_datasets`: the script contains `endswith($suffix) | not`, with `suffix` set to `_asof_` plus the date without dashes, and exits 1 on a match.
  - `test_asof_date_is_validated_before_use`: the first `run` step matches `^[0-9]{4}-[0-9]{2}-[0-9]{2}$`, round-trips the value through `date -u -d`, and rejects a date after today.
  - `test_asof_always_builds_from_scratch`: the invocation body has `fullyRefreshIncrementalTablesEnabled: true`.
  - `test_asof_builds_core_and_games_features_only`: targets are selected with `startswith("core_asof_")` or name `games_features`, with `transitiveDependenciesIncluded: true` and `transitiveDependentsIncluded: false`.
  - `test_inputs_are_not_interpolated_into_scripts` (both workflows): no `run` contains `github.event.inputs`; they arrive through `env`.
  - `test_dev_full_refresh_is_off_by_default`.
- [ ] **Step 3:** Run them. Expected: FAIL (file missing, input missing).
- [ ] **Step 4:** Write `dataform-asof.yml` from `dataform-dev.yml`: same auth, compile, guard and poll steps; concurrency group `dataform-asof-<date>`; compile body `{gitCommitish, codeCompilationConfig: {schemaSuffix, vars: {as_of}}}`; invocation config with the selected `includedTargets`. Write the date, ref and resolved commit (`resolvedGitCommitSha`) to the run summary. Add `full_refresh` to the dev workflow's invocation config.
- [ ] **Step 5:** Run the tests, then the full suite. Expected: PASS.
- [ ] **Step 6:** Commit `ci(dataform): build as of a past date, and full refreshes in dev`, push, open the PR. Phil merges. Then merge `origin/main` into `feat/dataform-core`.

### Task 2: Translate the responses

**Files:**
- Create: `includes/repr_json.js`, `definitions/staging/responses_json.sqlx`, `tests/dataform_project.py`, `tests/test_repr_json.py`
- Modify: `definitions/sources.js` (declare `raw.raw_responses`), `tests/test_dataform_tags.py` and `tests/test_dataform_first_build.py` (`glob` becomes `rglob`; add new names to `CORE` as each task adds them)

**Interfaces:**
- Produces: `repr_json.createFunction` (SQL text that creates `repr_to_json(s STRING) RETURNS STRING`); `staging.responses_json(record_id STRING, game_id INT64, fetch_timestamp TIMESTAMP, response JSON)`.
- Produces for tests: `compile_project(suffix: str | None = None, as_of: str | None = None) -> dict`, cached, running `npx -y @dataform/cli@3.0.0 compile . --json` with `--schema-suffix` and `--vars=as_of=…`, raising `DataformCompileError` with the messages when the graph has errors; and `models(graph) -> dict[str, dict]`, keyed `schema.name`, covering tables, operations and assertions.

- [ ] **Step 1: Write the failing tests** in `tests/test_repr_json.py`. Run the function in Node through `require('./includes/repr_json.js').reprToJson`, sending cases in one batch as JSON.
  - `test_matches_python_on_generated_responses`: 5,000 seeded nested dicts whose strings draw from quotes, backslashes, newlines, control characters, accents, Japanese, emoji, zero-width characters and the literal texts `None` and `\x41`. Each result equals `json.dumps(case, ensure_ascii=False, separators=(",", ":"))`.
  - `test_unrecognised_input_gives_null`: `""`, `"  "`, `"{'a': foo}"`, `"{'a': 'b"`, `"{'a': (1,)}"` and `r"{'a': '\q'}"` all give `None`.
  - `test_function_is_shipped_in_the_model`: the compiled `staging.responses_json` has `CREATE TEMP FUNCTION repr_to_json` in `preOps` and `incrementalPreOps`, and the first statement is the `DECLARE`.
- [ ] **Step 2:** Run them. Expected: FAIL, module not found.
- [ ] **Step 3:** Create `includes/repr_json.js`. This exact code matched Python on all 792,408 responses:

```js
function reprToJson(s) {
// Python repr of a dict -> compact JSON text. Returns null for anything it doesn't recognise.
if (s === null || s.trim() === "") return null;
const token = /\s+|[{}\[\],:]|'(?:[^'\\]|\\[^])*'|"(?:[^"\\]|\\[^])*"|None|True|False|-?\d+(?:\.\d+)?(?:e[+-]?\d+)?/y;
const words = {None: "null", True: "true", False: "false"};
const simple = {n: "\n", r: "\r", t: "\t", "\\": "\\", "'": "'", '"': '"'};
const out = [];
let pos = 0;
while (pos < s.length) {
  token.lastIndex = pos;
  const m = token.exec(s);
  if (m === null) return null;
  const t = m[0];
  pos = token.lastIndex;
  const c = t[0];
  if (c === "'" || c === '"') {
    let text = t.slice(1, -1);
    if (text.includes("\\")) {
      let bad = false;
      text = text.replace(/\\(?:x([0-9a-f]{2})|u([0-9a-f]{4})|U([0-9a-f]{8})|([^]))/g, (_, x, u, U, e) => {
        const hex = x || u || U;
        if (hex) return String.fromCodePoint(parseInt(hex, 16));
        if (e in simple) return simple[e];
        bad = true;
        return "";
      });
      if (bad) return null;
    }
    out.push(JSON.stringify(text));
  } else if (t in words) out.push(words[t]);
  else if (t.trim() !== "") out.push(t);
}
return out.join("");
}

const createFunction = `CREATE TEMP FUNCTION repr_to_json(s STRING) RETURNS STRING DETERMINISTIC LANGUAGE js AS r"""
${reprToJson.toString()}
return reprToJson(s);
""";`;

module.exports = { reprToJson, createFunction };
```

- [ ] **Step 4:** Create `responses_json.sqlx`: incremental, schema `staging`, partitioned by `DATE(fetch_timestamp)`, clustered by `game_id`, no `uniqueKey`.
  - `pre_operations`: `DECLARE since TIMESTAMP DEFAULT (…)`, 7 days before this table's newest `fetch_timestamp`, or `TIMESTAMP "2000-01-01"` on a first build; then `${repr_json.createFunction}`. `DECLARE` must come first.
  - Query: rows with `fetch_timestamp > since`, skipping `record_id`s already in `${self()}` when incremental; `response` is `SAFE.PARSE_JSON(repr_to_json(response_data))`; rows where that is null are left out.
- [ ] **Step 5:** Run the tests and the full suite. Expected: PASS.
- [ ] **Step 6:** Commit `feat(dataform): translate saved responses to JSON`.

### Task 3: The as-of filter

**Files:**
- Create: `includes/as_of.js`, `definitions/staging/responses.sqlx`, `tests/test_dataform_as_of.py`
- Modify: `workflow_settings.yaml` (add `vars:` with `as_of: ""`)

**Interfaces:**
- Produces: `as_of.filter` (a `WHERE` clause, or `""`); view `staging.responses`, same columns as `responses_json`.

- [ ] **Step 1: Write the failing tests.**
  - `test_no_date_means_no_filter`: compiled `staging.responses` has no `WHERE`.
  - `test_date_is_included`: with `2026-06-30`, it contains `fetch_timestamp < TIMESTAMP_ADD(TIMESTAMP("2026-06-30"), INTERVAL 1 DAY)`.
  - `test_bad_dates_stop_the_build`: `junk`, `06/30/2026`, `2026-6-30` and `2026-02-31` each raise `DataformCompileError`.
  - `test_suffix_moves_every_target`: with suffix `asof_20260630`, every table, operation and assertion target's schema ends with `_asof_20260630`.
  - `test_only_known_models_bypass_the_filter`: models depending on `raw.raw_responses` are within `{responses_json, responses_untranslated}`; models depending on `staging.responses_json` are within `{responses, link_names, responses_untranslated, responses_without_a_game}`.
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Write `as_of.js`. Read `dataform.projectConfig.vars.as_of`; check the pattern `^\d{4}-\d{2}-\d{2}$`, and that the parsed UTC date prints back as the same text (which rejects February 31). Throw otherwise. Write the view.
- [ ] **Step 4:** Run the tests and the full suite. Expected: PASS.
- [ ] **Step 5:** Commit `feat(dataform): limit a build to responses up to a date`.

### Task 4: The four models that parse JSON

**Files:**
- Create: `includes/bgg.js`, `definitions/core/games.sqlx`, `definitions/core/rankings.sqlx`, `definitions/staging/latest_responses.sqlx`, `definitions/staging/link_names.sqlx`, `tests/test_dataform_core_models.py`
- Modify: `definitions/sources.js` (remove `games`)

**Interfaces:**
- Produces: `bgg.functions` (SQL creating temp functions `as_array(JSON)`, `safe_int(STRING)`, `safe_float(STRING)`); `bgg.items(source, since)` (a `SELECT` giving `record_id, game_id, fetch_timestamp, item`).
- Produces: `staging.latest_responses(game_id, record_id, fetch_timestamp, links ARRAY<STRUCT<type, id, inbound>>, alternate_names ARRAY<STRUCT<name, sort_index>>, player_counts ARRAY<STRUCT<player_count, best_votes, recommended_votes, not_recommended_votes>>, language_dependence ARRAY<STRUCT<level, description, votes>>, suggested_ages ARRAY<STRUCT<age, votes>>)`; `staging.link_names(link_type, id, name, fetch_timestamp)`.

The parsing is October's, already matched to `core` on 5,000 games. Take it from `git show feat/sql-response-parsing:analysis/sql-response-parsing/sql/<file>`: `udf_*.sql`, `parse_items.sql`, `parse_games.sql`, `parse_rankings.sql`, `parse_links.sql`, `parse_names.sql`, `parse_player_counts.sql`, `parse_language_dependence.sql`, `parse_suggested_ages.sql`. Drop the `*_raw` and `item_type` diagnostic columns.

- [ ] **Step 1: Write the failing tests** against the compiled graph.
  - `test_core_columns_match_terraform`: the final `SELECT` aliases of `games` and `rankings` equal the column names in `terraform/schemas/<table>.json`, in order. Task 5 extends this to all 20.
  - `test_core_layout_matches_terraform`: partitioning and clustering equal the Global Constraints.
  - `test_history_is_protected_in_production_only`: `games` and `rankings` have `protected: true` with no suffix, and not with `dev` or an as-of suffix.
  - `test_incremental_models_declare_a_lookback`: the first incremental pre-operation in each of the four models is a `DECLARE since` with `INTERVAL 7 DAY`.
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Write the models. Every `since` is 7 days before that table's own newest timestamp.

| Model | Key | Which rows load |
|---|---|---|
| `core.games` | none (append) | One per `(game_id, fetch_timestamp)`, not already in `${self()}`. `protected: !dataform.projectConfig.schemaSuffix` |
| `core.rankings` | none (append) | As `games`; `Not Ranked` left out |
| `staging.latest_responses` | `game_id` | Newest response per game that contains the game's item, ordered by `fetch_timestamp DESC, record_id DESC`; when incremental, only if the stored row isn't as new |
| `staging.link_names` | `link_type, id` | Newest name per ID for the six named types, read from `responses_json`; same rule |

- [ ] **Step 4:** Run the tests and the full suite. Expected: PASS.
- [ ] **Step 5:** Commit `feat(dataform): parse games, rankings, links and names from responses`.

### Task 5: The other 18 `core` tables

**Files:**
- Create: `definitions/core/` × 18: `game_categories`, `game_mechanics`, `game_families`, `game_expansions`, `game_implementations`, `game_designers`, `game_artists`, `game_publishers`, `alternate_names`, `player_counts`, `language_dependence`, `suggested_ages`, `categories`, `mechanics`, `families`, `designers`, `artists`, `publishers`
- Modify: `definitions/sources.js` (remove the rest of `coreTables`), `includes/bgg.js`, `tests/test_dataform_core_models.py`

**Interfaces:**
- Consumes: `staging.latest_responses`, `staging.link_names`.
- Produces: `bgg.linkTable(source, linkType, idColumn)` and `bgg.nameTable(source, linkType, idColumn)`, each returning a full `SELECT`; each link and name table is a config block and one call.

- [ ] **Step 1: Extend the tests.**
  - Columns and layout now cover all 20 tables.
  - `test_dataform_builds_exactly_the_terraform_core_tables`: built `core` tables equal the tables defined on the `core` dataset in `terraform/bigquery.tf`, and none is still declared in `sources.js`.
  - `test_implementations_keep_one_direction`: the compiled `game_implementations` query excludes inbound links, and no other link table does.
  - `test_links_are_distinct`: every link table selects `DISTINCT`.
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Write the tables, all `type: "table"`, schema `core`. ID columns follow Terraform (`category_id`, `implementation_id`, …); link types are `boardgamecategory`, `boardgamemechanic`, `boardgamefamily`, `boardgameexpansion`, `boardgameimplementation`, `boardgamedesigner`, `boardgameartist`, `boardgamepublisher`.
- [ ] **Step 4:** Run the tests and the full suite. Expected: PASS.
- [ ] **Step 5:** Commit `feat(dataform): build the remaining core tables`.

### Task 6: Downstream models and run checks

**Files:**
- Modify: `definitions/games_active.sqlx`, `definitions/games_features.sqlx`
- Create: `definitions/assertions/responses_untranslated.sqlx`, `definitions/assertions/responses_without_a_game.sqlx`, `tests/test_dataform_games_features.py`

**Interfaces:**
- Produces: `games_features` as now, plus `category_ids`, `mechanic_ids`, `publisher_ids`, `designer_ids`, `artist_ids`, `family_ids` (`ARRAY<INT64>`), appended after `last_updated` so existing column order holds.

- [ ] **Step 1: Write the failing tests.**
  - `test_games_features_is_a_full_table`: type is `table`, with no reference to itself.
  - `test_lists_are_ordered_by_id`: each of the 12 `ARRAY_AGG` calls has an `ORDER BY` on the ID column.
  - `test_empty_lists_are_not_null`: all 12 are wrapped in `IFNULL(…, [])`.
  - `test_last_updated_comes_from_games_active`: the query selects `g.last_updated` and has no `CURRENT_TIMESTAMP()`.
  - `test_games_active_does_not_compare_with_the_overall_maximum`: the incremental query has no `MAX(load_timestamp) FROM` its own table.
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Change `games_active`'s incremental filter to skip a game only when its stored row has a `load_timestamp` at least as new. Make `games_features` a table, dropping `games_to_process`.
- [ ] **Step 4:** Write the assertions (`type: "assertion"`). Both look at the 8 days before the newest `fetch_timestamp` in `responses_json`, using a subquery bound plus a constant `fetch_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 8 DAY)` so `raw` is pruned.
  - `responses_untranslated`: rows of `raw.raw_responses` with non-blank `response_data`, no newer than the newest translated row, whose `record_id` isn't in `responses_json`.
  - `responses_without_a_game`: rows of `staging.responses` with no `core.games` row for the same `game_id` and timestamp.
- [ ] **Step 5:** Run the tests and the full suite. Expected: PASS.
- [ ] **Step 6:** Commit `feat(dataform): rebuild games_features in full, with IDs`.

### Task 7: Build in dev and compare

**Files:**
- Create: `scripts/core_checks/*.sql`, `scripts/core_checks/run.py`, `docs/superpowers/specs/2026-12-18-dataform-core-findings.md`

**Interfaces:**
- Produces: `python scripts/core_checks/run.py [--as-of YYYY-MM-DD] [--dry-run]`. Runs each query with `bq`, prints bytes, table, rows only in production, rows only in dev and up to 20 examples, and exits 1 if any row differs. Read-only: it refuses SQL that isn't a single `SELECT` or `WITH`.

- [ ] **Step 1: Cost first.** Compile locally with suffix `dev` and dry-run the four parsing models' queries. `responses_json` should read about 4.3 GB; the others can't be dry-run before their source exists, so estimate them from that size. Show Phil, and get an OK for the first build.
- [ ] **Step 2: First dev build.** Run "Run Dataform (dev)" with `ref=feat/dataform-core`. Expected: success, with `core_dev` holding 20 tables. This is also the first proof that BigQuery accepts the `DECLARE` and the function together.
- [ ] **Step 3: Write and run the comparison.** For each table, rows in `core` `EXCEPT DISTINCT` `core_dev`, and the reverse.
  - `games`, `rankings`: every row ever, up to the older of the two newest `load_timestamp`s.
  - Link and poll tables: games whose newest `load_timestamp` is the same on both sides. Also compare row counts, which shows duplicates.
  - Name tables: compare IDs. List name differences beside the spec's rename counts (148 publishers, 125 designers, 97 artists, 78 families, 0 mechanics, 0 categories).
  - `games_features`: same games as above; name lists compared as sorted sets, excluding renamed entries; every column but `last_updated`.
  - Translation: every non-blank `raw` response up to the newest translated row is in `responses_json`.
- [ ] **Step 4: Explain every difference** in the findings file: a deliberate difference from the spec, a processor bug, or ours. Fix ours with a failing test first, rebuild, and rerun. Expected ahead of time: duplicate `language_dependence` rows, and the 3 games built from a response recorded as failed.
- [ ] **Step 5:** Commit `feat(dataform): compare core_dev with core`. Report the table of results to Phil.

### Task 8: Prove daily updates and past dates

- [x] **Step 1: Past date.** Run "Run Dataform (as of)" for 2026-06-30 with `ref=feat/dataform-core`. With `run.py --as-of 2026-06-30`, check that no `core_asof_20260630.games` row is dated after June 30, and that its rows equal production `core.games` up to the end of that day.
- [x] **Step 2: Daily updates.** Rebuild dev from scratch as of a week ago, then run one update per day through today, using the dev workflow's `as_of` option.
- [x] **Step 3: Incremental equals from scratch.** Compare every table with a from-scratch build of the same day, by row count and fingerprint. Expected: identical. Then delete one mid-week batch, run again, and expect it back.
- [x] **Step 4: Second run changes nothing.** Start the dev workflow twice with no download in between. Expected: equal row counts, and `staging_dev.game_features_hash.last_updated` unchanged.
- [x] **Step 5:** Merge `origin/main` into the branch, run the full suite, and record all results and costs in the findings file. Commit `docs(spec): record the core comparison results`.
- [x] **Step 6:** Report to Phil. The branch stays open. Next are the cutover plan, and exporting past-date builds as files for the model retraining.
