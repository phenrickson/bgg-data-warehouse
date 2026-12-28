# Game data serving (warehouse) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `GET /games/{id}` answers from one Firestore read instead of BigQuery, at no monthly cost at today's size.

**Architecture:** After Dataform's `publish` piece, a Python job syncs to Firestore each game whose contents changed in `analytics.game_profile` or `analytics.game_neighbors`. The API reads that record when a setting says so, and asks BigQuery when there is no record or Firestore fails. `game_neighbors` is partitioned first, so that fallback is cheap.

**Tech Stack:** Dataform, Terraform (google provider 5.x), Python 3.12, `google-cloud-firestore`, FastAPI, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-18-game-data-serving-design.md` in **bgg-viewer** (on `main`). This plan covers steps 2 to 5. Step 1 shipped in bgg-viewer #118.

**Status:** for Phil's review. Nothing is built.

## What it costs

Firestore Standard edition, `us-central1` (Iowa), the API's region. Read on 2026-12-21 from the Iowa table on [Google's pricing page](https://cloud.google.com/firestore/pricing). They match the spec's figures.

| | Free | After that |
|---|---|---|
| Reads | 50,000 a day | $0.03 per 100,000 |
| Writes | 20,000 a day | $0.09 per 100,000 |
| Deletes | 20,000 a day | $0.01 per 100,000 |
| Storage | 1 GiB | $0.15 per GiB a month |

| Expected cost | |
|---|---|
| First sync, about 144,000 records | $0.11, once |
| Daily sync, under 10,000 writes | $0 |
| Game pages, up to 50,000 a day | $0 |
| 200,000 game pages a day | $1.35 a month |
| Storage | $0 under 1 GiB; $0.15 a month at 2 GiB. Measured after the first sync |
| BigQuery read by the sync, about 15 GB a month | $0 within the free 1 TiB, otherwise about $0.09 |
| A retrain or the core rebuild, rewriting everything | $0.11 each time |
| **Worst case:** a fault rewrites every record every day | $3.35 a month |

For comparison, at 20,000 game pages a day with today's 45% cache hits, BigQuery alone would cost about $330 a month as it is now, and about $33 with only Task 1 done (at $6.25 per TiB; the partitioned figure is an estimate until Task 1 measures it).

Firestore has no spending cap. The budget alert in the sign-up work should be in place before sign-up opens.

## `feat/dataform-core` (PR #194)

Nothing here waits for it, and it doesn't need to wait for this.

- **Models:** it doesn't touch `game_neighbors` or `game_profile`. It adds ID columns to `games_features`, but `game_profile` lists its columns, so they don't reach the records.
- **Daily writes:** it rebuilds `games_features` whole every day. That doesn't cause daily rewrites, because its lists are in a fixed order (by ID, except publishers, which follow BGG since #197) and `last_updated` still changes only when a game is downloaded.
- **Its cutover** reorders lists and renames people and publishers, so expect one near-full sync: $0.11.
- **One merge conflict, in `dataform.yml`.** #194 adds "Run the checks" straight after "Notify viewer", which Task 4 moves to its own job. Whoever merges second keeps the checks as the last step of the `dataform` job, and drops "Notify viewer (catalog artifact)" from the step names in #194's `test_the_checks_run_after_the_rest_of_the_pipeline_has_started`.

## Delivery

| PR | Branch | Contents | Goes live |
|---|---|---|---|
| Plan | `docs/game-data-serving-plan` | This plan | Nothing to deploy |
| 1 | `feat/game-data-serving` | Task 1 | With the next release |
| 2 | `feat/firestore-sync` | Tasks 2 to 4 | Terraform on merge; the job with the next release |
| 3 | `feat/firestore-read` | Tasks 5 and 6 | API on merge, still reading BigQuery |
| none | | Task 7: compare, then switch on | One repository variable |

PRs 1 and 2 can share a release, which saves one full Dataform and ML run.

**The release gate:** the sync job runs from the latest release tag, like the hot-games job, so it adds nothing outside the gate. Terraform, workflow files and the API keep their existing triggers.

## Global Constraints

- Every change is a branch from an up-to-date `main` plus a PR. Phil merges, including release PRs. Never develop on `main`.
- Conventional, scoped commits: `type(scope): subject`. Push after each commit.
- Deploys and infrastructure only through GitHub Actions. No local `terraform apply` or `gcloud` deploys.
- **Ask Phil before each step marked "Ask first"**: `bq`, `gcloud`, `curl` or a script against live resources, or starting a workflow.
- Firestore: the `(default)` database, `us-central1`, Native mode, automatic indexing off for every field we write.
- One record per game, collection `games`, document ID the game ID as text. A game page is **one** read.
- The response keeps its shape. From Firestore, similar games carry only `game_id` and `distance`.
- The setting starts on `bigquery`.
- Unit tests mock BigQuery and Firestore: `uv run --extra test --extra api python -m pytest -m "not integration" -q`.

## Review Focus

1. **A game added since the last sync** has no record: the page still works, from BigQuery (Task 5).
2. **A record that can't be read** (broken JSON, missing field): the same fallback, not a 500 (Task 5).
3. **One game with a NaN prediction** must not stop the sync for every other game (Task 2).
4. **The sync runs while `game_neighbors` is half built**: it stops before writing anything (Task 3).
5. **A game that exists nowhere** is still a 404 with Firestore on (Task 5).

## Files

| File | Responsibility |
|---|---|
| `definitions/game_neighbors.sqlx` | Adds the partitions |
| `terraform/firestore.tf` | API, database, index settings, permission |
| `terraform/bigquery.tf`, `terraform/schemas/raw_game_syncs.json` | `raw.game_syncs`: what was synced, and when |
| `src/warehouse/readers/games.py` | `shape_document` pulled out of `get_game`, for the job to share |
| `src/warehouse/game_documents.py` | The record: encode, decode, read, and choose the source |
| `src/pipeline/sync_games.py` | The sync job |
| `.github/workflows/sync_games.yml` | Runs the job from the latest release; called by `dataform.yml`, or by hand |
| `scripts/compare_game_sources.py` | Compares the two sources |

---

### Task 0: Two checks on the live project (done 2026-12-21)

- **No database.** The Firestore API has never been enabled on `bgg-data-warehouse`, so the free default database is unused.
- **Terraform can create it.** `GCP_SA_KEY_BGG_DW` was set at 17:52 on 2026-01-05, a minute after `terraform-admin`'s only key was created, and `terraform-admin` is a project owner. Every workflow runs as that account, not as `bgg-data-warehouse@`, whose roles cover only BigQuery, Cloud Run, Storage, Dataform and Artifact Registry. `iam.tf` and `viewer.tf` describe the CI identity as `bgg-data-warehouse@`; that's out of date, and out of scope here.
- **Who needs a grant:** only the API. It runs as `bgg-data-warehouse@` on Cloud Run. The sync job already has access as `terraform-admin`.

---

## PR 1

### Task 1: Partition `game_neighbors`

**Files:** Modify `definitions/game_neighbors.sqlx`, `src/warehouse/readers/games.py` (docstrings). Test: `tests/test_game_neighbors_layout.py` (new).

- [ ] **Step 1: Write the failing test**

```python
from pathlib import Path

DEFINITIONS = Path(__file__).resolve().parents[1] / "definitions"
RANGE = "RANGE_BUCKET(game_id, GENERATE_ARRAY(0, 1000000, 1000))"


def test_game_neighbors_is_partitioned_like_game_profile():
    neighbors = (DEFINITIONS / "game_neighbors.sqlx").read_text(encoding="utf-8")
    assert RANGE in (DEFINITIONS / "game_profile.sqlx").read_text(encoding="utf-8")
    create = neighbors[neighbors.index("CREATE OR REPLACE TABLE"):]
    assert create.index(f"PARTITION BY {RANGE}") < create.index("CLUSTER BY game_id, profile")
```

- [ ] **Step 2:** Run it. Expected: FAIL, substring not found.
- [ ] **Step 3:** Add `PARTITION BY RANGE_BUCKET(game_id, GENERATE_ARRAY(0, 1000000, 1000))` above `CLUSTER BY`. Keep the `DROP TABLE`, which is what lets the layout change, and add partitioning to its comment. Say why in the model (clustering alone read the whole table, 168 MB a lookup). Correct the "clustered `profile, game_id`" docstring in `_similar_all_profiles`.
- [ ] **Step 4:** Run the whole suite and `npx -y @dataform/cli@3.0.0 compile`. Expected: both pass.
- [ ] **Step 5:** Commit `perf(dataform): partition game_neighbors by game` and push.
- [ ] **Step 6 (Ask first):** Build it in dev: `gh workflow run dataform-dev.yml --ref main -f ref=feat/game-data-serving`. Expected: green.
- [ ] **Step 7 (Ask first):** Dry-run `SELECT profile, similar FROM analytics_dev.game_neighbors WHERE game_id = 13`, and count rows per profile. Expected: under 10 MB (BigQuery's minimum charge) against about 168 MB in production, and all three profiles present. Put both numbers in the PR.
- [ ] **Step 8:** Open the PR and hand over to Phil.

---

## PR 2

### Task 2: Database, tracking table and record format

**Files:** Create `terraform/firestore.tf`, `terraform/schemas/raw_game_syncs.json`, `src/warehouse/game_documents.py`, `tests/test_game_documents.py`. Modify `terraform/bigquery.tf`, `src/warehouse/readers/games.py`, `pyproject.toml`, `uv.lock`.

**Interfaces (produces):**

- `games.shape_document(row: dict) -> dict`: `get_game`'s result without `similar` and `similar_profiles`.
- `game_documents.COLLECTION = "games"`
- `game_documents.get_firestore_client() -> firestore.Client`, cached
- `game_documents.encode_record(document: dict, similar_profiles: dict[str, list[dict]], synced_at: datetime) -> dict`
- `game_documents.decode_record(record: dict, profile: str) -> dict`

- [ ] **Step 1:** `uv add "google-cloud-firestore>=2.21.0"`. A trial run also raised `google-api-core`, `grpcio`, `protobuf` (6.31 to 6.33) and `requests`. No other existing package should change. The client added about 0.1 s of import time on a warm disk (0.5 s cold), so the API can use it too.

- [ ] **Step 2: Write the failing tests**

```python
STAMP = datetime(2026, 12, 21, 7, 0, tzinfo=UTC)
LISTS = {
    "similar": [{"game_id": 21, "name": "Carcassonne", "distance": 0.11, "geek_rating": 7.3}],
    "recommender": [], "sicko": [],
}
DOC = {"game_id": 13, "features": {"name": "Catan", "load_timestamp": STAMP},
       "predictions": None, "embedding": {"embedding_version": 6}, "provenance": None}


def test_record_fields():
    record = encode_record(DOC, LISTS, STAMP)
    assert set(record) == {"document", "similar", "embedding_version", "synced_at"}
    assert json.loads(record["similar"]) == {
        "similar": [{"game_id": 21, "distance": 0.11}], "recommender": [], "sicko": []}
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
        "a": None, "b": [None]}
```

  The second test is the important one. It ties the stored JSON to what FastAPI sends today, including how dates are written.

- [ ] **Step 3:** Run them. Expected: FAIL, no such module.
- [ ] **Step 4:** Implement. `document` and `similar` are both JSON text: smaller than nested Firestore values, and nothing searches them. Existing `get_game` tests must pass unchanged after `shape_document` is pulled out.
- [ ] **Step 5: Terraform.** `firestore.tf`:
  - `google_project_service` for `firestore.googleapis.com`, `disable_on_destroy = false`.
  - `google_firestore_database`: `name = "(default)"`, `location_id = var.region`, `type = "FIRESTORE_NATIVE"`, `delete_protection_state = "DELETE_PROTECTION_ENABLED"`, `deletion_policy = "ABANDON"`. No backups or point-in-time recovery: they cost money and the sync can rebuild everything.
  - `google_firestore_field` with `index_config {}`, `for_each` over `document`, `similar`, `embedding_version`, `synced_at`, collection `games`. This has to exist before the first sync.
  - `google_project_iam_member`: `roles/datastore.user` for `google_service_account.bgg_pipeline`, the API's runtime account. The sync job runs as `terraform-admin`, an owner, so it needs no grant (Task 0).

  `raw.game_syncs` in `bigquery.tf`, following `raw_hot_games`: day partitions on `synced_at`, clustered on `game_id`.

| Column | Type | Meaning |
|---|---|---|
| `synced_at` | TIMESTAMP, required | When the record was written or deleted |
| `game_id` | INTEGER, required | |
| `fingerprint` | INTEGER | Of the contents synced; null means the record was deleted |
| `similar_lists` | INTEGER | Rows the game had in `game_neighbors` (0 to 3) |

  Rows are only added. The latest row per game is what Firestore holds, and rows per day are the write counts.
- [ ] **Step 6:** Run the suite and `terraform fmt -check`. Commit `feat(firestore): add the database and the game record`. Push.

### Task 3: The sync job

**Files:** Create `src/pipeline/sync_games.py`, `tests/test_sync_games.py`.

**Interfaces:**

- Consumes: Task 2's functions; `games.PROFILE_NAMES`.
- Produces: `run(bq, fs, now: datetime, full: bool = False) -> SyncResult` with `written`, `deleted`, `records`, `expected`; `python -m src.pipeline.sync_games [--full]`; `SyncRefused(RuntimeError)`.

**How it works:**

1. **Guard.** Row counts come from table metadata, which is free. Raise `SyncRefused` if `game_profile` or `game_neighbors` is empty, or has fewer than 90% of the rows at the last sync (games with a fingerprint, and the sum of `similar_lists`). With no earlier sync, only the empty check applies.
2. **Find changes** in one query. The fingerprint is worked out in BigQuery, so only changed games are downloaded:

```sql
WITH lists AS (
  SELECT game_id, COUNT(*) AS similar_lists,
    ARRAY_AGG(STRUCT(profile, ARRAY(
      SELECT AS STRUCT s.game_id, s.distance
      FROM UNNEST(similar) s WITH OFFSET o ORDER BY o) AS similar) ORDER BY profile) AS lists
  FROM game_neighbors GROUP BY game_id
),
games AS (
  SELECT p AS profile_row, IFNULL(l.similar_lists, 0) AS similar_lists, l.lists,
    FARM_FINGERPRINT(CONCAT(@format, TO_JSON_STRING(p), TO_JSON_STRING(l.lists))) AS fingerprint
  FROM game_profile p LEFT JOIN lists l USING (game_id)
),
synced AS (
  SELECT game_id, fingerprint FROM raw.game_syncs
  QUALIFY ROW_NUMBER() OVER (PARTITION BY game_id ORDER BY synced_at DESC) = 1
)
SELECT g.* FROM games g LEFT JOIN synced c ON c.game_id = g.profile_row.game_id
WHERE @full OR c.fingerprint IS NULL OR c.fingerprint != g.fingerprint
```

   `@format` is a constant, `RECORD_FORMAT = "1"`. Raising it when the record's shape changes rewrites every record.
3. **Write** in batches of 250 with `client.batch()`; each batch is all or nothing. Save tracking rows every 20 batches with a load job (free), and in a `finally`, for committed batches only.
4. **Delete** records whose latest tracking row has a fingerprint and whose game has left `game_profile`; save rows with a null fingerprint.
5. **Check.** The collection's `count()` must equal `game_profile`'s row count, and up to 20 of the records just written must read back equal. `main` exits 1 if either fails, or on `SyncRefused`.
6. **Report** written, deleted and total records in the log and `GITHUB_STEP_SUMMARY`.

`--full` rewrites everything, and also deletes any record in Firestore that isn't in `game_profile` (about $0.14 in all). It skips the 90% check but never the empty check. It's the repair for a count that doesn't match, and the way through a real drop of over 10%.

- [ ] **Step 1: Write the failing tests**, with small fakes for both clients that record what is written:

| Test | Asserts |
|---|---|
| `test_writes_changed_games_and_saves_their_fingerprints` | two changed rows give documents `"13"` and `"21"`, and two tracking rows with their fingerprints |
| `test_nothing_changed_writes_nothing` | no batch committed, no load job, exit 0 |
| `test_deletes_games_no_longer_in_game_profile` | the document is deleted and a null-fingerprint row saved |
| `test_refuses_empty_tables` | for each table in turn, `SyncRefused` and no writes, also with `full=True` |
| `test_refuses_a_ten_percent_drop` | last sync 1,000: 899 refuses and 900 runs. Same for `game_neighbors`. `full=True` runs at 899 |
| `test_first_sync_has_nothing_to_compare_with` | an empty tracking table: runs |
| `test_a_failed_batch_keeps_what_was_committed` | the third batch raises: tracking rows for exactly the first 500 games, and the error comes out |
| `test_count_mismatch_fails` | `count()` returns one fewer: `main` exits 1 |
| `test_sample_mismatch_fails` | a changed read-back: `main` exits 1 |
| `test_full_removes_strays` | a record in neither table is deleted |
| `test_tracking_schema_matches_terraform` | the Python schema equals `raw_game_syncs.json` |

- [ ] **Step 2:** Run them. Expected: FAIL, no such module.
- [ ] **Step 3:** Implement, following `fetch_hot_games.py` for layout and logging.
- [ ] **Step 4:** Run the suite. Expected: PASS.
- [ ] **Step 5 (Ask first):** Dry-run the change query on live tables, without `synced`, which doesn't exist yet. Expected: it's valid SQL and reads about 0.5 GB. Record the figure.
- [ ] **Step 6:** Commit `feat(firestore): sync changed games to Firestore`. Push.

### Task 4: Run it after publish

**Files:** Create `.github/workflows/sync_games.yml`, `tests/test_sync_games_workflow.py`. Modify `.github/workflows/dataform.yml`, `tests/test_dataform_workflow.py`, `README.md`, `CLAUDE.md`.

**`sync_games.yml`:** triggers `workflow_call`, and `workflow_dispatch` with a boolean `full` (default false). One job, with `timeout-minutes: 30` and concurrency group `sync-games`. Copy `fetch_hot_games.yml`'s steps: choose the latest release, check it out, skip with a notice if that release has no `src/pipeline/sync_games.py`, authenticate, `uv sync`, run the job.

**`dataform.yml`:**

- The `dataform` job also outputs `invocation_state` and `piece` (the piece step's `tag`).
- New job `sync-games`: `needs: dataform`, `uses: ./.github/workflows/sync_games.yml`, `secrets: inherit`. It runs when the invocation is `SUCCEEDED`, the piece is `publish` and the ref is `main`. A `full` run doesn't sync, because it sets off the ML run and then `publish`.
- New job `notify-viewer`: `needs: [dataform, sync-games]`. Move the existing "Notify viewer (catalog artifact)" step and its comments here with the same conditions, plus `!cancelled()`, so a failed sync doesn't hold it up.

A failed sync turns the run red, and the pipeline page will show "Dataform · publish failed" that day although the tables were built. The red run links to the failed job, so the page doesn't need changing.

- [ ] **Step 1: Write the failing tests.** For `sync_games.yml`, mirror `test_fetch_hot_games_workflow.py`: runs the release and not `main`, skips on an older release, passes `--full` only when asked. For `dataform.yml`:

```python
JOBS = WF["jobs"]


def test_games_are_synced_after_publish_only():
    job = JOBS["sync-games"]
    assert job["needs"] == "dataform"
    assert job["uses"] == "./.github/workflows/sync_games.yml"
    assert "needs.dataform.outputs.invocation_state == 'SUCCEEDED'" in job["if"]
    assert "needs.dataform.outputs.piece == 'publish'" in job["if"]


def test_the_viewer_hears_after_the_sync_even_if_it_failed():
    job = JOBS["notify-viewer"]
    assert set(job["needs"]) == {"dataform", "sync-games"}
    assert "!cancelled()" in job["if"]
    assert "github.event.action == 'ml_complete'" in job["if"]
    assert "success()" not in job["if"] and "needs.sync-games" not in job["if"]
```

- [ ] **Step 2:** Run them. Expected: FAIL. **Step 3:** Implement. **Step 4:** Run the suite. Expected: PASS.
- [ ] **Step 5:** Add the workflow to the README's table and the sync job to `CLAUDE.md`'s release-gate table (gated: yes).
- [ ] **Step 6:** Commit `feat(firestore): sync games after each publish`. Push, open the PR, and check that its Terraform plan only **adds**: API, database, four field settings, one permission, one table.
- [ ] **Step 7:** Phil merges. Confirm the Terraform run applied cleanly **before** he merges the release PR.
- [ ] **Step 8 (Ask first):** After the release and the next publish, check the first sync: about 144,000 written, counts equal, run green, and how long it took. Look up storage in the console and write the real figures into the cost section.

If the second day writes over 20,000 records, stop and find the field that changes before going on.

---

## PR 3

### Task 5: The API reads Firestore, switched off

**Files:** Modify `src/warehouse/game_documents.py`, `services/warehouse_api/routers/games.py`, `config/cloudbuild.warehouse-api.yaml`, `.github/workflows/deploy-warehouse-api.yml`, `services/warehouse_api/README.md`. Test: `tests/test_game_documents.py`, `tests/test_games_router.py`.

**Interfaces:** Produces `game_documents.load_game(game_id: int, profile: str = "similar") -> dict | None`. The router's `get_game` calls it in place of `reader.get_game`; its 404 and 400 handling stays.

**Behaviour:** an unknown profile raises `ValueError` first. Unless `GAME_SOURCE` is exactly `firestore`, call `games.get_game`. Otherwise do one document read with `timeout=2, retry=None`. If there's no record, or anything raises, log a warning and call `games.get_game`. The warning is `game_document_fallback reason=missing|error game_id=<id>`, with the exception for errors.

**The setting** is a repository variable, like `DATAFORM_RELEASE`: the deploy workflow passes `${{ vars.GAME_SOURCE || 'bigquery' }}` as `_GAME_SOURCE`, and Cloud Build sets `GAME_SOURCE` on the service (its own default is also `bigquery`). Changing it means setting the variable and re-running the deploy workflow, with no PR.

- [ ] **Step 1: Write the failing tests**

| Test | Asserts |
|---|---|
| `test_bigquery_is_the_default` | variable unset, or `Firestor`: the Firestore client is never created |
| `test_firestore_answers_with_one_read` | one `get`, no BigQuery call |
| `test_profile_picks_the_top_level_list` | `profile="sicko"`: `similar == similar_profiles["sicko"]` |
| `test_missing_record_asks_bigquery` | BigQuery's result is returned; `reason=missing` and the ID are logged |
| `test_firestore_error_asks_bigquery` | the read raises `ServiceUnavailable`: the same, `reason=error` |
| `test_client_failure_asks_bigquery` | `get_firestore_client` raises: the same |
| `test_broken_record_asks_bigquery` | `document` is `"{"`, or absent: the same |
| `test_unknown_game_is_404_with_firestore_on` | nothing in either source: 404 |
| `test_unknown_profile_is_400_with_firestore_on` | 400, and neither source is read |
| `test_the_deploy_passes_the_setting` | both YAML files carry it, defaulting to `bigquery` |

- [ ] **Step 2:** Run them. Expected: FAIL. **Step 3:** Implement. **Step 4:** Run the suite, including `test_deploy_warehouse_api_paths.py`. Expected: PASS.
- [ ] **Step 5:** In the API's README, describe the setting, how to switch it, and the log text to search for.
- [ ] **Step 6:** Commit `feat(api): read games from Firestore behind a setting`. Push.

### Task 6: The comparison script

**Files:** Create `scripts/compare_game_sources.py`, `tests/test_compare_game_sources.py`.

**Interfaces:** Produces `differences(bigquery: dict, firestore: dict) -> list[str]` (paths that differ) and a command that prints a report and exits 1 on any difference.

It picks 1,000 games: the 400 most rated, 400 random games with under 30 ratings, and 200 upcoming. It fetches each from both sources, 16 at a time, and runs `jsonable_encoder` on both. It cuts BigQuery's similar entries to `game_id` and `distance`, then compares. The Firestore side calls the record read directly, not `load_game`, so a fallback can't pass as a match. It also times 100 games from each source, one at a time with BigQuery's cache off, and prints both medians. It reads about 20 GB of BigQuery at the minimum charge, within the free 1 TiB.

- [ ] **Step 1: Write the failing tests.** `differences` returns `[]` when only similar names, years and ratings are missing; `["features.name"]` for a changed name; and `["similar_profiles.sicko"]` for a reordered list.
- [ ] **Step 2:** Run them. Expected: FAIL. **Step 3:** Implement. **Step 4:** Run the suite. Expected: PASS.
- [ ] **Step 5:** Commit `feat(firestore): compare the two game sources`. Push, open the PR, and hand over to Phil. After he merges, the deployed API still reads BigQuery.

---

## Task 7: Compare, then switch on

Checks 1 to 6 are the spec's. Every step here touches live resources: **ask first**.

- [ ] **1. Every game has a record.** The latest sync run is green, which means the counts matched.
- [ ] **2. Same answers.** Run `compare_game_sources.py` soon after a sync. Expected: 1,000 compared, 0 differences.
- [ ] **3. Seven good days.** Seven daily syncs in a row succeeded. Record each day's writes:
  `SELECT DATE(synced_at) AS day, COUNTIF(fingerprint IS NOT NULL) AS written, COUNTIF(fingerprint IS NULL) AS deleted FROM raw.game_syncs GROUP BY day ORDER BY day`
- [ ] **4. Failures still give a page.** Run the API locally with `GAME_SOURCE=firestore` twice: once with the collection name changed locally to an empty one (every record missing), once with `FIRESTORE_EMULATOR_HOST=localhost:1` (connection blocked). Expected both times: a 200 for game 13 and the fallback in the log. Ask Phil to open a game page in the viewer against it. No live record is deleted.
- [ ] **5. Similar games are all in the catalog.** Count distinct `similar.game_id` values in `game_neighbors` whose `games_features` row isn't in the catalog, using its rule: `users_rated >= 30 OR year_published >= EXTRACT(YEAR FROM CURRENT_DATE())`. Explain any.
- [ ] **6. No slower.** The script's Firestore median is at or below its BigQuery median.
- [ ] **7. Show Phil the results and ask whether to switch on.** If yes: `gh variable set GAME_SOURCE --body firestore`, then `gh workflow run deploy-warehouse-api.yml --ref main`.
- [ ] **8. Check production.** A game page works. After a day of use, the median time for `/games/{id}` in Cloud Run's logs is no higher than 0.79 s, there are no unexplained `game_document_fallback` lines, and Firestore's usage page shows reads in line with page views.

**Going back:** `gh variable set GAME_SOURCE --body bigquery`, and run the same deploy.

- [ ] **9. Write the handback** for the roadmap session: what shipped, the PRs, real costs against the table above (first sync, daily writes, storage, BigQuery read by the sync), and what sign-up can now rely on. Give it to Phil to paste.

## Not in this plan

- Sign-up, rate limits and the budget alert.
- The API's other endpoints, including `/games/{id}/similar`. They still read BigQuery; the site's game page and `/api/similar` don't use them.
- `game_similarity_search` keeping old ratings, which affects which similar games are chosen. The spec records it as a separate fix.
