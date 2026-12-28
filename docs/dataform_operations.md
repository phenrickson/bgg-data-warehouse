# Dataform Operations

## Incremental Tables and Schema Changes

Dataform's incremental mode only MERGEs into existing tables — it does **not** ALTER the schema. This means:

- Adding a new column to an incremental `.sqlx` definition will not add the column to the existing BigQuery table
- Converting a table from `type: "table"` to `type: "incremental"` will not add columns needed for incremental filtering (e.g., `created_ts`, `load_timestamp`)
- The incremental WHERE clause will silently fail or be skipped if the column it references doesn't exist in the target table

**After any schema change to an incremental table, you must force a full refresh.**

`core.games` and `core.rankings` are the exception: they are protected, so a full refresh
leaves them alone. Change their schema with an `ALTER TABLE`.

### Adding downloads that core is missing

A normal run looks back 7 days. To add older downloads, start **Run Dataform** by hand with
`reload_from` set to a date. It goes back over every download since then and adds only what
the tables don't have, so it can't repeat or overwrite rows.

### Prior incidents

- `games_features`: Converted to incremental with a new `load_timestamp` column. The existing BigQuery table never got the column, causing every run to take 4+ hours instead of 8 seconds.
- `game_similarity_search`: Converted to incremental with `created_ts`. Missing column meant new embeddings (e.g., newly added games) were never picked up by the incremental filter.

## Targeted Full Refresh via REST API

You can full-refresh a single Dataform table without affecting other tables. This requires two API calls:

### 1. Create a compilation result

Compile the release production is running, not `main`: this writes production tables, and
`main` can hold models that haven't been released.

```bash
# The pinned release if there is one, otherwise the latest
TAG=$(gh variable get DATAFORM_RELEASE 2>/dev/null || gh release view --json tagName --jq .tagName)
echo "Refreshing from ${TAG}"

ACCESS_TOKEN=$(gcloud auth print-access-token)
API_BASE="https://dataform.googleapis.com/v1beta1/projects/bgg-data-warehouse/locations/us-central1/repositories/bgg-data-warehouse"

COMPILATION=$(curl -s -X POST "${API_BASE}/compilationResults" \
  -H "Authorization: Bearer ${ACCESS_TOKEN}" \
  -H "Content-Type: application/json" \
  -d "{\"gitCommitish\": \"${TAG}\"}")

COMPILATION_NAME=$(echo "${COMPILATION}" | uv run python -c "import sys,json; print(json.load(sys.stdin)['name'])")
```

### 2. Run with full refresh on a specific table

```bash
curl -s -X POST "${API_BASE}/workflowInvocations" \
  -H "Authorization: Bearer ${ACCESS_TOKEN}" \
  -H "Content-Type: application/json" \
  -d "{
    \"compilationResult\": \"${COMPILATION_NAME}\",
    \"invocationConfig\": {
      \"includedTargets\": [{
        \"database\": \"bgg-data-warehouse\",
        \"schema\": \"analytics\",
        \"name\": \"game_similarity_search\"
      }],
      \"fullyRefreshIncrementalTablesEnabled\": true
    }
  }"
```

**Important:** The `database` field is required in `includedTargets`. Without it, the API returns `FAILED_PRECONDITION: Requested target does not exist`.

### Checking invocation status

```bash
curl -s "https://dataform.googleapis.com/v1beta1/${INVOCATION_NAME}" \
  -H "Authorization: Bearer ${ACCESS_TOKEN}"
```

The response includes `state` (`RUNNING`, `SUCCEEDED`, `FAILED`) and `invocationTiming` with start/end timestamps.
