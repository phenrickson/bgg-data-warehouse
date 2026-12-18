# Daily BGG hotness snapshot — design

## Goal

Keep BGG's own list of trending games, once a day, every day, so the warehouse has a
history of what was hot and when.

BGG's `hot` endpoint returns its current top 50 board games, ranked by its own measure of
attention. One request returns the whole list. Kept daily, it becomes the raw material for
the viewer's planned **What's hot** report (`bgg-viewer/docs/roadmap.md`): new entries,
games climbing or falling, days on the list. It also catches surges that our own refresh
schedule sees late: a game of any age that starts trending shows up here the same day.

## Decisions

Made by Phil:

1. Start now, as its own piece of work, separate from the refresh schedule (#189).
2. First version: the daily top 50, kept as history. Nothing else reads it yet.

Not in this version: feeding hot games into the refresh schedule, fetching hot games the
warehouse has never seen, the expansion list, and any Dataform model or viewer page.

## Design

### The request

`GET https://boardgamegeek.com/xmlapi2/hot?type=boardgame`, through `BGGAPIClient`, so it
carries the API token, the throttle and the retries the other fetches use. One request a
day, beside the ~250 the refresh budget allows.

Each `<item>` has `id` and `rank` attributes and `name`, `yearpublished` and `thumbnail`
children, each with a `value` attribute.

`BGGAPIClient` gets a `get_hot(type="boardgame")` method. `_log_request` writes
`url = …/thing` for every request today; it takes the URL as an argument instead, so the
request log shows `…/hot` for this one.

### The table: `raw.hot_games`

One row per game per fetch. Append-only, Terraform-managed like the other `raw` tables,
partitioned by day on `fetch_timestamp`.

| column | type | mode |
|---|---|---|
| `fetch_timestamp` | TIMESTAMP | REQUIRED |
| `rank` | INTEGER | REQUIRED |
| `game_id` | INTEGER | REQUIRED |
| `name` | STRING | NULLABLE |
| `year_published` | INTEGER | NULLABLE |
| `thumbnail` | STRING | NULLABLE |

All rows from one fetch share a `fetch_timestamp`. A rerun on the same day adds a second
list rather than replacing the first: raw keeps every fetch, and anything built on it takes
the latest list per day. Rows are written with a load job, not streaming inserts, so they
are free and immediately queryable.

### The job: `src/pipeline/fetch_hot_games.py`

Fetch, parse, write. It fails loudly (non-zero exit) on an HTTP error, an empty list or a
parse error, and writes nothing in that case. A partial list is written as received, and
the log line says how many games it had.

### When it runs: `.github/workflows/fetch_hot_games.yml`

`workflow_run` on **Fetch Thing IDs** completing, whatever its conclusion, plus
`workflow_dispatch`. It runs on the Actions runner with `uv run`, as Fetch Thing IDs does:
the authenticated XML API isn't blocked from datacenter IPs, so no home box and no Docker
image are needed.

So it runs just after 06:00 UTC every day, alongside the chain but outside it: nothing
waits on it, and its failure stops nothing. Fetch New Games keys off Fetch Thing IDs, not
off this workflow.

### How it relates to the release gate

The workflow file itself runs from `main`, as all workflow files do. **The Python it runs
comes from the latest release tag**, the way `dataform.yml` compiles the latest release:
the job checks out `gh release view --json tagName` before `uv sync`. This follows the
repo rule that new triggers move toward the gate, not away from it. The cost is that the
first snapshot comes after the next release, not on merge.

The table comes from Terraform, which applies on merge (not gated, as today). It therefore
exists before the first release that can write to it.

## Rollout

1. Merge: Terraform creates `raw.hot_games`, and the workflow lands on `main`.
2. Cut a release. The next morning's run writes the first 50 rows.
3. Check: `raw.hot_games` has 50 rows for the day, and `raw.request_log` has a `…/hot` row.

## Testing

- Parser: a saved real response (captured once, as a fixture) parses to 50 rows with
  ranks 1–50 and the right IDs, names, years and thumbnails. Missing `yearpublished` or
  `thumbnail` parses to null.
- Job: with the client and BigQuery mocked, a good response writes one load job of 50 rows
  sharing one `fetch_timestamp`. An HTTP error, an empty `<items>` and malformed XML each
  exit non-zero and write nothing.
- Client: `get_hot` requests `hot?type=boardgame` and logs that URL.
- Workflow: a test in the style of `tests/test_dataform_workflow.py` checks that it
  triggers on Fetch Thing IDs completing and checks out the latest release.

## Success criteria

- Every day from the first release on, `raw.hot_games` gains one list of 50 games.
- A failed hot fetch shows as a failed workflow run and changes nothing else in the chain.

## Calls made while writing this, to check

- Running the job from the latest release tag, so the first snapshot waits for a release.
  The other option is running `main`'s code, like the existing Python jobs, which starts it
  on merge but adds one more surface outside the gate.
- Triggering on Fetch Thing IDs completing, rather than a Cloud Scheduler entry of its own.
  This needs no new scheduler, but if the 06:00 dispatch fails, the snapshot is skipped
  that day too.
- Appending every fetch rather than replacing the day's list on a rerun.
- Board games only; the expansion hot list would be a second request a day.
