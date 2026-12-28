// Shared SQL for the models that turn BGG responses into core tables.
const { variable } = require("includes/dates");

// Where a run starts reading: 7 days before the table's newest row, which catches a
// response saved late by an overlapping job. Use it to DECLARE a variable: BigQuery only
// skips old partitions for a variable, not for a subquery.
//
// The compilation variable reload_from replaces it with a date. A run then goes back over
// everything downloaded since, and adds only what the tables don't have. This is how to
// repair games and rankings, which production never rebuilds.
const reloadFrom = variable("reload_from");

function since(isIncremental, table, column) {
  const start = `TIMESTAMP "2000-01-01"`;
  if (isIncremental && reloadFrom !== "") return `TIMESTAMP "${reloadFrom}"`;
  return isIncremental
    ? `IFNULL((SELECT TIMESTAMP_SUB(MAX(${column}), INTERVAL 7 DAY) FROM ${table}), ${start})`
    : start;
}

const functions = `
-- One child comes as an object, several as a list
CREATE TEMP FUNCTION as_array(j JSON) RETURNS ARRAY<JSON> AS (
  CASE
    WHEN j IS NULL OR JSON_TYPE(j) = 'null' THEN []
    WHEN JSON_TYPE(j) = 'array' THEN JSON_QUERY_ARRAY(j)
    ELSE [j]
  END
);
-- Missing, unreadable and negative numbers become 0
CREATE TEMP FUNCTION safe_int(s STRING) RETURNS INT64 AS (
  IFNULL(GREATEST(SAFE_CAST(TRIM(s) AS INT64), 0), 0)
);
CREATE TEMP FUNCTION safe_float(s STRING) RETURNS FLOAT64 AS (
  IFNULL(SAFE_CAST(TRIM(s) AS FLOAT64), 0.0)
);`;

// One row per game and download time: the game's own item from the response. A response
// without that item gives no row. `skip` is an optional extra condition on r.
function items(source, skip = "") {
  return `
  SELECT r.record_id, r.game_id, r.fetch_timestamp, item
  FROM ${source} r, UNNEST(as_array(JSON_QUERY(r.response, '$.items.item'))) AS item WITH OFFSET position
  WHERE r.fetch_timestamp > since
    AND JSON_TYPE(item) = 'object'
    AND JSON_VALUE(item, '$."@id"') = CAST(r.game_id AS STRING)
    ${skip ? `AND ${skip}` : ""}
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY r.game_id, r.fetch_timestamp ORDER BY r.record_id DESC, position) = 1`;
}

// Skip a download this append-only table already holds
function notLoaded(isIncremental, table) {
  return isIncremental
    ? `NOT EXISTS (
      SELECT 1 FROM ${table} loaded
      WHERE loaded.load_timestamp > since
        AND loaded.load_timestamp = r.fetch_timestamp AND loaded.game_id = r.game_id)`
    : "";
}

function linkTable(source, linkType, idColumn) {
  // BGG lists a reimplementation on both games; keep the one on the newer game
  const oneDirection = linkType === "boardgameimplementation" ? "\n  AND NOT link.inbound" : "";
  return `SELECT DISTINCT r.game_id, link.id AS ${idColumn}
FROM ${source} r, UNNEST(r.links) AS link
WHERE link.type = '${linkType}'${oneDirection}`;
}

// linkTable plus each link's place in BGG's list, from 1. A repeated link keeps its first.
function orderedLinkTable(source, linkType, idColumn) {
  return `SELECT r.game_id, link.id AS ${idColumn},
  ROW_NUMBER() OVER (PARTITION BY r.game_id ORDER BY MIN(spot)) AS position
FROM ${source} r, UNNEST(r.links) AS link WITH OFFSET spot
WHERE link.type = '${linkType}'
GROUP BY r.game_id, link.id`;
}

function nameTable(source, linkType, idColumn) {
  return `SELECT id AS ${idColumn}, name
FROM ${source}
WHERE link_type = '${linkType}'`;
}

module.exports = { since, functions, items, notLoaded, linkTable, orderedLinkTable, nameTable };
