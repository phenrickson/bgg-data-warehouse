// Optional last day of data (inclusive, UTC), from the compilation variable as_of.
const { variable } = require("includes/dates");

const value = variable("as_of");

const filter = value === ""
  ? ""
  : `WHERE fetch_timestamp < TIMESTAMP_ADD(TIMESTAMP("${value}"), INTERVAL 1 DAY)`;

module.exports = { filter };
