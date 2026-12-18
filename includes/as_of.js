// Optional last day of data (inclusive, UTC), from the compilation variable as_of.
// Empty means everything. A bad date must stop the build, never fall back to everything.
const value = dataform.projectConfig.vars.as_of || "";

function isDate(text) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(text)) return false;
  const date = new Date(`${text}T00:00:00Z`);
  // Feb 31 either fails to parse or rolls over to another day
  return !isNaN(date) && date.toISOString().slice(0, 10) === text;
}

if (value !== "" && !isDate(value)) {
  throw new Error(`as_of must be a date (YYYY-MM-DD), got "${value}"`);
}

const filter = value === ""
  ? ""
  : `WHERE fetch_timestamp < TIMESTAMP_ADD(TIMESTAMP("${value}"), INTERVAL 1 DAY)`;

module.exports = { filter };
