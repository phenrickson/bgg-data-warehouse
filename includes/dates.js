// Optional dates from compilation variables. Empty means not set. A bad date must stop the
// build, never be ignored.
function isDate(text) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(text)) return false;
  const date = new Date(`${text}T00:00:00Z`);
  // Feb 31 either fails to parse or rolls over to another day
  return !isNaN(date) && date.toISOString().slice(0, 10) === text;
}

function variable(name) {
  const value = dataform.projectConfig.vars[name] || "";
  if (value !== "" && !isDate(value)) {
    throw new Error(`${name} must be a date (YYYY-MM-DD), got "${value}"`);
  }
  return value;
}

module.exports = { variable };
