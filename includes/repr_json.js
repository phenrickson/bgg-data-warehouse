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
