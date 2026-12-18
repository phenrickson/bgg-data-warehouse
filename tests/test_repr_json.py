"""The function that turns a saved response (Python text) into JSON must match Python."""

import json
import random
import shutil
import subprocess

from tests.dataform_project import ROOT, compile_project, models

SCRIPT = (
    "const {reprToJson} = require('./includes/repr_json.js');"
    "let text = ''; process.stdin.setEncoding('utf8');"
    "process.stdin.on('data', d => text += d).on('end', () =>"
    " process.stdout.write(JSON.stringify(JSON.parse(text).map(reprToJson))));"
)
PIECES = list("'\"\\{}[],:nxuU0 \n\r\t\x00\x07\x1b\x7f\x85\xa0é’“日本\u200b\u2028\ufeff😀\U000e0061") + [
    "None", "True", "\\n", "\\x41", "\\u0041", "', '",
]


def _translate(cases: list) -> list:
    run = subprocess.run(
        [shutil.which("node"), "-e", SCRIPT], input=json.dumps(cases), cwd=ROOT,
        capture_output=True, text=True, encoding="utf-8", check=True,
    )
    return json.loads(run.stdout)


def _value(rng: random.Random, depth: int):
    def text():
        return "".join(rng.choice(PIECES) for _ in range(rng.randint(0, 25)))

    roll = rng.random()
    if depth == 0 or roll < 0.5:
        return rng.choice([text(), text(), None, True, False, 12, -3, 1.5])
    if roll < 0.75:
        return [_value(rng, depth - 1) for _ in range(rng.randint(0, 4))]
    return {"@" + text(): _value(rng, depth - 1) for _ in range(rng.randint(0, 4))}


def test_matches_python_on_generated_responses():
    rng = random.Random(7)
    cases = [{"items": {"item": _value(rng, 3)}} for _ in range(5000)]
    expected = [json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in cases]
    assert _translate([repr(c) for c in cases]) == expected


def test_unrecognised_input_gives_null():
    bad = ["", "  ", "{'a': foo}", "{'a': 'b", "{'a': (1,)}", r"{'a': '\q'}", None]
    assert _translate(bad) == [None] * len(bad)


def test_function_is_shipped_in_the_model():
    model = models(compile_project())["staging.responses_json"]
    for key in ("preOps", "incrementalPreOps"):
        (script,) = model[key]
        assert script.strip().startswith("DECLARE since")
        assert "CREATE TEMP FUNCTION repr_to_json" in script
    assert "INTERVAL 7 DAY" in model["incrementalPreOps"][0]
