"""Run the compiled core models in BigQuery on made-up responses.

The script only uses temporary tables: every table name in the compiled SQL is swapped for
one, so nothing real is read or written. Each run follows Dataform: a full build first, then
the incremental SQL, replacing rows that share a unique key. Views and tables that are
rebuilt whole are inlined where they are read, which saves a statement for each.
"""

import json
import re
from datetime import datetime

from google.cloud import bigquery

from tests.dataform_project import compile_project, models

PROJECT = "bgg-data-warehouse"
RAW = "raw.raw_responses"
CHECKS = ("responses_untranslated", "responses_without_a_game", "most_downloads_unusable")
FUNCTION = re.compile(r'CREATE TEMP FUNCTION (\w+)\(.*?(?:^\);|""";)', re.S | re.M)


def _temp(name: str) -> str:
    return name.replace(".", "__")


def _swap(sql: str) -> str:
    swapped = re.sub(rf"`{PROJECT}\.(\w+)\.(\w+)`", r"\1__\2", sql)
    if PROJECT in swapped:
        raise AssertionError("a real table name is left in the SQL")
    return swapped


class Replay:
    """Made-up downloads and runs, collected into one BigQuery script."""

    def __init__(self, tables: list[str]):
        self.tables = tables
        self.runs = 0
        self.downloads: list[str] = []
        self.functions: dict[str, str] = {}
        self.script = [
            f"CREATE TEMP TABLE {_temp(RAW)} "
            "(record_id STRING, game_id INT64, fetch_timestamp TIMESTAMP, response_data STRING);",
            "CREATE TEMP TABLE seen (run STRING, name STRING, data STRING);",
        ]

    def download(self, record_id: str, game_id: int, at: datetime, text: str) -> None:
        self.downloads.append(
            f"({json.dumps(record_id)}, {game_id}, TIMESTAMP '{at.isoformat()}', {json.dumps(text)})"
        )

    def correct(self, record_id: str, text: str) -> None:
        """Stands in for fixing the translation: the same response becomes readable."""
        self.script.append(
            f"UPDATE {_temp(RAW)} SET response_data = {json.dumps(text)} WHERE record_id = {json.dumps(record_id)};"
        )

    def run(self, label: str, **variables) -> None:
        built = models(compile_project(**variables))
        checks = [n for n in built if n.split(".")[1] in CHECKS]
        wanted = self._in_order(built, [*self.tables, *checks])
        if self.downloads:
            self.script.append(f"INSERT INTO {_temp(RAW)} VALUES {', '.join(self.downloads)};")
            self.downloads = []
        stored = [n for n in wanted if built[n].get("type") == "incremental"]
        for name in stored:
            self.script.append(self._build(built, name))
        rows = " UNION ALL ".join(
            f"SELECT '{label}', '{n.split('.')[1]}', TO_JSON_STRING(x) FROM {_temp(n)} AS x" for n in wanted
        )
        inlined = [n for n in wanted if n not in stored]
        self.script.append(f"INSERT INTO seen {self._with(built, inlined)} {rows};")
        self.runs += 1

    def start(self) -> "Replay":
        script = "\n".join([*self.functions.values(), *self.script, "SELECT run, name, data FROM seen;"])
        self.job = bigquery.Client(project=PROJECT).query(script)
        return self

    def results(self) -> dict[tuple[str, str], list[dict]]:
        """{(run, table): rows}"""
        found: dict[tuple[str, str], list[dict]] = {}
        for row in self.job.result():
            found.setdefault((row.run, row.name), []).append(json.loads(row.data))
        return found

    @staticmethod
    def _in_order(built: dict[str, dict], wanted: list[str]) -> list[str]:
        """The wanted models and everything they read, dependencies first."""
        order: list[str] = []

        def add(name: str) -> None:
            if name in order or name == RAW:
                return
            for source in built[name].get("dependencyTargets", []):
                add(f"{source['schema']}.{source['name']}")
            order.append(name)

        for name in wanted:
            add(name)
        return order

    @staticmethod
    def _with(built: dict[str, dict], names: list[str]) -> str:
        return "WITH " + ",\n".join(f"{_temp(n)} AS (\n{_swap(built[n]['query'])}\n)" for n in names) if names else ""

    def _build(self, built: dict[str, dict], name: str) -> str:
        model, table, first = built[name], _temp(name), self.runs == 0
        inlined = [n for n in self._in_order(built, [name])[:-1] if built[n].get("type") != "incremental"]
        query = model["query" if first else "incrementalQuery"]
        select = f"{self._with(built, inlined)} SELECT * FROM (\n{_swap(query)}\n)"
        pre = _swap("\n".join(model.get("preOps" if first else "incrementalPreOps", [])))
        body = [self._without_functions(pre).strip().rstrip(";") + ";"] if pre.strip() else []
        if first:
            body.append(f"CREATE TEMP TABLE {table} AS {select};")
        elif keys := model.get("uniqueKey"):
            same = " AND ".join(f"t.{k} = n.{k}" for k in keys)
            body += [
                f"CREATE OR REPLACE TEMP TABLE new_rows AS {select};",
                f"DELETE FROM {table} t WHERE EXISTS (SELECT 1 FROM new_rows n WHERE {same});",
                f"INSERT INTO {table} SELECT * FROM new_rows;",
            ]
        else:
            body.append(f"INSERT INTO {table} {select};")
        return "BEGIN\n" + "\n".join(body) + "\nEND;"

    def _without_functions(self, sql: str) -> str:
        """Models each create their own helpers, but one script can only create them once."""
        for match in FUNCTION.finditer(sql):
            if self.functions.setdefault(match.group(1), match.group()) != match.group():
                raise AssertionError(f"two versions of {match.group(1)}")
        return FUNCTION.sub("", sql)
