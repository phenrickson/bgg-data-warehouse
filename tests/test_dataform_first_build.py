"""A plain table that reads its own previous version must also build when there is none."""

import re
from pathlib import Path

DEFINITIONS = Path(__file__).resolve().parents[1] / "definitions"


def _self_reading_tables() -> dict[str, str]:
    models = {p.stem: p.read_text(encoding="utf-8") for p in DEFINITIONS.rglob("*.sqlx")}
    return {
        name: sql
        for name, sql in models.items()
        if re.search(r'\btype:\s*"table"', sql) and "${self()}" in sql
    }


def test_game_features_hash_reads_itself():
    assert "game_features_hash" in _self_reading_tables()


def test_self_reading_tables_create_themselves_first():
    missing = [
        name
        for name, sql in _self_reading_tables().items()
        if not re.search(
            r"pre_operations\s*\{\s*CREATE TABLE IF NOT EXISTS \$\{self\(\)\}", sql
        )
    ]
    assert missing == []
