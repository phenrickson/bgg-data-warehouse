"""game_neighbors is partitioned like game_profile, so a one-game lookup reads one partition.

Clustering alone pruned nothing on these small tables: a lookup read all of game_neighbors
(about 168 MB). See docs/superpowers/plans/2026-12-21-game-data-serving.md, Task 1.
"""

from pathlib import Path

DEFINITIONS = Path(__file__).resolve().parents[1] / "definitions"
RANGE = "RANGE_BUCKET(game_id, GENERATE_ARRAY(0, 1000000, 1000))"


def test_game_neighbors_is_partitioned_like_game_profile():
    neighbors = (DEFINITIONS / "game_neighbors.sqlx").read_text(encoding="utf-8")
    assert RANGE in (DEFINITIONS / "game_profile.sqlx").read_text(encoding="utf-8")
    create = neighbors[neighbors.index("CREATE OR REPLACE TABLE"):]
    assert create.index(f"PARTITION BY {RANGE}") < create.index("CLUSTER BY game_id, profile")
