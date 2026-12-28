"""compare_game_sources: what counts as a difference between BigQuery and Firestore pages.

See docs/superpowers/plans/2026-12-21-game-data-serving.md, Task 6.
"""

import copy

from scripts.compare_game_sources import differences

NEIGHBOURS = [
    {"game_id": 21, "name": "Carcassonne", "year_published": 2000, "distance": 0.11,
     "average_rating": 7.4, "geek_rating": 7.3},
    {"game_id": 30549, "name": "Pandemic", "year_published": 2008, "distance": 0.2,
     "average_rating": 7.5, "geek_rating": 7.4},
]
BIGQUERY = {
    "game_id": 13,
    "features": {"name": "Catan", "year_published": 1995},
    "predictions": {"rating": 7.1},
    "embedding": None,
    "similar": NEIGHBOURS,
    "similar_profiles": {"similar": NEIGHBOURS, "recommender": [], "sicko": NEIGHBOURS},
    "provenance": None,
}


def _ids(rows):
    return [{"game_id": r["game_id"], "distance": r["distance"]} for r in rows]


def _firestore():
    page = copy.deepcopy(BIGQUERY)
    page["similar"] = _ids(NEIGHBOURS)
    page["similar_profiles"] = {k: _ids(v) for k, v in BIGQUERY["similar_profiles"].items()}
    return page


def test_only_neighbour_names_years_and_ratings_missing_is_a_match():
    assert differences(BIGQUERY, _firestore()) == []


def test_a_changed_name_is_reported_by_path():
    firestore = _firestore()
    firestore["features"]["name"] = "Settlers"
    assert differences(BIGQUERY, firestore) == ["features.name"]


def test_a_reordered_list_is_reported_as_the_list():
    firestore = _firestore()
    firestore["similar_profiles"]["sicko"].reverse()
    assert differences(BIGQUERY, firestore) == ["similar_profiles.sicko"]


def test_a_field_on_one_side_only_is_a_difference():
    firestore = _firestore()
    del firestore["provenance"]
    assert differences(BIGQUERY, firestore) == ["provenance"]
