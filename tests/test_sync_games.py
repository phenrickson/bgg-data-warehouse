"""sync_games: changed games from BigQuery into Firestore. No network: both clients are fakes.

See docs/superpowers/plans/2026-12-21-game-data-serving.md, Task 3.
"""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from src.pipeline import sync_games
from src.pipeline.sync_games import SCHEMA, SyncRefused, run

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 12, 28, 7, 0, tzinfo=UTC)


# --- fakes -------------------------------------------------------------------------


class _Job:
    def __init__(self, rows=()):
        self._rows = list(rows)

    def result(self):
        return self._rows


class _Table:
    def __init__(self, num_rows):
        self.num_rows = num_rows


class FakeBQ:
    """Answers each of the job's queries by the marker comment in its SQL."""

    def __init__(self, *, profile=2, neighbors=6, last=(0, 0), changes=(), gone=(), ids=None):
        self.tables = {"game_profile": profile, "game_neighbors": neighbors}
        self.answers = {
            "sync:last": [{"games": last[0], "lists": last[1]}],
            "sync:changes": list(changes),
            "sync:gone": [{"game_id": g} for g in gone],
            "sync:ids": [{"game_id": i} for i in (ids or [])],
        }
        self.loads = []  # one list of tracking rows per load job

    def get_table(self, name):
        return _Table(self.tables[name.rsplit(".", 1)[-1]])

    def query(self, sql, job_config=None):
        marker = next(m for m in self.answers if f"-- {m}" in sql)
        return _Job(self.answers[marker])

    def load_table_from_json(self, rows, table, job_config=None):
        self.loads.append(list(rows))
        return _Job()

    @property
    def tracked(self):
        return [row for load in self.loads for row in load]


class _Agg:
    def __init__(self, value):
        self.value = value


class _Snap:
    def __init__(self, data):
        self._data = data
        self.exists = data is not None

    def to_dict(self):
        return self._data


class _Ref:
    def __init__(self, fs, doc_id):
        self.fs, self.id = fs, doc_id

    def get(self):
        if self.id in self.fs.read_back:
            return _Snap(self.fs.read_back[self.id])
        return _Snap(self.fs.docs.get(self.id))


class _Count:
    def __init__(self, fs):
        self.fs = fs

    def get(self):
        return [[_Agg(len(self.fs.docs) + self.fs.count_offset)]]


class _Collection:
    def __init__(self, fs):
        self.fs = fs

    def document(self, doc_id):
        return _Ref(self.fs, doc_id)

    def count(self):
        return _Count(self.fs)

    def list_documents(self):
        return [_Ref(self.fs, i) for i in list(self.fs.docs)]


class _Batch:
    def __init__(self, fs):
        self.fs, self.ops = fs, []

    def set(self, ref, data):
        self.ops.append(("set", ref.id, data))

    def delete(self, ref):
        self.ops.append(("delete", ref.id, None))

    def commit(self):
        self.fs.commits += 1
        if self.fs.commits == self.fs.fail_on:
            raise RuntimeError("batch failed")
        for op, doc_id, data in self.ops:
            if op == "set":
                self.fs.docs[doc_id] = data
            else:
                self.fs.docs.pop(doc_id, None)


class FakeFS:
    def __init__(self, docs=None, fail_on=None):
        self.docs = dict(docs or {})
        self.fail_on = fail_on
        self.commits = 0
        self.count_offset = 0
        self.read_back = {}

    def collection(self, name):
        assert name == "games"
        return _Collection(self)

    def batch(self):
        return _Batch(self)


def change(game_id, fingerprint=None, lists=None):
    lists = lists if lists is not None else [
        {"profile": "similar", "similar": [{"game_id": 1, "distance": 0.1}]}
    ]
    return {
        "profile_row": {
            "game_id": game_id,
            "name": f"Game {game_id}",
            "player_counts": [],
            "predictions": None,
            "embedding": {"embedding_version": 6},
            "provenance": None,
        },
        "similar_lists": len(lists),
        "lists": lists or None,
        "fingerprint": fingerprint if fingerprint is not None else game_id * 1000,
    }


# --- tests -------------------------------------------------------------------------


def test_writes_changed_games_and_saves_their_fingerprints():
    bq, fs = FakeBQ(changes=[change(13), change(21)]), FakeFS()

    result = run(bq, fs, NOW)

    assert set(fs.docs) == {"13", "21"}
    assert json.loads(fs.docs["13"]["similar"]) == {
        "similar": [{"game_id": 1, "distance": 0.1}], "recommender": [], "sicko": []}
    assert [(r["game_id"], r["fingerprint"], r["similar_lists"]) for r in bq.tracked] == [
        (13, 13000, 1), (21, 21000, 1)]
    assert {r["synced_at"] for r in bq.tracked} == {NOW.isoformat()}
    assert (result.written, result.deleted, result.records, result.expected) == (2, 0, 2, 2)


def test_nothing_changed_writes_nothing():
    bq = FakeBQ(profile=2, last=(2, 6))
    fs = FakeFS(docs={"13": {}, "21": {}})

    assert sync_games.main([], bq=bq, fs=fs, now=NOW) == 0
    assert fs.commits == 0 and bq.loads == []


def test_deletes_games_no_longer_in_game_profile():
    bq, fs = FakeBQ(profile=1, gone=[7]), FakeFS(docs={"7": {}, "13": {}})

    result = run(bq, fs, NOW)

    assert set(fs.docs) == {"13"}
    assert [(r["game_id"], r["fingerprint"]) for r in bq.tracked] == [(7, None)]
    assert result.deleted == 1


@pytest.mark.parametrize("table", ["game_profile", "game_neighbors"])
@pytest.mark.parametrize("full", [False, True])
def test_refuses_empty_tables(table, full):
    bq, fs = FakeBQ(changes=[change(13)]), FakeFS()
    bq.tables[table] = 0

    with pytest.raises(SyncRefused):
        run(bq, fs, NOW, full=full)
    assert fs.commits == 0 and bq.loads == []


@pytest.mark.parametrize(
    ("table", "rows", "full", "refused"),
    [
        ("game_profile", 899, False, True),
        ("game_profile", 900, False, False),
        ("game_neighbors", 899, False, True),
        ("game_neighbors", 900, False, False),
        ("game_profile", 899, True, False),
        ("game_neighbors", 899, True, False),
    ],
)
def test_refuses_a_ten_percent_drop(table, rows, full, refused):
    bq = FakeBQ(profile=1000, neighbors=1000, last=(1000, 1000), changes=[change(13)])
    bq.tables[table] = rows
    fs = FakeFS()

    if refused:
        with pytest.raises(SyncRefused):
            run(bq, fs, NOW, full=full)
        assert fs.commits == 0
    else:
        assert run(bq, fs, NOW, full=full).written == 1


def test_first_sync_has_nothing_to_compare_with():
    bq, fs = FakeBQ(profile=1, neighbors=1, last=(0, 0), changes=[change(13)]), FakeFS()

    assert run(bq, fs, NOW).written == 1


def test_a_failed_batch_keeps_what_was_committed():
    bq = FakeBQ(profile=600, changes=[change(i) for i in range(1, 601)])
    fs = FakeFS(fail_on=3)

    with pytest.raises(RuntimeError, match="batch failed"):
        run(bq, fs, NOW)
    assert [r["game_id"] for r in bq.tracked] == list(range(1, 501))
    assert len(fs.docs) == 500


def test_count_mismatch_fails():
    bq, fs = FakeBQ(changes=[change(13), change(21)]), FakeFS()
    fs.count_offset = -1

    assert sync_games.main([], bq=bq, fs=fs, now=NOW) == 1


def test_sample_mismatch_fails():
    bq, fs = FakeBQ(changes=[change(13), change(21)]), FakeFS()
    fs.read_back["21"] = {"document": "{}", "similar": "{}", "embedding_version": 6,
                          "synced_at": NOW}

    assert sync_games.main([], bq=bq, fs=fs, now=NOW) == 1


def test_refusal_exits_1():
    bq, fs = FakeBQ(profile=0), FakeFS()

    assert sync_games.main([], bq=bq, fs=fs, now=NOW) == 1


def test_full_removes_strays():
    bq = FakeBQ(profile=1, changes=[change(13)], ids=[13])
    fs = FakeFS(docs={"13": {}, "99": {}})

    result = run(bq, fs, NOW, full=True)

    assert set(fs.docs) == {"13"}
    assert (99, None) in [(r["game_id"], r["fingerprint"]) for r in bq.tracked]
    assert result.deleted == 1


def test_full_passes_full_to_the_change_query():
    bq, fs = FakeBQ(changes=[change(13)]), FakeFS()
    seen = []
    original = bq.query

    def spy(sql, job_config=None):
        if "-- sync:changes" in sql:
            seen.append({p.name: p.value for p in job_config.query_parameters})
        return original(sql, job_config)

    bq.query = spy
    run(bq, fs, NOW, full=True)
    assert seen == [{"format": sync_games.RECORD_FORMAT, "full": True}]


def test_tracking_schema_matches_terraform():
    terraform = json.loads((ROOT / "terraform/schemas/raw_game_syncs.json").read_text())
    assert [(f.name, f.field_type, f.mode) for f in SCHEMA] == [
        (c["name"], c["type"], c["mode"]) for c in terraform]
