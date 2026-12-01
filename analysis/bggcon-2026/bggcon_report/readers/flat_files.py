"""Shared loader: the flat files in data/bggcon-2026 -> polars data frames of checkouts, games and the library list.

Read once, when this module is imported. Times are UTC. No outputs written.
"""
import collections
import gzip
import json
import re
from datetime import datetime, timedelta

import polars as pl
import pyarrow as pa

from bggcon_report.paths import DATA


def _json(name):
    with open(DATA / name, encoding="utf-8") as f:
        return json.load(f)


def cd(day, hour, minute=0):
    """A Chicago time in November 2026, as UTC."""
    return datetime(2026, 11, day) + timedelta(hours=hour + 6, minutes=minute)


def ct(t):
    """UTC to Chicago time."""
    return t - timedelta(hours=6)


# ---------------------------------------------------------------- the schedule

# Library hours
OPEN = [(cd(18, 9), cd(19, 0)), (cd(19, 8), cd(20, 0)), (cd(20, 8), cd(21, 0)), (cd(21, 8), cd(22, 0)), (cd(22, 8), cd(22, 13))]
# When the recorder wasn't running during library hours: Thursday 2-9 PM, and a few short gaps
UNK = [(cd(18, 14, 52), cd(18, 15, 4)), (cd(18, 15, 19), cd(18, 15, 26)), (cd(19, 13, 12), cd(19, 13, 38)), (cd(19, 14, 5), cd(19, 21)), (cd(21, 13, 2), cd(21, 13, 38))]


def _observed():
    """Library hours with the gaps taken out."""
    spans = []
    for start, end in OPEN:
        current = start
        for a, b in UNK:
            if start <= a < end:
                spans.append((current, a))
                current = b
        spans.append((current, end))
    return spans


W = _observed()


def mins(a, b):
    """Minutes between a and b that were library hours with the recorder running."""
    return sum(max(0, (min(b, y) - max(a, x)).total_seconds()) for x, y in W) / 60


OPEN_MIN = mins(W[0][0], W[-1][1])


# ---------------------------------------------------------------- reference data: catalog, extra games, Hot Games

def _arrow(name):
    """A bgg-viewer Arrow file, gzipped or not, in either Arrow format."""
    raw = (DATA / name).read_bytes()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return pa.ipc.open_file(raw).read_all()
    except Exception:
        return pa.ipc.open_stream(raw).read_all()


# bgg-viewer's game catalog
CATALOG = pl.from_arrow(_arrow("catalog.arrow.gz").select(
    ["game_id", "name", "year_published", "average_weight", "average_rating", "users_rated", "categories", "mechanics"]))
CAT = {str(r["game_id"]): r for r in CATALOG.to_dicts()}
X = {e["game_id"]: e for e in _json("extra_games.json")}  # games missing from the catalog
HOT = set(re.findall(r"/boardgame/(\d+)/", (DATA / "hot-games-geeklist.html").read_text(encoding="utf-8")))


def read_coordinates():
    """bgg-viewer's map positions."""
    return _arrow("coordinates.arrow.gz")


def meta(b):
    """(name, year published) from the catalog or the extra games; (None, None) if in neither."""
    if b in CAT:
        c = CAT[b]
        return c["name"], c["year_published"] or None
    if b in X:
        e = X[b]
        return e["primary_name"], int(float(e["year_published"] or 0)) or None
    return None, None


# ---------------------------------------------------------------- the recorder's runs and events

def _time(column):
    return pl.col(column).str.replace(" UTC", "").str.to_datetime(time_unit="us")


_run_times = (pl.DataFrame(_json("runs.json"), infer_schema_length=None)
              .filter((pl.col("ok").cast(pl.String) == "true") & (pl.col("note").fill_null("") != "test run"))
              .select(_time("observed_at")).to_series())
BASE, END = _run_times.min(), _run_times.max()  # the first and last successful polls


def _checkouts():
    """One row per copy and library checkout id, in the order the events first name them.

    out: when the recorder first saw it out. back: its last "in" event, if the last event is one.
    until: back, or the end of recording if it never came back.
    Left out: events with no BGG id, checkouts already out at the first poll, and the library's pre-con records.
    """
    events = (pl.DataFrame(_json("events.json"), infer_schema_length=None)
              .with_row_index("row")
              .with_columns(t=_time("observed_at"), checked_out=_time("tte_checkout_date"))
              .with_columns(first_row=pl.col("row").min().over("copy_id", "lastcheckout_id"))
              .sort("first_row", "t", pl.col("event") == "out", maintain_order=True))
    is_out = pl.col("event") == "out"
    return (events.group_by("first_row", "copy_id", "lastcheckout_id", maintain_order=True)
            .agg(game=pl.col("bgg_id").filter(is_out).first(), name=pl.col("name").filter(is_out).first(),
                 out=pl.col("t").filter(is_out).first(), checked_out=pl.col("checked_out").filter(is_out).first(),
                 back=pl.when(pl.col("event").last() == "in").then(pl.col("t").last()))
            .filter((pl.col("game").fill_null("") != "") & (pl.col("out") > BASE) & (pl.col("checked_out") >= cd(17, 0)))
            .select("game", copy="copy_id", name="name", out="out", checked_out="checked_out", back="back",
                    until=pl.col("back").fill_null(END)))


def all_out_stretches(outs, untils, copies):
    """[(from, to), ...] for each stretch when at least `copies` of these loans were out at once."""
    if not copies:
        return []
    out, since, stretches = 0, None, []
    for t, change in sorted([(o, 1) for o in outs] + [(u, -1) for u in untils]):
        out += change
        if out >= copies and since is None:
            since = t
        elif out < copies and since is not None:
            stretches.append((since, t))
            since = None
    return stretches


def _all_out_pct(stretches, copies):
    """% of observed library hours with every copy out; None without a copy count."""
    if not copies:
        return None
    minutes = 0
    for a, b in stretches:  # a loop, not sum(): sum() rounds differently, which moves the last digit
        minutes += mins(a, b)
    return 100 * minutes / OPEN_MIN


def _games(checkouts, library):
    """One row per game checked out at least once, in the order of its first checkout."""
    games = (checkouts.group_by("game", maintain_order=True)
             .agg(checkouts=pl.len(), first_name=pl.col("name").first(), outs="out", untils="until")
             .join(library.select("game", "copies"), on="game", how="left", maintain_order="left"))
    names, years, stretches, pcts = [], [], [], []
    for g in games.iter_rows(named=True):
        name, year = meta(g["game"])
        names.append(name or g["first_name"])
        years.append(year)
        stretches.append(all_out_stretches(g["outs"], g["untils"], g["copies"]))
        pcts.append(_all_out_pct(stretches[-1], g["copies"]))
    return games.select(
        "game", name=pl.Series(names), year=pl.Series(years, dtype=pl.Int64), copies="copies", checkouts="checkouts",
        all_out_pct=pl.Series(pcts, dtype=pl.Float64), hot=pl.col("game").is_in(list(HOT)), outs="outs", untils="untils",
        all_out_from=pl.Series([[a for a, _ in s] for s in stretches], dtype=pl.List(pl.Datetime("us"))),
        all_out_to=pl.Series([[b for _, b in s] for s in stretches], dtype=pl.List(pl.Datetime("us"))))


# ---------------------------------------------------------------- the data

def _library(checkouts):
    """The library's games and copies: the Nov 19 list, plus base games that joined it later.

    The Nov 19 list (bgg-viewer's) keeps only rows Tabletop.Events labels "Standalone". Its copy counts are the
    ones the con ran with: copies in today's list beyond them first went out after the library closed on Sunday.
    Games checked out but missing from it are either base games added after Nov 19 (or, like Cascadia, mislabeled
    as expansions), which are in the catalog, or expansions, which aren't. The base games are added, with their
    copies counted in library_full.json (the whole library, pulled from Tabletop.Events on Nov 27).
    """
    listed = pl.DataFrame([dict(game=str(g["bgg_id"]), name=g.get("name"), copies=g.get("copies")) for g in _json("library.json")["games"]])
    later = set(checkouts["game"]) - set(listed["game"])
    rows = [r for r in _json("library_full.json") if str(r.get("bgg_id")) in later and str(r.get("bgg_id")) in CAT]
    added = collections.Counter(str(r["bgg_id"]) for r in rows)
    names = {str(r["bgg_id"]): r.get("name") for r in rows}
    return pl.concat([listed, pl.DataFrame([dict(game=b, name=names[b], copies=n) for b, n in added.items()], schema=listed.schema)])


checkouts = _checkouts()
library = _library(checkouts)
checkouts = checkouts.filter(pl.col("game").is_in(library["game"]))  # expansions are left out
games = _games(checkouts, library)


def game_rows():
    """{BGG id: the game's row as a dict}, for code that works one game at a time."""
    return {g["game"]: g for g in games.iter_rows(named=True)}


Con = collections.namedtuple("Con", "checkouts games library")


def load():
    """The con's data as polars data frames: checkouts, games, and the Nov 19 library list."""
    return Con(checkouts, games, library)
