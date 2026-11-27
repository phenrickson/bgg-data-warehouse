"""When was every copy of a game out? The one place this is worked out for the report's charts.

Times are minutes since Wednesday midnight, Chicago. "Open" is library hours; "observed" is open
hours with the recorder running (the Thursday outage and a few short gaps are left out).
A game with no copy count (not in the Nov 19 library list) has no availability.
A game is a row of flat_files.games, as a dict. The all-out stretches are worked out there, in all_out_stretches.
"""
import numpy as np
import polars as pl

from bggcon_report.readers.flat_files import OPEN, UNK, W, cd

START = cd(18, 0)


def minute(t):
    return (t - START).total_seconds() / 60


def spans(pairs):
    return [[round(minute(a), 1), round(minute(b), 1)] for a, b in pairs]


OPEN_SPANS, GAP_SPANS, OBSERVED_SPANS = spans(OPEN), spans(UNK), spans(W)
OBSERVED_MINUTES = sum(b - a for a, b in OBSERVED_SPANS)


def loans(game):
    """[out, back] for each checkout; a copy never returned counts as out to the end of recording."""
    return spans(zip(game["outs"], game["untils"]))


def all_out(game):
    """[from, to] for each stretch when every copy was out."""
    return spans(zip(game["all_out_from"], game["all_out_to"]))


def table(games):
    """One row per checked-out game, most in demand first, in the short keys the chart code reads.

    p = % of observed open time with every copy out.
    """
    order = games.sort(pl.col("all_out_pct").fill_null(-1), "checkouts", "name", descending=[True, True, False], maintain_order=True)
    return [dict(b=g["game"], n=g["name"], y=g["year"], k=g["copies"], c=g["checkouts"], p=None if g["all_out_pct"] is None else round(g["all_out_pct"], 3),
                 hot=g["hot"], iv=loans(g), ao=all_out(g)) for g in order.iter_rows(named=True)]


# 10-minute steps of observed open time, marked by their midpoints
STEPS = np.array([x + 5 for a, b in ((minute(a), minute(b)) for a, b in W) for x in np.arange(a, b - 10 + 1e-9, 10)])
STEP_DAY = (STEPS // 1440).astype(int)  # 0 = Wednesday
STEP_HOUR = STEPS % 1440 / 60


def all_out_steps(game):
    """For each step, 1 if every copy was out."""
    out = np.sort([minute(t) for t in game["outs"]])
    back = np.sort([minute(t) for t in game["untils"]])
    copies_out = np.searchsorted(out, STEPS, "right") - np.searchsorted(back, STEPS, "right")
    return (copies_out >= game["copies"]).astype(float)
