"""Numbers for the report's descriptive charts: counts, rankings and shares. The statistical tests are in
complexity_by_hour.py and patterns.py.

Each function takes the data it uses, from flat_files.load(): the checkouts, games and library data frames,
or the table from games_table(). Game names, years and complexity are looked up in the catalog.
"""
import numpy as np
import polars as pl

from bggcon_report.analysis import complexity_by_hour as hours
from bggcon_report.analysis.availability import OBSERVED_SPANS, OPEN_SPANS, START, table
from bggcon_report.analysis.game_types import TYPES, is_type
from bggcon_report.readers.flat_files import meta

CHICAGO = pl.col("out") - pl.duration(hours=6)  # when each checkout went out, Chicago time

# The complexity categories every chart uses: name, from, up to (not including)
COMPLEXITY_BANDS = [("Under 1.5", 0, 1.5), ("1.5–2", 1.5, 2), ("2–2.5", 2, 2.5), ("2.5–3", 2.5, 3), ("3–3.5", 3, 3.5), ("3.5 and up", 3.5, 9)]
COMPLEXITY_NAMES = [name for name, _, _ in COMPLEXITY_BANDS]
COMPLEXITY_EDGES = [0] + [b for _, _, b in COMPLEXITY_BANDS]

# The groups top_games(by="year") shows: name, first year, last year
YEAR_GROUPS = [(str(y), y, y) for y in range(2026, 2021, -1)] + [("2010–21", 2010, 2021), ("2000s", 2000, 2009), ("1990s", 1990, 1999)]


def games_table(games):
    """Every checked-out game, most in demand first: the rows the chart code reads."""
    return table(games)


def timeline(checkouts):
    """[start minute, checkouts] for each 15 minutes of library time."""
    quarter = (pl.col("out") - START).dt.total_microseconds() // 900_000_000 * 15  # minutes since Wed midnight, to the quarter hour
    n = dict(checkouts.group_by(quarter.alias("quarter")).len().iter_rows())
    return [[t, n.get(t, 0)] for a, b in OPEN_SPANS for t in range(int(a), int(b), 15)]


def running_totals(checkouts):
    """[start minute, checkouts in those 15 minutes, checkouts so far, different games so far] for each 15 minutes of library time."""
    out = np.sort(((checkouts["out"] - START).dt.total_microseconds() / 60e6).to_numpy())
    first = np.sort(((checkouts.group_by("game").agg(pl.col("out").min())["out"] - START).dt.total_microseconds() / 60e6).to_numpy())
    return [[t, n, int(np.searchsorted(out, t + 15)), int(np.searchsorted(first, t + 15))] for t, n in timeline(checkouts)]


def busiest_hour(checkouts):
    """The clock hour with the most checkouts: (day, hour, checkouts)."""
    day, hour, n = (checkouts.group_by(day=CHICAGO.dt.strftime("%a"), hour=CHICAGO.dt.hour(), maintain_order=True).len()
                    .sort("len", descending=True, maintain_order=True).row(0))
    return day, f"{hour % 12 or 12} {'AM' if hour < 12 else 'PM'}", n


def by_day(checkouts):
    """Checkouts each day, Wed-Sun, as bars."""
    n = dict(checkouts.group_by(day=CHICAGO.dt.strftime("%a")).len().iter_rows())
    names = dict(Wed="Wednesday", Thu="Thursday", Fri="Friday", Sat="Saturday", Sun="Sunday")
    assert set(n) == set(names)
    return [[d, n[d], name] for d, name in names.items()]


def by_hour_each_day(checkouts):
    """Checkouts per clock hour, Wed-Sun. None when the library was closed or under half the hour was recorded
    (Thursday 2-9 PM, Saturday 1 PM).
    """
    n = {(d, h): c for d, h, c in checkouts.group_by(day=CHICAGO.dt.day(), hour=CHICAGO.dt.hour()).len().iter_rows()}

    def hour(d, h):
        start = (d - 18) * 1440 + h * 60
        recorded = sum(max(0, min(start + 60, b) - max(start, a)) for a, b in OBSERVED_SPANS)
        return n.get((d, h), 0) if recorded >= 30 else None

    return dict(H=list(range(8, 24)), days=[[hour(d, h) for h in range(8, 24)] for d in range(18, 23)])


def average_by_hour(checkouts):
    """Average checkouts in each clock hour, Wednesday to Saturday, over the days that hour was open and recorded.

    Sunday is left out: the library closed at 1 PM and checkouts wound down all morning.

    On the same hours and scale as by_hour_each_day (top: its highest hour), so the two charts line up.
    """
    each_day = by_hour_each_day(checkouts)
    wed_to_sat = each_day["days"][:4]
    recorded = [[day[i] for day in wed_to_sat if day[i] is not None] for i in range(len(each_day["H"]))]
    return dict(H=each_day["H"], avg=[round(sum(v) / len(v)) if v else None for v in recorded], days=[len(v) for v in recorded],
                top=max(v for day in each_day["days"] for v in day if v is not None))


def ranked(table, hot=None, year=None, years=None, checkouts=None):
    """Ids of checked-out games, most in demand first; games with no known copy count go last.

    Keep only games on (hot=True) or off (hot=False) the Hot Games list, published in one year,
    published in a range of years=(first, last), or checked out exactly this many times.
    """
    def keep(g):
        return ((hot is None or g["hot"] == hot) and (year is None or g["y"] == year)
                and (years is None or bool(g["y"]) and years[0] <= g["y"] <= years[1])
                and (checkouts is None or g["c"] == checkouts))

    return [g["b"] for g in table if keep(g)]


# ---- top games, overall and by group

def top(table, measure, keep=lambda g: True, n=10):
    """Ids of the n games highest on a measure: "c" checkouts, or "p" share of the con with every copy out."""
    games = [g for g in table if keep(g) and (measure == "c" or g["p"])]
    other = "p" if measure == "c" else "c"
    return [g["b"] for g in sorted(games, key=lambda g: (-g[measure], -(g[other] or 0), g["n"]))[:n]]


def groups(by):
    """{group name: test for whether a table row is in it}, for by = "type", "year" or "complexity".

    A game of two types is in both.
    """
    if by == "type":
        return {name: (lambda g, name=name: is_type(g["b"], name)) for name in TYPES}
    if by == "year":
        return {name: (lambda g, a=a, b=b: bool(g["y"]) and a <= g["y"] <= b) for name, a, b in YEAR_GROUPS}
    if by == "complexity":
        return {name: (lambda g, a=a, b=b: a <= hours.complexity(g["b"]) < b) for name, a, b in COMPLEXITY_BANDS}
    raise ValueError(f"no grouping {by!r}")


MEASURES = {"checkouts": "c", "all_out": "p"}  # the chart code's names for them


def top_games(table, measure, by=None, n=10):
    """The n top games on a measure, for charts.facets: a panel per group, or one panel of everything.

    measure: "checkouts", or "all_out" (share of the con with every copy out). by: "type", "year" or "complexity".
    """
    measure = MEASURES[measure]
    panels = [[name, top(table, measure, keep, n)] for name, keep in groups(by).items()] if by else [["", top(table, measure, n=n)]]
    return dict(by=measure, panels=panels)


def rank_gap(table, n=25):
    """Games in the top n on checkouts or on share of the con all out, split by which they ranked higher on.

    Each row is [game id, rank by checkouts, rank by all out]. Ranks are among games with a known copy count,
    ordered as in the top-games charts. Each panel has the biggest gap first.
    """
    known = [g for g in table if g["p"] is not None]
    by_checkouts = sorted(known, key=lambda g: (-g["c"], -g["p"], g["n"]))
    by_all_out = sorted(known, key=lambda g: (-g["p"], -g["c"], g["n"]))
    rank_c = {g["b"]: i + 1 for i, g in enumerate(by_checkouts)}
    rank_p = {g["b"]: i + 1 for i, g in enumerate(by_all_out)}
    shown = {g["b"] for g in by_checkouts[:n] + by_all_out[:n]}
    rows = sorted(([b, rank_c[b], rank_p[b]] for b in shown), key=lambda r: (-abs(r[1] - r[2]), min(r[1], r[2])))
    return dict(panels=[["Checked out a lot, but usually available", [r for r in rows if r[1] < r[2]]],
                        ["Fewer checkouts, but often unavailable", [r for r in rows if r[2] < r[1]]]])


def checkouts_per_game(games, library):
    """Library games never checked out, then games checked out once, twice, ... 10 or more times."""
    n = dict(games.group_by(pl.col("checkouts").clip(upper_bound=10)).len().iter_rows())
    never = library.filter(~pl.col("game").is_in(games["game"])).height
    return [["0", never, "Never checked out"]] + [[str(i) if i < 10 else "10+", n.get(i, 0), f"Checked out {'once' if i == 1 else f'{i} times' if i < 10 else '10 or more times'}"] for i in range(1, 11)]



def pareto(games, library):
    """Share of all checkouts taken by the top 1%, 2%, ... 100% of library games, most checked out first.

    Games never checked out are in the count, at the end. Returns dict(cum=[share at 1%, ..., 100%], out=share checked out, games=library games, total=checkouts).
    """
    counts = games["checkouts"].sort(descending=True).to_list()
    total, n = sum(counts), library.height
    running = [0]
    for c in counts:
        running.append(running[-1] + c)
    at = lambda k: running[min(round(k * n / 100), len(counts))] / total
    return dict(cum=[at(k) for k in range(1, 101)], out=len(counts) / n, games=n, total=total)

def dots_and_share(games, library, column_of, value_of, names):
    """Every library game as [name, value, checkouts, column, demand], and [games, checked out] for each column.

    demand: % of the con with every copy out, rounded to 0.1; 0 if never checked out.
    """
    counts = dict(games.select("game", "checkouts").iter_rows())
    demand = {b: round(p, 1) for b, p in games.select("game", "all_out_pct").iter_rows() if p is not None}
    dots = [[meta(b)[0] or name, value_of(b), counts.get(b, 0), column_of(b), demand.get(b, 0)] for b, name in library.select("game", "name").iter_rows() if column_of(b) is not None]
    rate = [[sum(d[3] == i for d in dots), sum(d[3] == i and d[2] > 0 for d in dots)] for i in range(len(names))]
    return dots, rate


COMPLEXITY_TICKS = [[i + .5, name.replace("Under ", "<").replace(" and up", "+"), True] for i, name in enumerate(COMPLEXITY_NAMES)]


def by_complexity(games, library):
    col = lambda b: None if np.isnan(hours.complexity(b)) else int(np.digitize(hours.complexity(b), COMPLEXITY_EDGES[1:-1]))
    return dots_and_share(games, library, col, lambda b: f"{hours.complexity(b):.2f}", COMPLEXITY_NAMES)


# By year: before 2015 single years have too few library games, so they're grouped; from 2015 each has 200+
BUCKETS = [(-9999, 1989, "<1990"), (1990, 1999, "1990s"), (2000, 2004, "2000–04"), (2005, 2009, "2005–09"), (2010, 2014, "2010–14")]
BUCKETS += [(y, y, str(y)) for y in range(2015, 2026)] + [(2026, 9999, "2026+")]
YEAR_NAMES = [n for _, _, n in BUCKETS]
YEAR_TICKS = [[i + .5, n if len(n) < 7 else n[2:], n in ("1990s", "2015", "2020", "2026+")] for i, n in enumerate(YEAR_NAMES)]


def by_year(games, library):
    col = lambda b: next(i for i, (a, z, _) in enumerate(BUCKETS) if a <= meta(b)[1] <= z) if meta(b)[1] else None
    return dots_and_share(games, library, col, lambda b: str(meta(b)[1]), YEAR_NAMES)


def complexity_mix(c):
    """Share of each hour's checkouts in each complexity category."""
    return [(np.histogram(c.value[c.hour == h], COMPLEXITY_EDGES)[0] / (c.hour == h).sum()).round(4).tolist() for h in hours.HOURS]
