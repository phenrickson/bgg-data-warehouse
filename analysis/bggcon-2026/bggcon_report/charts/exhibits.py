"""Exhibits for report.qmd. Drawing only: each takes finished numbers and returns HTML to place in the text."""
import itertools
import json

from IPython.display import HTML

from bggcon_report.analysis.availability import GAP_SPANS, OBSERVED_SPANS, OPEN_SPANS
from bggcon_report.paths import ASSETS, DATA

_ids = itertools.count(1)
_read = lambda f: (ASSETS / f).read_text(encoding="utf-8")
_json = lambda d: json.dumps(d, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")


# The chart code, in load order; one closure, so the files share names.
_CODE = ["base.js", "plots.js", "games.js", "dots.js"]
_LIBRARIES = ["d3-7.9.0.min.js", "plot-0.6.17.min.js"]  # Observable Plot, and D3, which it needs
_EXPORTS = "data, seg, fit, cell, show, hide, row, timeline, replay, games, lookup, barChart, dots, share, hourly, facets, gameTable, dumbbell, trends, eachDay, hourBars, stack, pareto"


def _code():
    return "const R = (() => {" + "".join(_read("js/" + f) for f in _CODE) + "return {" + _EXPORTS + "};})();"


def _library(f):
    """A library as a script. Quarto's page has require.js, which would take it instead of letting it load, so define is hidden."""
    return "<script>(function(define){" + _read("vendor/" + f) + "\n}).call(window);</script>"


def setup(games):
    """Shared chart code, the tooltip, and every game's checkouts; call once, at the top of the report."""
    game_map.loaded = False
    con = dict(O=OPEN_SPANS, U=GAP_SPANS, W=OBSERVED_SPANS)
    libraries = "".join(_library(f) for f in _LIBRARIES)
    return HTML(f'<div id="rtip"></div>{libraries}<script>\n{_code()}\nR.data({_json(con)},{_json(games)});</script>')


def exhibit(kind, data, title, subtitle="", note=""):
    """One chart: title, subtitle, chart, note. kind is the chart's function in js/; the functions below call this.

    With no title or subtitle, the chart has no caption.
    """
    i = f"x{next(_ids)}"
    src = f'<div class="src">{note}</div>' if note else ""
    caption = f"<figcaption><b>{title}</b><span>{subtitle}</span></figcaption>" if title or subtitle else ""
    return HTML(f'<figure>{caption}<div class="plot" id="{i}"></div>{src}</figure>'
                f'<script>R.{kind}(document.getElementById("{i}"),{_json(data)});</script>')


# ---------------------------------------------------------------- one function per chart

def timeline(counts, *, title="", subtitle="", note="", heights=None, fill=False):
    """Checkouts over the con. counts: descriptive.timeline(). heights: [narrow, wide] in pixels.
    fill: as tall as the box it sits in; heights when the page flows."""
    options = (dict(heights=heights) if heights else {}) | (dict(fill=True) if fill else {})
    return exhibit("timeline", dict(bins=counts) | options if options else counts, title, subtitle, note)


def replay(totals, *, title="", subtitle="", note=""):
    """The timeline drawing itself on a loop, with running counts beside it. totals: descriptive.running_totals()."""
    return exhibit("replay", dict(bins=totals), title, subtitle, note)


def bar_chart(items, *, what, title="", subtitle="", note="", muted=None, heights=None, left=None, x_label=None, y_label=None):
    """One bar per item. items: [[label, value, tooltip name], ...]. what names the value; muted greys out that many bars from the left.
    heights: [narrow, wide] in pixels, if not the default. left: pixels kept clear at the left, to line up with a chart below. x_label, y_label: axis names."""
    options = (dict(muted=muted) if muted else {}) | (dict(heights=heights) if heights else {}) | (dict(left=left) if left else {}) | (dict(xLabel=x_label) if x_label else {}) | (dict(yLabel=y_label) if y_label else {})
    return exhibit("barChart", dict(items=items, what=what) | options, title, subtitle, note)



def pareto(shares, *, title="", subtitle="", note="", heights=None, fill=False, y_label=True):
    """Cumulative share of checkouts against share of library games, most checked out first. shares: descriptive.pareto().
    heights: [narrow, wide] in pixels. fill: as tall as the box it sits in. y_label=False drops the "Share of checkouts" label."""
    options = (dict(heights=heights) if heights else {}) | (dict(fill=True) if fill else {}) | ({} if y_label else dict(yLabel=False))
    return exhibit("pareto", shares | options, title, subtitle, note)

def hour_bars(averages, *, title, subtitle="", note=""):
    """Average checkouts per clock hour, drawn on each_day's frame so the two line up. averages: descriptive.average_by_hour()."""
    return exhibit("hourBars", averages, title, subtitle, note)


def each_day(counts, *, totals=None, title, subtitle="", note="", heights=None):
    """Checkouts per hour, one line per day. counts: descriptive.by_hour_each_day().
    totals: descriptive.by_day(), drawn as bars beside the lines.
    """
    return exhibit("eachDay", counts | (dict(totals=totals) if totals else {}) | (dict(heights=heights) if heights else {}), title, subtitle, note)


def facets(views, *, title, subtitle="", note="", fill=False):
    """Top-game bars, one panel per group, with a toggle between views. views: {toggle label: descriptive.top_games()}.
    fill: show only the whole rows that fit the space the chart sits in, in place of scrolling."""
    return exhibit("facets", dict(views=[[label, panels | (dict(fillCell=True) if fill else {})] for label, panels in views.items()]), title, subtitle, note)


def game_list(views, *, title, subtitle="", note="", sort=False, search=False, height=None, fill=False):
    """A list of games with a tab per view. views: {tab name: [game id, ...]}. height: pixels before the list scrolls.
    fill: the whole rows that fit the space it sits in; height when the page flows."""
    options = (dict(sort=True) if sort else {}) | (dict(search=True) if search else {}) | (dict(height=height) if height else {}) | (dict(fill=True) if fill else {})
    return exhibit("games", options | dict(views=[[name, ids] for name, ids in views.items()]), title, subtitle, note)


def game_table(ids, *, title, subtitle="", note="", sort="checkouts"):
    """A sortable table of games: copies, checkouts and share of the con unavailable. ids: the games to list.
    sort: the column it opens sorted by, "checkouts" or "demand".
    """
    return exhibit("gameTable", dict(ids=ids, sort=dict(checkouts="c", demand="p")[sort]), title, subtitle, note)


def dumbbell(panels, *, title, subtitle="", note=""):
    """Each game's rank by checkouts and by share of the con all out, joined by a line. panels: descriptive.rank_gap()."""
    return exhibit("dumbbell", panels, title, subtitle, note)


def dots(games, *, names, ticks, what, title, subtitle="", note="", heights=None, fill=False, x_label=None):
    """Every library game as a dot, in columns. games, names: from descriptive.by_year() or by_complexity(). heights: [narrow, wide], the most pixels.
    fill: as tall as the box it sits in, axis at the bottom. x_label: a name under the axis."""
    options = (dict(heights=heights) if heights else {}) | (dict(fill=True) if fill else {}) | (dict(xLabel=x_label) if x_label else {})
    return exhibit("dots", dict(games=games, names=names, ticks=ticks, what=what) | options, title, subtitle, note)


def share(rate, *, names, ticks, what, top, title="", subtitle="", note="", heights=None):
    """Share of library games checked out, per column. top is the axis maximum."""
    return exhibit("share", dict(rate=rate, names=names, ticks=ticks, what=what, max=top) | (dict(heights=heights) if heights else {}), title, subtitle, note)


def lookup(game, *, title="", subtitle="", note="", search=True):
    """One game's availability. game: the BGG id shown (first, with search).
    search=False shows just that game, with no search box.
    """
    return exhibit("lookup", dict(game=game, search=search), title, subtitle, note)


def hourly(summary, *, ticks, title, subtitle="", note="", percent=False, heights=None, fill=False):
    """Averages by hour, with the range chance would give. summary: complexity_by_hour.summary(). heights: [narrow, wide] in pixels.
    fill: as tall as the box it sits in; heights when the page flows."""
    options = (dict(percent=True) if percent else {}) | (dict(heights=heights) if heights else {}) | (dict(fill=True) if fill else {})
    return exhibit("hourly", dict(S=summary, ticks=ticks) | options, title, subtitle, note)


def stack(summary, mix, *, names, title, subtitle="", note=""):
    """Each hour's checkouts split into categories. summary: complexity_by_hour.summary(); mix: descriptive.complexity_mix()."""
    return exhibit("stack", dict(H=summary["H"], n=summary["n"], mix=mix, names=names), title, subtitle, note)


def demand_trends(views, *, strip, title, subtitle="", note=""):
    """Demand charts with a tab per group. views: {tab name: cards HTML from trends.cards()}; strip: trends.D."""
    return exhibit("trends", dict(views=[[name, cards] for name, cards in views.items()], strip=strip), title, subtitle, note)


def game_map(title, subtitle="", note="", still=False, color="weight", top=None, scatter=False, height=None, fill=False):
    """The map: with playback, or still=True for the whole con at once, colored by weight, category or unavailable (in demand).
    top is the share of the con, with every copy out, that gets the hottest in-demand color (default: about half).
    scatter puts complexity on x and average rating on y in place of the map.

    fill: the map takes the height left in the space it sits in; height (or the default) when the page flows.

    Needs build_playback.py to have run (it writes playback.json).
    """
    i = f"x{next(_ids)}"
    opts = _json(dict(still=still or scatter, color=color, scatter=scatter) | (dict(top=top) if top else {}) | (dict(height=height) if height else {}) | (dict(fill=True) if fill else {}))
    src = f'<div class="src">{note}</div>' if note else ""
    data = (DATA / "playback.json").read_text(encoding="utf-8")
    load = "" if getattr(game_map, "loaded", False) else "const MAPDATA=" + data + ";" + _read("js/map.js")
    game_map.loaded = True  # the data and code go in the page once
    return HTML(f'<figure id="{i}"><figcaption><b>{title}</b><span>{subtitle}</span></figcaption>{_read("report_map.html")}{src}</figure>'
                f'<script>{load}R.map(document.querySelector("#{i} .cmap"),MAPDATA,{opts});</script>')


def numbers(items):
    """Summary numbers on one line: [[number, label], ...]"""
    return HTML('<div class="sums">' + "".join(f"<span><b>{n}</b>{t}</span>" for n, t in items) + "</div>")
