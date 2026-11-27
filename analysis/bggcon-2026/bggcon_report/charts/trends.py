"""How each game's availability moved over the con, one small chart per game. pipeline/build_trends.py writes the page.

Data    Games with a known copy count and at least MIN_CHECKOUTS checkouts, Wed-Sat.
Shown   The share of each hour when every copy was out; a look-back average of it, from Wednesday noon
        (before that the rise is just the library opening full); and that average's change each hour.
        The library line is all copies out, as a share of its own peak. It isn't used in the fit.
"""
import html
import re

import numpy as np

from bggcon_report.analysis.availability import all_out_steps
from bggcon_report.analysis.patterns import FITTED, HOURS, OBSERVED, by_hour, demand, library_out, night_gaps
from bggcon_report.readers.flat_files import game_rows

MIN_CHECKOUTS = 3
HALF_LIVES = [8, 6, 4, 2]  # recorded hours; the page's menu
DEFAULT_HALF_LIFE = 2  # 4 hours


# ---------------------------------------------------------------- drawing

W, H, D = 300, 74, 28  # chart width, height, and height of the rate-of-change strip
MAX_RATE = 20  # points an hour, at the strip's edge
BAR = W / len(HOURS)


def at(v):
    return H - 3 - (H - 16) * max(-.06, min(1.06, v))


def rate_at(v):
    return D / 2 - max(-MAX_RATE, min(MAX_RATE, v)) * (D - 4) / (2 * MAX_RATE)


def line(values, y):
    parts, pen = [], "M"
    for j, v in enumerate(values):
        if np.isfinite(v):
            parts.append(f"{pen}{(j + .5) * BAR:.1f},{y(v):.1f}")
        pen = "L" if np.isfinite(v) else "M"
    return "".join(parts)


def area(rates):
    """Between the rate of change and zero, one shape per stretch of recorded hours."""
    shapes, run = [], []
    for j, v in enumerate([*rates, np.nan]):
        if np.isfinite(v):
            run.append(((j + .5) * BAR, rate_at(v)))
        elif run:
            shapes.append(f"M{run[0][0]:.1f},{D / 2}" + "".join(f"L{x:.1f},{y:.1f}" for x, y in run) + f"L{run[-1][0]:.1f},{D / 2}Z")
            run = []
    return "".join(shapes)


def end_labels(library, fitted):
    """Names at the right: the two lines where they end, moved apart if they'd overlap, and the bars at their base."""
    last = lambda v: v[np.isfinite(v)][-1]
    labels = sorted([[at(last(library)), "lib", "library"], [at(last(fitted)), "tr", "demand"]])
    bars = H - 4
    labels[0][0] = max(labels[0][0], 12)
    labels[1][0] = min(max(labels[1][0], labels[0][0] + 11), bars - 11)
    labels[0][0] = min(labels[0][0], labels[1][0] - 11)
    return "".join(f'<text class="{c}" x="{W + 5}" y="{p + 3:.0f}">{t}</text>' for p, c, t in labels + [[bars, "hr", "all out"]])


def baseline():
    """A line at 0% for the recorded hours; closed and unrecorded hours are left empty."""
    return "".join(f'<rect class="base" x="{j * BAR:.1f}" width="{BAR + .1:.1f}" y="{at(0):.1f}" height="1"/>' for j, ok in enumerate(OBSERVED) if ok)


def svg(height, inner):
    return f'<svg viewBox="0 0 {W} {height}">{inner}</svg>'


def card(game, library, base, half_lives=HALF_LIVES):
    y = by_hour(all_out_steps(game))
    fits = [demand(y, h) for h in half_lives]
    start, mid = np.argmax(FITTED), D // 2
    gaps = night_gaps(y)
    bars = "".join(f'<rect class="hrs" x="{j * BAR:.1f}" width="{BAR:.1f}" y="{at(v):.1f}" height="{at(0) - at(v):.1f}"/>'
                   for j, v in enumerate(y) if np.isfinite(v) and v > 0)
    curves = "".join(f'<path class="ln tr v{i}" d="{line(np.where(OBSERVED, f, np.nan), at)}"/>' for i, (f, _) in enumerate(fits))
    rates = "".join(f'<path class="area v{i}" d="{area(r)}"/><path class="ln rt{" flat" if np.nanmax(abs(r)) < 1 else ""} v{i}" d="{line(r, rate_at)}"/>' for i, (_, r) in enumerate((f, np.where(OBSERVED, r, np.nan)) for f, r in fits))
    days = "".join(f'<text x="{max(0, d * 24) * BAR:.0f}" y="8">{n}</text>' for d, n in enumerate(("Wed", "Thu", "Fri", "Sat")))
    axis = f'<text x="-5" y="{at(1) + 3:.0f}" text-anchor="end">100%</text><text x="-5" y="{at(0) + 3:.0f}" text-anchor="end">0%</text>'
    names = "".join(f'<g class="v{i}">{end_labels(library, f)}</g>' for i, (f, _) in enumerate(fits))
    strip = (f'<text class="up" x="-5" y="{mid - 2}" text-anchor="end">rising</text><text class="dn" x="-5" y="{mid + 10}" text-anchor="end">cooling</text>')
    numbers = lambda f: ",".join(f"{f(v):.4f}" for v, _ in fits)
    name, share = html.escape(game["name"]), game["all_out_pct"] / 100  # Wed-Sun, as in the rankings
    return (f'<div class="tc" data-n="{name.lower()}" data-k="{game["copies"]}" data-c="{game["checkouts"]}" data-m="{share:.4f}" data-night="{min(gaps):.3f}" data-day="{-max(gaps):.3f}" data-t="{",".join(f"{v:.2f}" for v in fits[-1 if len(fits) == 1 else DEFAULT_HALF_LIFE][0][FITTED & OBSERVED])}"'
            f' data-nets="{numbers(lambda v: v[OBSERVED][-1] - v[start])}" data-amps="{numbers(lambda v: np.ptp(v[FITTED & OBSERVED]))}">'
            f'<b>{name}</b><span>{game["copies"]} cop{"y" if game["copies"] == 1 else "ies"} · {game["checkouts"]} checkouts · all out {share:.0%}</span>'
            + svg(H, base + bars + f'<path class="ln lib" d="{line(library, at)}"/>' + curves + days + f'<g class="tag axis">{axis}</g><g class="tag names">{names}</g>')
            + svg(D, f'<line class="zero" x2="{W}" y1="{mid}" y2="{mid}"/>{rates}<g class="tag axis">{strip}</g>') + "</div>")


def cards(ids, half_life):
    """Charts for these games, with one half-life, to place in the report."""
    library, base, by_id = library_out(), baseline(), game_rows()
    return re.sub(r' data-[a-z]+="[^"]*"', "", "".join(card(by_id[b], library, base, [half_life]) for b in ids))
