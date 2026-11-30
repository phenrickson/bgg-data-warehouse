// The ordinary charts, drawn with Observable Plot. Columns are numbered from 0: column i runs from i to i + 1.

// Raw SVG as a mark, for what Plot has no mark for.
const raw = (markup) => () => {
  const g = document.createElementNS('http://www.w3.org/2000/svg', 'g');
  g.innerHTML = markup;
  return g;
};

// Text along the bottom edge: [{ x, text }], with its baseline dy pixels below the chart.
const bottomText = (labels, dy, options = {}) =>
  Plot.text(labels, { x: 'x', text: 'text', frameAnchor: 'bottom', dy, ...options });

// Gridlines with their labels at the left.
const gridLines = (ticks, format) => [
  Plot.gridY(ticks, { stroke: 'var(--border)', strokeOpacity: 1 }),
  Plot.axisY(ticks, { tickSize: 0, tickPadding: 8, label: null, tickFormat: format }),
];

// Clock hours along the bottom of a chart with a column per hour.
const hourLabels = (H, narrow) => {
  const labels = H.map((h, i) => ({ x: i + 0.5, text: hr(h) }));
  return bottomText(
    labels.filter((_, i) => i % (narrow ? 4 : 2) === 0),
    22,
  );
};

// Draws a chart at the width it has, and again when that changes.
// heights: [narrow, wide]; y: [low, high]; n: how many columns (none: x is in pixels); tip(i): [title, rows] for a column.
// marks(size) gives the marks; size has narrow, width, height and column (a column's width in pixels).
function plot(el, { heights, left = 0, top = 8, bottom = 30, n, y, tip, highlightTop = top, marks }) {
  fit(el, (width) => {
    const narrow = width < 520,
      height = heights[narrow ? 0 : 1],
      highlight = tip ? [raw(hovs(left, n, width, highlightTop, height - bottom))] : [];
    const chart = Plot.plot({
      width,
      height,
      marginLeft: left,
      marginRight: 0,
      marginTop: top,
      marginBottom: bottom,
      className: 'pl',
      style: { background: 'none', overflow: 'visible' },
      x: n ? { domain: [0, n], axis: null } : { type: 'identity', axis: null },
      y: { domain: y, axis: null },
      color: { type: 'identity' },
      marks: [...highlight, ...marks({ narrow, width, height, column: (width - left) / n })],
    });
    el.replaceChildren(chart);
    if (tip) columns(el, left, n, width, height, tip);
  });
}

// Checkouts in each 15 minutes of library time.
function timeline(el, data) {
  const { bins, heights = [170, 210] } = Array.isArray(data) ? { bins: data } : data; // the bins alone, or {bins, heights}
  legend(el, [
    ['var(--lit)', 'Checkouts per 15 minutes'],
    [HATCH, 'Not observed'],
  ]);
  const left = 32,
    top = 8,
    bottom = 26,
    most = Math.ceil(Math.max(...bins.map((b) => b[1])) / 20) * 20;
  plot(el, {
    heights,
    left,
    top,
    bottom,
    y: [0, most],
    marks: ({ width, height }) => {
      const A = axis(left, width, 6),
        quarter = 15 * A.k,
        barWidth = quarter < 3 ? quarter + 0.2 : quarter - 0.7;
      const quarters = bins.flatMap(([t, n]) => {
        const s = A.seg.find((s) => t >= s.a && t < s.b);
        if (!s || !n) return [];
        const x1 = s.x + (t - s.a) * A.k;
        return [{ x1, x2: x1 + barWidth, n }];
      });
      const days = A.seg.map((s) => ({ x: s.x, text: DN[s.i] }));
      return [
        ...gridLines([0, most / 2, most], (v) => v),
        bottomText(days, 20, { textAnchor: 'start' }),
        Plot.rect(quarters, { x1: 'x1', x2: 'x2', y1: 0, y2: 'n', fill: 'var(--lit)' }),
        raw(hatch('ht-tl') + bars(A, CON.U, 'url(#ht-tl)', top, height - bottom - top)),
      ];
    },
  });
  el.onpointermove = (e) => {
    const box = el.firstChild.getBoundingClientRect(),
      x = e.clientX - box.left,
      A = axis(left, box.width, 6),
      s = A.seg.find((s) => x >= s.x && x < s.x + s.w);
    if (!s) return hide();
    const start = Math.floor((s.a + (x - s.x) / A.k) / 15) * 15,
      bin = bins.find((b) => b[0] === start),
      time = hr(Math.floor((start % 1440) / 60)).replace(' ', `:${String(start % 60).padStart(2, '0')} `),
      unseen = observed(start, start + 15) < 7.5;
    show(e, `${DN[s.i]} ${time}`, [unseen ? row('Not observed', '') : row('Checkouts', bin ? bin[1] : 0)]);
  };
  el.onpointerleave = hide;
}

// The timeline replayed on a loop: bars appear through the con while counters beside it run up.
// bins: [[start minute, checkouts, checkouts so far, games so far]]. Holds the whole con for a moment, then starts over.
function replay(el, { bins }) {
  const wrap = make('div', 'replay', el),
    chart = make('div', 'rc', wrap),
    side = make('div', 'rt', wrap);
  side.innerHTML =
    '<div><b data-n="c">0</b><span>checkouts</span></div><div><b data-n="g">0</b><span>different games</span></div><div class="when"></div><div class="gap">Not recorded</div>';
  const [checkouts, games] = side.querySelectorAll('b'),
    when = side.querySelector('.when');
  const left = 32,
    top = 8,
    bottom = 26,
    most = Math.ceil(Math.max(...bins.map((b) => b[1])) / 20) * 20;
  plot(chart, {
    heights: [170, 210],
    left,
    top,
    bottom,
    y: [0, most],
    marks: ({ width, height }) => {
      const A = axis(left, width, 6),
        quarter = 15 * A.k,
        barWidth = quarter < 3 ? quarter + 0.2 : quarter - 0.7;
      const quarters = bins.map(([t, n], i) => {
        const s = A.seg.find((s) => t >= s.a && t < s.b),
          x1 = s.x + (t - s.a) * A.k;
        return { i, x1, x2: x1 + barWidth, n };
      });
      const days = A.seg.map((s) => ({ x: s.x, text: DN[s.i] }));
      return [
        ...gridLines([0, most / 2, most], (v) => v),
        bottomText(days, 20, { textAnchor: 'start' }),
        Plot.rect(quarters, { x1: 'x1', x2: 'x2', y1: 0, y2: 'n', fill: 'var(--lit)', className: 'lit' }),
        raw(hatch('ht-rp') + bars(A, CON.U, 'url(#ht-rp)', top, height - bottom - top)),
      ];
    },
  });
  const stamp = (t) => `${DN[Math.floor(t / 1440)]} ${hr(Math.floor((t % 1440) / 60)).replace(' ', `:${String(t % 60).padStart(2, '0')} `)}`;
  // only what has happened so far: bars up to now, and the outage hatching up to now
  const frame = (k) => {
    const rects = chart.querySelectorAll('g.lit rect');
    rects.forEach((r, i) => (r.style.display = i <= k ? '' : 'none'));
    const now = rects[k] ? +rects[k].getAttribute('x') + +rects[k].getAttribute('width') : Infinity;
    chart.querySelectorAll('rect[fill="url(#ht-rp)"]').forEach((r) => {
      const x = +r.getAttribute('x'),
        full = +(r.dataset.w ??= r.getAttribute('width'));
      r.setAttribute('width', Math.max(0, Math.min(full, now - x)));
    });
    const [t, , c, g] = bins[k],
      down = CON.U.some(([a, b]) => t + 15 > a && t < b); // the recorder was down: the counts stand still
    checkouts.textContent = c.toLocaleString();
    games.textContent = g.toLocaleString();
    when.textContent = stamp(t + 15);
    side.classList.toggle('down', down);
  };
  if (matchMedia('(prefers-reduced-motion: reduce)').matches) return frame(bins.length - 1);
  const SECONDS = 14, // one pass through the con
    HOLD = 2.5; // the whole con, before starting over
  let start = null;
  const tick = (ts) => {
    if (start === null) start = ts;
    const s = (ts - start) / 1000;
    if (s > SECONDS + HOLD) start = ts;
    frame(Math.min(bins.length - 1, Math.floor((Math.min(s, SECONDS) / SECONDS) * bins.length)));
    requestAnimationFrame(tick);
  };
  requestAnimationFrame(tick);
}

// Bars: [[label, value, tooltip label]]
function barChart(el, { items, what, muted = 0, heights = [220, 260], left = 0, xLabel, yLabel }) {
  const data = items.map(([label, value], i) => ({ i, label, value, fill: i < muted ? 'var(--never)' : 'var(--lit)' })),
    labels = data.map((d) => ({ x: d.i + 0.5, text: d.label })),
    number = (d) => d.value.toLocaleString();
  plot(el, {
    heights,
    left,
    top: 22,
    bottom: xLabel ? 44 : 26,
    highlightTop: 0,
    n: items.length,
    y: [0, Math.max(...data.map((d) => d.value))],
    tip: (i) => [items[i][2], [row(what, number(data[i]))]],
    marks: () => [
      Plot.rect(data, { x1: (d) => d.i + 0.1, x2: (d) => d.i + 0.9, y1: 0, y2: 'value', rx: 3, fill: 'fill' }),
      Plot.text(data, { x: (d) => d.i + 0.5, y: 'value', text: number, lineAnchor: 'bottom', dy: -6, className: 'v' }),
      bottomText(labels, 18),
      xLabel ? bottomText([{ x: items.length / 2, text: xLabel }], 38, { fill: 'var(--muted)' }) : null,
      yLabel ? Plot.text([yLabel], { frameAnchor: 'top-right', dy: 12, text: (d) => d, textAnchor: 'end', fill: 'var(--muted)' }) : null,
      Plot.ruleY([0], { stroke: 'var(--border)' }),
    ],
  });
}

// Cumulative share of checkouts by share of library games, most checked out first. cum[i]: share for the top i + 1 percent.
function pareto(el, { cum, out, games, total, heights = [176, 196], yLabel = true }) {
  const data = [{ x: 0, y: 0 }, ...cum.map((y, i) => ({ x: i + 1, y }))],
    ticks = [0, 0.25, 0.5, 0.75, 1];
  plot(el, {
    heights,
    left: 40,
    bottom: 44,
    n: 100,
    y: [0, 1],
    tip: (i) => [
      `Top ${i + 1}% of games`,
      [
        row('Games', Math.round(((i + 1) * games) / 100).toLocaleString()),
        row('Checkouts', Math.round(cum[i] * total).toLocaleString()),
        row('Share of checkouts', pc(cum[i])),
      ],
    ],
    marks: () => [
      Plot.rect([0], { x1: out * 100, x2: 100, y1: 0, y2: 1, fill: 'var(--never)', fillOpacity: 0.25 }),
      ...gridLines(ticks, pc),
      Plot.areaY(data, { x: 'x', y: 'y', fill: 'var(--lit)', fillOpacity: 0.2 }),
      Plot.line(data, { x: 'x', y: 'y', stroke: 'var(--lit)', strokeWidth: 2 }),
      Plot.text([{ x: 100, y: 1 }], { x: 'x', y: 'y', text: () => `${pc(1 - out)} of games never checked out`, textAnchor: 'end', dx: -8, dy: 16, fill: 'var(--muted)' }), // top right, inside the grey, clear of the top-10% label
      Plot.dot([{ x: 10, y: cum[9] }], { x: 'x', y: 'y', r: 4, fill: 'var(--lit)' }),
      Plot.ruleX([10], { y1: 0, y2: cum[9], stroke: 'var(--lit)', strokeDasharray: '3 3' }),
      Plot.text([{ x: 10, y: 0 }], { x: 'x', y: 'y', text: () => `Top 10% of games: ${pc(cum[9])} of checkouts`, textAnchor: 'start', dx: 8, dy: -10, fill: 'var(--fg)' }),
      bottomText(ticks.slice(0, -1).map((t) => ({ x: t * 100, text: pc(t) })), 20),
      bottomText([{ x: 100, text: '100%' }], 20, { textAnchor: 'end' }), // inside the right edge
      bottomText([{ x: 50, text: 'Share of library games' }], 38, { fill: 'var(--muted)' }),
      ...(yLabel ? [Plot.text([{ x: 0, y: 1 }], { x: 'x', y: 'y', text: () => 'Share of checkouts', textAnchor: 'start', dx: 6, dy: 12, fill: 'var(--muted)' })] : []),
      Plot.ruleY([0], { stroke: 'var(--border)' }),
    ],
  });
}

// Share of games checked out, one bar per column of dots. rate: [games, checked out]
function share(el, { rate, names, ticks, what, max, heights = [210, 250] }) {
  const sum = (k) => rate.reduce((t, r) => t + r[k], 0),
    average = sum(1) / sum(0),
    data = rate.map(([all, out], i) => ({ i, all, out, value: out / all })),
    grid = Array.from({ length: Math.round(max / 0.2) + 1 }, (_, i) => i * 0.2);
  legend(el, [
    ['var(--lit)', 'Checked out at least once'],
    ['var(--fg)', `All games (${pc(average)})`, '2px dashed'],
  ]);
  plot(el, {
    heights,
    left: 40,
    bottom: 28,
    n: names.length,
    y: [0, max],
    tip: (i) => [
      `${what} ${names[i]}`,
      [
        row('Library games', data[i].all.toLocaleString()),
        row('Checked out', `${data[i].out.toLocaleString()} (${pc(data[i].value)})`),
      ],
    ],
    marks: ({ width, column }) => {
      const labels = ticks
        .filter(([, , keep]) => width >= 620 || keep)
        .map(([at, text]) => ({ x: Math.min(at, names.length - (text.length * 3.6) / column), text })); // inside the right edge
      return [
        ...gridLines(grid, pc),
        Plot.rect(data, {
          x1: (d) => d.i + 0.07,
          x2: (d) => d.i + 0.93,
          y1: 0,
          y2: 'value',
          rx: 2,
          fill: 'var(--lit)',
        }),
        Plot.ruleY([average], { stroke: 'var(--fg)', strokeWidth: 2, strokeDasharray: '5 4' }),
        bottomText(labels, 20),
      ];
    },
  });
}

// Value by clock hour: all days, each day, and the range chance alone would give.
function hourly(el, { S, ticks, percent, heights = [260, 320] }) {
  const format = percent ? pc : two,
    average = S.H.map((_, i) => ({ x: i + 0.5, value: S.m[i], low: S.band[0][i], high: S.band[1][i] })),
    byDay = S.days.flatMap((values, day) => values.map((v, i) => ({ x: i + 0.5, day, value: v ?? NaN })));
  legend(el, [
    ['var(--lit)', 'All days', '3px solid'],
    ['var(--day)', 'Each day', '1px solid'],
    ['var(--bandc)', 'Range from chance alone'],
  ]);
  plot(el, {
    heights,
    left: 40,
    n: S.H.length,
    y: [ticks[0], ticks.at(-1)],
    tip: (i) => [
      hr(S.H[i]),
      [
        row('Checkouts', S.n[i].toLocaleString()),
        row('All days', format(S.m[i])),
        ...S.days.map((d, k) => (d[i] == null ? '' : row(DN[k], format(d[i])))),
        row('Chance', `${format(S.band[0][i])} to ${format(S.band[1][i])}`),
      ],
    ],
    marks: ({ narrow }) => [
      Plot.areaY(average, { x: 'x', y1: 'low', y2: 'high', fill: 'var(--bandc)' }),
      ...gridLines(ticks, percent ? pc : (v) => v.toFixed(1)),
      hourLabels(S.H, narrow),
      Plot.lineY(byDay, { x: 'x', y: 'value', z: 'day', stroke: 'var(--day)', strokeWidth: 1 }),
      Plot.lineY(average, { x: 'x', y: 'value', stroke: 'var(--lit)', strokeWidth: 2.5 }),
      Plot.dot(average, { x: 'x', y: 'value', r: 4.5, fill: 'var(--lit)', stroke: 'var(--bg)', strokeWidth: 2 }),
    ],
  });
}

// Checkouts per clock hour, one line per day. days: Wed-Sun, null = closed or not recorded
// totals, if given: [[day, checkouts, name]] Wed-Sun, drawn as bars to the right of the lines, largest first.
function eachDay(el, { H, days, totals, heights = [260, 320] }) {
  const color = (day) => `var(--day-${day + 1})`,
    most = Math.ceil(Math.max(...days.flat()) / 100) * 100,
    ticks = Array.from({ length: most / 100 + 1 }, (_, i) => i * 100),
    data = days.map((values) => values.map((v, i) => ({ x: i + 0.5, value: v ?? NaN })));
  legend(
    el,
    days.map((_, day) => [color(day), DN[day], '3px solid']),
  );
  const tipRow = (day, v) => {
    const missing = day === 0 || day === 4 ? 'closed' : 'not recorded',
      dot = `<i style="display:inline-block;width:9px;height:9px;border-radius:50%;background:${color(day)};margin-right:6px"></i>`;
    return `<div><span>${dot}${DN[day]}</span><span>${v ?? missing}</span></div>`;
  };
  let lines = el;
  if (totals) {
    const pair = document.createElement('div'),
      bars = document.createElement('div');
    pair.className = 'pair';
    lines = document.createElement('div');
    pair.append(lines, bars);
    el.append(pair);
    dayTotals(bars, totals, color, heights);
  }
  plot(lines, {
    heights,
    left: 36,
    n: H.length,
    y: [0, most],
    tip: (i) => [hr(H[i]), days.map((values, day) => tipRow(day, values[i]))],
    marks: ({ narrow }) => [
      ...gridLines(ticks, (v) => v),
      hourLabels(H, narrow),
      ...data.flatMap((points, day) => [
        Plot.lineY(points, { x: 'x', y: 'value', stroke: color(day), strokeWidth: 2.25, strokeLinecap: 'round' }),
        Plot.dot(points, { x: 'x', y: 'value', r: narrow ? 2 : 3, fill: color(day), stroke: 'none' }),
      ]),
    ],
  });
}

// Each day's checkouts as horizontal bars, largest at the top, beside eachDay's lines and the same height.
function dayTotals(el, totals, color, heights = [200, 320]) {
  const data = totals.map(([label, value], day) => ({ label, value, day })).sort((a, b) => b.value - a.value),
    most = Math.max(...data.map((d) => d.value));
  fit(el, (width) => {
    const narrow = el.parentElement.clientWidth < 520;
    el.replaceChildren(
      Plot.plot({
        width,
        height: heights[narrow ? 0 : 1],
        marginLeft: 40,
        marginRight: 0,
        marginTop: 8,
        marginBottom: narrow ? 8 : 30,
        className: 'pl',
        style: { background: 'none', overflow: 'visible' },
        x: { domain: [0, most * 1.5], axis: null },
        y: { domain: data.map((d) => d.label), padding: 0.25, label: null, tickSize: 0, tickPadding: 8 },
        marks: [
          Plot.barX(data, { y: 'label', x: 'value', fill: (d) => color(d.day), rx: 3 }),
          Plot.text(data, { y: 'label', x: 'value', text: (d) => d.value.toLocaleString(), textAnchor: 'start', dx: 6, className: 'v' }),
        ],
      }),
    );
  });
}

// Average checkouts per clock hour, as bars on eachDay's frame: same height, hour columns, labels and scale.
// avg: per hour (null if never recorded); days: how many days each average covers; top: eachDay's highest hour.
function hourBars(el, { H, avg, days, top }) {
  const most = Math.ceil(top / 100) * 100,
    ticks = Array.from({ length: most / 100 + 1 }, (_, i) => i * 100),
    data = avg.map((v, i) => ({ i, v })).filter((d) => d.v != null);
  plot(el, {
    heights: [260, 320],
    left: 36,
    n: H.length,
    y: [0, most],
    tip: (i) => [hr(H[i]), avg[i] == null ? [row('Not recorded', '')] : [row('Average checkouts', avg[i]), row('Days', days[i])]],
    marks: ({ narrow }) => [
      ...gridLines(ticks, (v) => v),
      hourLabels(H, narrow),
      Plot.rect(data, { x1: (d) => d.i + 0.15, x2: (d) => d.i + 0.85, y1: 0, y2: 'v', rx: 3, fill: 'var(--lit)' }),
      Plot.text(data, { x: (d) => d.i + 0.5, y: 'v', text: 'v', lineAnchor: 'bottom', dy: -5, className: 'v', fontSize: narrow ? 10 : 12 }),
    ],
  });
}

// Stacked shares by hour. mix: one array of shares per hour, in band order
function stack(el, { H, n, mix, names }) {
  // the map's complexity scale
  const colors = names.map((_, i) => {
    const u = (i / (names.length - 1)) * 2;
    return u <= 1
      ? `color-mix(in oklab,var(--w1) ${100 * u}%,var(--w0))`
      : `color-mix(in oklab,var(--w2) ${100 * (u - 1)}%,var(--w1))`;
  });
  const data = mix.flatMap((shares, i) => {
    let from = 0;
    return shares.map((v, j) => ({ i, y1: from, y2: (from += v), fill: colors[j] }));
  });
  legend(
    el,
    names.map((name, i) => [colors[i], name]),
  );
  const inset = { insetTop: 1, insetBottom: 1 };
  plot(el, {
    heights: [260, 320],
    left: 44,
    n: H.length,
    y: [0, 1],
    tip: (i) => [
      hr(H[i]),
      [row('Checkouts', n[i].toLocaleString()), ...mix[i].map((v, j) => row(names[j], pc(v))).reverse()],
    ],
    marks: ({ narrow }) => [
      ...gridLines([0, 0.25, 0.5, 0.75, 1], pc),
      hourLabels(H, narrow),
      Plot.rect(data, { x1: (d) => d.i + 0.05, x2: (d) => d.i + 0.95, y1: 'y1', y2: 'y2', fill: 'fill', ...inset }),
    ],
  });
}

// Each game's demand early in the con against late, a panel per group, stacked. groups: [[title, [[id, name, early, late], ...]], ...]
// Shares, so 0 to 1 on y. Names sit by the right-hand ends, pushed apart where they'd overlap.
function slopes(el, { groups, heights = [190, 190] }) {
  const apart = (ys, top, bottom) => {
    // ys in drawing order -> the same, at least 15px apart, kept inside top..bottom
    const o = ys.map((y, i) => ({ i, y })).sort((a, b) => a.y - b.y);
    for (let k = 1; k < o.length; k++) o[k].y = Math.max(o[k].y, o[k - 1].y + 15);
    const over = Math.max(0, o.at(-1).y - bottom);
    o.forEach((e) => (e.y = Math.max(top, e.y - over)));
    return Object.fromEntries(o.map((e) => [e.i, e.y]));
  };
  groups.forEach(([title, rows], gi) => {
    const p = make('div', '', el),
      color = gi === 0 ? 'var(--w2)' : 'var(--w0)';
    if (gi) p.style.marginTop = '14px';
    fit(p, (w) => {
      const H = heights[w < 520 ? 0 : 1],
        T = 40,
        B = 8,
        x0 = 44,
        x1 = Math.round(Math.min(w * 0.4, 240)),
        y = (v) => T + (1 - v) * (H - T - B),
        left = apart(rows.map((r) => y(r[2])), T, H - B),
        right = apart(rows.map((r) => y(r[3])), T, H - B);
      let o =
        `<text x="0" y="14" style="fill:${color};font-weight:600;font-size:14px">${esc(title)}</text>` +
        `<text x="${x0}" y="32" text-anchor="middle">Wed–Thu</text><text x="${x1}" y="32" text-anchor="middle">Fri–Sat</text>` +
        [x0, x1].map((x) => `<line x1="${x}" x2="${x}" y1="${T}" y2="${H - B}" stroke="var(--border)"/>`).join('');
      rows.forEach(([, name, a, b], i) => {
        o +=
          `<line x1="${x0}" y1="${y(a)}" x2="${x1}" y2="${y(b)}" stroke="${color}" stroke-width="2"/>` +
          `<circle cx="${x0}" cy="${y(a)}" r="3.5" fill="${color}"/><circle cx="${x1}" cy="${y(b)}" r="3.5" fill="${color}"/>` +
          `<text x="${x0 - 8}" y="${left[i] + 4}" text-anchor="end">${pc(a)}</text>` +
          `<text x="${x1 + 8}" y="${right[i] + 4}">${pc(b)}</text>` +
          `<text class="nm" x="${x1 + 48}" y="${right[i] + 4}">${esc(name)}</text>`;
      });
      p.innerHTML = svg(w, H, o);
    });
  });
}
