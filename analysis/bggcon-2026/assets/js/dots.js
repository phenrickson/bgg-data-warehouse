// Every library game as a dot, in columns filled from the bottom, largest first, with a toggle between
// checkouts (blue) and demand (orange, the share of the con with every copy out).
// Sized like the map: area is the measure to the power 0.7.
// games: [name, value, checkouts, column, demand]; ticks: [[position in columns, label, show when narrow]]
// heights: [narrow, wide], the most pixels the chart may take, like the other charts; the dots shrink until they fit.
// fill: as tall as the box it sits in, axis at the bottom (see room); heights when the page flows. xLabel: a name under the axis.
function dots(el, { games: G, names, ticks, what, heights = [260, 320], fill = false, xLabel = '' }) {
  const B = (xLabel ? AXIS_BOTTOM_NAMED : AXIS_BOTTOM) + 2.5; // from the bottom of the chart to the bottom of the dots; the axis line is 2.5px below them
  const top = { c: Math.max(...GAMES.map((g) => g.c)), p: 100 },
    at = { c: 2, p: 4 },
    base = (n) => (n ? 6.4 * Math.sqrt((n / top[by]) ** 0.7) : 1.2),
    size = (g) => base(g[at[by]]),
    bar = document.createElement('div');
  bar.className = 'bar';
  el.before(bar);
  let by = 'c';
  seg(
    bar,
    'Size by',
    [
      ['c', 'Checkouts'],
      ['p', 'Demand'],
    ],
    by,
    (v) => {
      by = v;
      sort();
      key();
      layout();
    },
  );
  const lg = legend(el, []),
    key = () =>
      (lg.innerHTML =
        (by === 'c' ? [1, 5, 25, top.c] : [10, 25, 50, 100])
          .map(
            (n) =>
              `<span><i class="dot" style="background:var(${by === 'c' ? '--lit' : '--hot'});width:${2 * base(n)}px;height:${2 * base(n)}px"></i>${by === 'c' ? (n === 1 ? '1 checkout' : n) : n + '%'}</span>`,
          )
          .join('') +
        '<span><i class="dot" style="background:var(--never);width:4px;height:4px"></i>Never checked out</span>');
  key();
  const C = make('canvas', '', el),
    cols = Array.from({ length: names.length }, () => []);
  G.forEach((g) => cols[g[3]].push(g));
  const sort = () => cols.forEach((c) => c.sort((a, b) => b[at[by]] - a[at[by]] || b[2] - a[2]));
  sort();
  let P = [],
    w = 0,
    H = 0,
    f = 1;
  const draw = () => {
    const r = devicePixelRatio || 1,
      css = getComputedStyle(document.documentElement),
      v = (n) => css.getPropertyValue(n).trim();
    C.width = w * r;
    C.height = H * r;
    C.style.width = w + 'px';
    C.style.height = H + 'px';
    const x = C.getContext('2d');
    x.scale(r, r);
    for (const p of P) {
      x.fillStyle = v(p.g[2] ? (by === 'c' ? '--lit' : '--hot') : '--never');
      x.beginPath();
      x.arc(p.x, H - B - p.y, p.r, 0, 7);
      x.fill();
    }
    x.strokeStyle = v('--border');
    x.beginPath();
    x.moveTo(0, H - B + 2.5);
    x.lineTo(w, H - B + 2.5);
    x.stroke();
    x.fillStyle = v('--muted');
    x.font = getComputedStyle(el).fontFamily && '13px ' + getComputedStyle(el).fontFamily;
    x.textAlign = 'center';
    for (const [at, t, keep] of ticks)
      if (w >= 620 || keep)
        x.fillText(
          t,
          Math.max(x.measureText(t).width / 2, Math.min(w - x.measureText(t).width / 2, (at * w) / names.length)),
          H - B + 22,
        );
    if (xLabel) x.fillText(xLabel, w / 2, H - B + 40);
  };
  const layout = () => {
    f = Math.max(0.62, Math.min(1, w / 900));
    place();
    const filled = fill && room(C),
      height = filled || heights[w < 520 ? 0 : 1];
    while (H > height && f > 0.2) {
      f *= 0.92;
      place();
    }
    if (filled) H = height; // the dots sit on the axis, at the bottom
    draw();
  };
  const place = () => {
    P = [];
    const cw = w / names.length;
    let tallest = 0;
    cols.forEach((c, i) => {
      let y = 0,
        k = 0;
      while (k < c.length) {
        const d = (g) => 2 * size(g) * f + 0.6,
          h = d(c[k]);
        let wd = 0,
          line = [];
        while (k < c.length) {
          const q = d(c[k]);
          if (line.length && wd + q > cw - (w < 520 ? 3 : 7)) break;
          line.push([c[k], q]);
          wd += q;
          k++;
        }
        let px = i * cw + (cw - wd) / 2;
        for (const [g, q] of line) {
          P.push({ g, x: px + q / 2, y: y + h / 2, r: size(g) * f });
          px += q;
        }
        y += h;
      }
      tallest = Math.max(tallest, y);
    });
    H = Math.ceil(tallest) + B + 4;
  };
  fit(el, (width) => {
    w = width;
    layout();
  });
  matchMedia('(prefers-color-scheme: dark)').addEventListener('change', draw);
  C.onpointermove = (e) => {
    const b = C.getBoundingClientRect(),
      mx = e.clientX - b.left,
      my = H - B - (e.clientY - b.top);
    let best = null,
      bd = 3;
    for (const p of P) {
      const d = Math.hypot(p.x - mx, p.y - my) - p.r;
      if (d < bd) {
        bd = d;
        best = p;
      }
    }
    if (!best) return hide();
    const g = best.g;
    show(e, g[0], [row(what, g[1]), row('Checkouts', g[2]), row('Demand', g[2] ? g[4].toFixed(0) + '%' : '–')]);
  };
  C.onpointerleave = hide;
}
