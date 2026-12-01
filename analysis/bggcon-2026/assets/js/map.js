// scatter: complexity by average rating in place of the map; only games that have both.
// top: share of the con, all copies out, that gets the hottest in-demand color.
// The map of every library game. still: the whole con at once, with no playback or controls; color: weight, category, unavailable or year.
// labelSet: what it names to start with, R (regions), L (categories), GM (games: the labelHot hottest and the labelChecked most
// checked out) or '' (none).
const RMIN = 4; // the scatter's lowest rating
R.map = (
  root,
  DATA,
  {
    still = false,
    color = 'weight',
    top = DATA.topNA,
    scatter = false,
    height,
    labelSet = 'R',
    labelHot = 8,
    labelChecked = 5,
  } = {},
) => {
  // Times: minutes since Wed 18 Nov 00:00 Chicago. O = library hours, U = not-observed windows.
  // Playback time p runs over open hours only (nights are skipped): total length = sum of O.
  const $ = (i) => root.querySelector(`[data-m="${i}"]`),
    G = DATA.G.filter((g) => !scatter || (g.w && g.r >= RMIN)).map((g) => ({ ...g })),
    DAYS = ['Wed', 'Thu', 'Fri', 'Sat', 'Sun'];
  let total = 0;
  const SEG = DATA.O.map(([a, b]) => {
    const s = { a, b, p: total };
    total += b - a;
    return s;
  });
  const toT = (p) => {
    const s = SEG.findLast((s) => p >= s.p);
    return s.a + (p - s.p);
  };
  const clock = (t) => {
    const d = Math.floor(t / 1440),
      m = Math.floor(t) % 1440,
      h = Math.floor(m / 60);
    return `${DAYS[d]} ${((h + 11) % 12) + 1}:${String(m % 60).padStart(2, '0')} ${h < 12 ? 'AM' : 'PM'}`;
  };
  const isOutage = ([a, b]) => b - a > 120;
  const inOutage = (t) => DATA.U.some((w) => isOutage(w) && t >= w[0] && t < w[1]);
  const unk = (t) => DATA.U.some(([a, b]) => t >= a && t < b);
  const outCount = (g, t) => {
    let n = 0;
    for (const [a, b] of g.iv) if (a <= t && t < b) n++;
    return n;
  };
  const FADE = 10; // con minutes a game takes to fade in when checked out and out when returned
  const OPEN_MIN = DATA.W.reduce((t, [a, b]) => t + b - a, 0); // observed open minutes over the whole con
  for (const g of G) {
    // observed parts of the time every copy was out
    g.na = [];
    for (const [a, b] of g.ao)
      for (const [x, y] of DATA.W) if (Math.max(a, x) < Math.min(b, y)) g.na.push([Math.max(a, x), Math.min(b, y)]);
  }
  // Share of the con's observed open time, up to t, when every copy was out. Divides by the whole con, so it only grows.
  const unavailable = (g, t) => {
    let n = 0;
    for (const [a, b] of g.na) if (t > a) n += Math.min(t, b) - a;
    return n / OPEN_MIN;
  };
  const NOWFAINT = 0.3;
  // A dot's area is checkouts so far to the power 0.7 (1 = raw count, 0.5 = square root), up to the most checked out game, fixed for the whole con so dots grow to their end size.
  const TOP = Math.max(...DATA.G.map((g) => g.iv.length)),
    radius = (n) => 8 * Math.sqrt((n / TOP) ** 0.7);
  const soFar = (g, t) => {
    let n = 0;
    for (const [a] of g.iv) if (a <= t) n += Math.min(1, (t - a) / FADE);
    return n;
  };
  const OUT = G.filter((g) => g.iv.length).sort((a, b) => a.iv.length - b.iv.length); // most checked out drawn last, on top
  if (still && color === 'unavailable') {
    const d = new Map(OUT.map((g) => [g, unavailable(g, 1e9)]));
    OUT.sort((a, b) => d.get(a) - d.get(b));
  } // hottest on top
  function fade(list, t) {
    let m = 0;
    for (const [a, b] of list)
      if (t >= a && t < b + FADE) m = Math.max(m, Math.min(1, (t - a) / FADE, t < b ? 1 : 1 - (t - b) / FADE));
    return m;
  }
  // Category slots copied from the viewer's map; complexity is our own scale.
  const CATNAMES = [
    'Other',
    'Trains',
    'Economic',
    'Wargame',
    'Party Game',
    "Children's Game",
    'Abstract Strategy',
    'Card Game',
  ];
  let SEQ = []; // complexity, 1 to 4+: teal, then white (black on a light page), then red
  let DEM = []; // demand ramp, 16 steps, rebuilt when the theme changes
  const rgb = (c) =>
    c
      .match(/[\d.]+/g)
      .slice(0, 3)
      .map(Number);
  const mix = (keys, N) => {
    const [a, b, c] = keys.map((k) => rgb(cols[k]));
    return Array.from({ length: N }, (_, i) => {
      const u = (i / (N - 1)) * 2,
        [p, q, f] = u <= 1 ? [a, b, u] : [b, c, u - 1];
      return `rgb(${p.map((v, j) => Math.round(v + (q[j] - v) * f)).join(',')})`;
    });
  };
  let NOW = []; // share of copies out right now
  // Copies out right now as a share of the game's copies; each loan eases in and out over FADE minutes.
  const shareOut = (g, t) =>
    Math.min(
      1,
      g.iv.reduce(
        (n, [a, b]) => n + (t >= a && t < b + FADE ? Math.min(1, (t - a) / FADE, t < b ? 1 : 1 - (t - b) / FADE) : 0),
        0,
      ) / g.k,
    );
  // Year published, grey to violet (its own color: blue means checkouts), stepped so the newest years stand apart: 2019 and before stay grey, 2020-23 rise
  // slowly, then 2024, 2025 and 2026+ each take a big step. Brightness carries it, not hue.
  const YEARS = [
    [2019, '2019 or before', 0],
    [2020, '2020', 0.1],
    [2021, '2021', 0.17],
    [2022, '2022', 0.24],
    [2023, '2023', 0.32],
    [2024, '2024', 0.48],
    [2025, '2025', 0.7],
    [Infinity, '2026+', 1],
  ];
  let YR = []; // a color per step of YEARS, rebuilt when the theme changes
  // Any CSS color as [r, g, b]: painted onto one pixel and read back, so it works whatever form the color is written in.
  const dot = document.createElement('canvas').getContext('2d', { willReadFrequently: true });
  const pixel = (c) => {
    dot.clearRect(0, 0, 1, 1);
    dot.fillStyle = c;
    dot.fillRect(0, 0, 1, 1);
    return [...dot.getImageData(0, 0, 1, 1).data.slice(0, 3)];
  };
  const yearStep = (y) => YEARS.findIndex(([last]) => y <= last);
  function buildRamps() {
    NOW = mix(['--n0', '--d1', '--d2'], 16);
    DEM = mix(['--d0', '--d1', '--d2'], 16);
    SEQ = mix(['--w0', '--w1', '--w2'], 13);
    const [a, b] = ['--never', '--yr'].map((k) => pixel(cols[k])); // --never is oklch, which rgb() can't read
    YR = YEARS.map(([, , f]) => `rgb(${a.map((v, j) => Math.round(v + (b[j] - v) * f)).join(',')})`);
  }
  const demand = (g, t) => Math.min(1, unavailable(g, t) / top);
  const hue = (v) => DEM[Math.min(15, Math.floor(16 * v))]; // a demand from 0 to 1 as its color
  const step = (v, lo, hi, n = 12) => Math.min(n - 1, Math.max(0, Math.floor(((v - lo) / (hi - lo)) * n)));
  const BY = {
    weight: (g) => (g.w ? SEQ[step(g.w, 1, 4, SEQ.length)] : cols['--c0']),
    category: (g) => cols['--c' + g.c],
    unavailable: (g, t) => hue(demand(g, t)),
    year: (g) => (g.y4 ? YR[yearStep(g.y4)] : cols['--c0']),
  };
  function key() {
    const K = $('key');
    K.replaceChildren();
    const item = (bg, text) => {
      const s = document.createElement('span'),
        i = document.createElement('i');
      i.style.background = bg;
      s.append(i, text);
      K.append(s);
    };
    const ramp = (lo, hi, stops) => {
      const s = document.createElement('span'),
        b = document.createElement('b');
      s.className = 'ramp';
      b.style.background = `linear-gradient(90deg,${stops.join(',')})`;
      s.append(lo, b, hi);
      K.append(s);
    };
    item(cols['--context'], 'Not checked out');
    const by = $('by').value;
    const now = p >= 0 && $('mode').value === 'now';
    const pct = Math.round(top * 100);
    if (now && by !== 'unavailable')
      for (const [o, x] of [
        [NOWFAINT, 'Some copies out'],
        [1, 'All copies out'],
      ]) {
        const s = document.createElement('span'),
          i = document.createElement('i');
        i.style.background = cols['--fg'];
        i.style.opacity = o;
        s.append(i, x);
        K.append(s);
      }
    if (!now)
      for (const n of [1, 5, 25, TOP]) {
        const s = document.createElement('span'),
          i = document.createElement('i'),
          d = 2 * radius(n);
        i.style.cssText = `background:${cols['--muted']};width:${d}px;height:${d}px;vertical-align:middle`;
        s.append(i, n === 1 ? '1 checkout' : String(n));
        K.append(s);
      }
    if (by === 'unavailable') {
      if (now) {
        ramp('Few copies out', 'All copies out', NOW);
        item(cols['--c0'], 'Number of copies unknown');
      } else ramp('Never ran out', `All copies out ${pct}%+ of the con`, DEM);
    }
    if (by === 'weight') {
      ramp('1 (light)', '4+ (heavy)', SEQ);
      item(cols['--c0'], 'No complexity rating');
    }
    if (by === 'category') for (const c of [1, 2, 3, 4, 5, 6, 7, 0]) item(cols['--c' + c], CATNAMES[c]);
    if (by === 'year') {
      for (const [i, [, name]] of YEARS.entries()) if (i === 0 || i >= YEARS.length - 4) item(YR[i], name); // the newest, by name
      item(cols['--c0'], 'Year unknown');
    }
  }
  const probe = document.body.appendChild(document.createElement('i'));
  probe.hidden = true;
  const css = (n) => {
    probe.style.color = `var(${n})`;
    return getComputedStyle(probe).color;
  };
  const map = $('map'),
    mx = map.getContext('2d'),
    line = $('line'),
    lx = line.getContext('2d');
  let base,
    W,
    H,
    dpr,
    cols,
    p = -1,
    hold = 0,
    playing = false,
    last = 0; // p: open minutes played, -1 = whole con
  let X, Y, x0, x1, y0, y1; // which pair of coordinates, and their extent
  function layout() {
    if (scatter) return;
    [X, Y] = $('proj').value === 'pca' ? ['a', 'b2'] : ['x', 'y'];
    const xs = G.map((g) => g[X]),
      ys = G.map((g) => g[Y]);
    x0 = Math.min(...xs);
    x1 = Math.max(...xs);
    y0 = Math.min(...ys);
    y1 = Math.max(...ys);
  }
  // Games with few complexity votes pile up on round values, so each dot moves sideways by up to .06, always the same for a game.
  const jitter = (g) => {
    if (!g.b) return 0;
    let h = Math.imul(+g.b, 2654435761) >>> 0;
    h = Math.imul(h ^ (h >>> 15), 2246822519) >>> 0;
    return 0.12 * (((h ^ (h >>> 13)) >>> 0) / 4294967296 - 0.5);
  };
  function place(g) {
    if (scatter)
      return [52 + ((W - 70) * (g.w + jitter(g) - 1)) / 4, H - 46 - ((H - 58) * (g.r - RMIN)) / (9.2 - RMIN)];
    const m = X === 'a' ? EDGE : 0,
      w = W - m,
      h = H - m,
      s = Math.min((w - 32) / (x1 - x0), (h - 32) / (y1 - y0));
    return [m + w / 2 + (g[X] - (x0 + x1) / 2) * s, h / 2 - (g[Y] - (y0 + y1) / 2) * s];
  }
  function size() {
    layout();
    dpr = devicePixelRatio || 1;
    W = $('wrap').clientWidth;
    H = height || Math.round(Math.min(W * (W < 560 ? 1.1 : 0.9), 640));
    map.width = W * dpr;
    map.height = H * dpr;
    map.style.height = H + 'px';
    line.width = line.clientWidth * dpr;
    line.height = 40 * dpr;
    cols = Object.fromEntries(
      [
        '--bg',
        '--fg',
        '--muted',
        '--border',
        '--context',
        '--never',
        '--yr',
        '--lit',
        '--flash',
        '--closed',
        '--d0',
        '--d1',
        '--d2',
        '--n0',
        '--w0',
        '--w1',
        '--w2',
        ...CATNAMES.map((_, i) => '--c' + i),
      ].map((k) => [k, css(k)]),
    );
    buildRamps();
    base = document.createElement('canvas');
    base.width = map.width;
    base.height = map.height;
    const b = base.getContext('2d');
    b.scale(dpr, dpr);
    b.fillStyle = cols['--context'];
    for (const g of G) {
      [g.px, g.py] = place(g);
      b.beginPath();
      b.arc(g.px, g.py, 1.6, 0, 7);
      b.fill();
    }
    if (!scatter) placeLabels();
    key();
    draw();
  }
  const pos = () => Math.max(0, p);
  // Region names sit in the nearest open space beside their cluster: each tries spots around the cluster's center and takes
  // the one covering the fewest dots without straying far. A short thin line joins the ones that can't get close.
  // PLACEHOLDER copy (Phil's to write)
  function outageNote() {
    const a = 'Systems outage',
      b = 'Checkouts were on paper; most are not in this data';
    mx.setTransform(dpr, 0, 0, dpr, 0, 0);
    mx.globalAlpha = 1;
    mx.textAlign = 'center';
    mx.textBaseline = 'middle';
    mx.font = '12px system-ui, sans-serif';
    const w = Math.min(W - 24, mx.measureText(b).width + 32),
      x = 12 + w / 2,
      y = 12;
    mx.fillStyle = cols['--bg'];
    mx.strokeStyle = cols['--muted'];
    mx.lineWidth = 1;
    mx.beginPath();
    mx.roundRect(x - w / 2, y, w, 48, 6);
    mx.fill();
    mx.stroke();
    mx.fillStyle = cols['--muted'];
    mx.fillText(b, x, y + 33);
    mx.font = '600 14px system-ui, sans-serif';
    mx.fillStyle = cols['--fg'];
    mx.fillText(a, x, y + 16);
  }
  let spots = [],
    placedFor = '';
  const cross = (ax, ay, bx, by, cx, cy, dx, dy) => {
    const o = (px, py, qx, qy, rx, ry) => Math.sign((qx - px) * (ry - py) - (qy - py) * (rx - px));
    return (
      o(ax, ay, bx, by, cx, cy) !== o(ax, ay, bx, by, dx, dy) && o(cx, cy, dx, dy, ax, ay) !== o(cx, cy, dx, dy, bx, by)
    );
  };
  // What each Labels setting names. Games: the hottest games with a copy count, then the most checked out that aren't already
  // named, each in its demand color on the dots' scale (the text color when its copies aren't known).
  const LAB = { R: DATA.R, L: DATA.L, GM: null };
  const gameLabels = () => {
    const spot = (g) => ({ t: g.n, x: g.x, y: g.y, a: g.a, b2: g.b2 }),
      hot = G.filter((g) => g.k)
        .map((g) => [g, unavailable(g, 1e9)])
        .sort((a, b) => b[1] - a[1])
        .slice(0, labelHot),
      named = new Set(hot.map(([g]) => g)),
      most = [...G]
        .sort((a, b) => b.iv.length - a.iv.length)
        .filter((g) => !named.has(g))
        .slice(0, labelChecked);
    return [
      ...hot.map(([g, u]) => ({ ...spot(g), heat: Math.min(1, u / top) })),
      ...most.map((g) => ({ ...spot(g), heat: g.k ? Math.min(1, unavailable(g, 1e9) / top) : null })),
    ];
  };
  function placeLabels() {
    if ($('lab').value === 'GM' && !LAB.GM) LAB.GM = gameLabels();
    mx.font = LABEL_FONT;
    spots = [];
    placedFor = $('lab').value + $('by').value;
    if (!$('lab').value) return;
    // under each region name: example games of its kind, or, when colored by demand, its most in-demand games
    const hot = $('by').value === 'unavailable',
      ds = LAB[$('lab').value].map((l) => l.d).filter((d) => d != null),
      least = Math.min(...ds),
      span = Math.max(...ds) - least || 1,
      sub = (l) => (hot && l.h ? l.h.map((g) => g[0]).join(', ') : l.s || '');
    const order = LAB[$('lab').value].map((l) => {
      const [x, y] = place(l),
        s = sub(l);
      return {
        t: l.t,
        x,
        y,
        s,
        // when colored by demand, in the dots' demand colors: the region name by its average demand over its played games, from the
        // coolest region (0) to the hottest (1); each named game by its own demand, on the dots' scale
        lit: hot && l.d != null ? (l.d - least) / span : null,
        games: hot && l.h ? l.h.map(([n, p]) => [n, Math.min(1, p / top)]) : null,
        heat: hot && l.heat != null ? l.heat : null, // a game's name, in its own demand color
        w: Math.max(mx.measureText(l.t).width, s.length * 5.8) + 8,
        h: s ? 36 : 20,
      };
    });
    const left = X === 'a' ? Math.min(...G.map((g) => g.px)) - 4 : 6,
      bottom = X === 'a' ? Math.max(...G.map((g) => g.py)) + 4 : H - 6; // inside the PCA arrows
    for (const l of order) {
      let best = null;
      for (let r = 20; r <= 220; r += 8)
        for (let k = 0; k < 32; k++) {
          const an = (k / 32) * 2 * Math.PI,
            cx = l.x + Math.cos(an) * (r + (l.w / 2) * Math.abs(Math.cos(an))),
            cy = l.y + Math.sin(an) * r;
          const b = { x0: cx - l.w / 2, x1: cx + l.w / 2, y0: cy - l.h / 2, y1: cy + l.h / 2 };
          if (b.x0 < left || b.x1 > W - 6 || b.y0 < 6 || b.y1 > bottom) continue;
          if (spots.some((q) => b.x0 < q.x1 + 4 && b.x1 > q.x0 - 4 && b.y0 < q.y1 + 4 && b.y1 > q.y0 - 4)) continue;
          let n = 0;
          for (const g of G)
            if (g.px > b.x0 - 3 && g.px < b.x1 + 3 && g.py > b.y0 - 3 && g.py < b.y1 + 3) n += g.iv.length ? 1 : 0.4;
          const cost = r + 14 * n + 400 * spots.filter((q) => cross(cx, cy, l.x, l.y, q.cx, q.cy, q.x, q.y)).length;
          if (!best || cost < best.cost) best = { ...b, cx, cy, cost };
        }
      if (best) spots.push({ ...l, ...best });
    }
  }
  const LABEL_FONT = '600 13px system-ui, sans-serif';
  const FLOOR = 0.3; // label names start this far up the demand palette, so the coolest stay readable
  const floored = (v) => FLOOR + (1 - FLOOR) * v;
  // The two PCA dimensions: a soft arrow below every dot and one left of every dot, as long as the cloud is. PLACEHOLDER copy (Phil's to write)
  const EDGE = 24; // room for the arrows, clear of dots
  const AXES = [
    ['less complex', 'more complex'],
    ['less interactive', 'more interactive'],
  ];
  function axis(len, [from, to]) {
    // drawn left to right along y = 0
    mx.font = '12px system-ui, sans-serif';
    mx.textBaseline = 'middle';
    mx.fillStyle = mx.strokeStyle = cols['--muted'];
    const need = mx.measureText(from).width + mx.measureText(to).width + 46;
    if (need > len) {
      mx.translate((len - need) / 2, 0);
      len = need;
    } // a small cloud: room for the words
    mx.globalAlpha = 0.9;
    mx.textAlign = 'left';
    mx.fillText(from, 0, 0);
    mx.textAlign = 'right';
    mx.fillText(to, len, 0);
    const a = mx.measureText(from).width + 8,
      b = len - mx.measureText(to).width - 8;
    mx.globalAlpha = 0.4;
    mx.lineWidth = 1;
    mx.lineCap = mx.lineJoin = 'round';
    mx.beginPath();
    mx.moveTo(a, 0);
    mx.lineTo(b, 0);
    mx.moveTo(b - 4, -3);
    mx.lineTo(b, 0);
    mx.lineTo(b - 4, 3);
    mx.stroke();
  }
  function axes() {
    const at = (k, f) => {
      const v = G.map((g) => g[k]).sort((a, b) => a - b);
      return v[Math.round(f * (v.length - 1))];
    };
    const l = at('px', 0.01),
      r = at('px', 0.99),
      t = at('py', 0.01),
      b = at('py', 0.99);
    mx.setTransform(dpr, 0, 0, dpr, 0, 0);
    mx.save();
    mx.translate(l, at('py', 1) + 16);
    axis(r - l, AXES[0]);
    mx.restore();
    mx.save();
    mx.translate(at('px', 0) - 16, b);
    mx.rotate(-Math.PI / 2);
    axis(b - t, AXES[1]);
    mx.restore();
    mx.globalAlpha = 1;
  }
  // The scatter's axes: numbers and a faint line at each whole value.
  function scale() {
    mx.setTransform(dpr, 0, 0, dpr, 0, 0);
    mx.globalAlpha = 1;
    mx.font = '12px system-ui, sans-serif';
    mx.textBaseline = 'middle';
    mx.lineWidth = 1;
    mx.strokeStyle = cols['--border'];
    mx.fillStyle = cols['--muted'];
    const [x0, yb] = place({ w: 1, r: RMIN }),
      [x1, yt] = place({ w: 5, r: 9.2 });
    mx.globalAlpha = 0.55;
    mx.beginPath();
    for (let v = 1; v <= 5; v++) {
      const x = place({ w: v, r: RMIN })[0];
      mx.moveTo(x, yt);
      mx.lineTo(x, yb);
    }
    for (let v = RMIN; v <= 9; v++) {
      const y = place({ w: 1, r: v })[1];
      mx.moveTo(x0, y);
      mx.lineTo(x1, y);
    }
    mx.stroke();
    mx.globalAlpha = 1;
    mx.textAlign = 'center';
    for (let v = 1; v <= 5; v++) mx.fillText(v, place({ w: v, r: RMIN })[0], yb + 14);
    mx.fillText('complexity', (x0 + x1) / 2, yb + 34);
    mx.textAlign = 'right';
    for (let v = RMIN; v <= 9; v++) mx.fillText(v, x0 - 20, place({ w: 1, r: v })[1]);
    mx.save();
    mx.translate(8, (yt + yb) / 2);
    mx.rotate(-Math.PI / 2);
    mx.textAlign = 'center';
    mx.fillText('average rating', 0, 0);
    mx.restore();
  }
  // A thin see-through line from each name to its spot, over the dots so it shows what it points to without hiding them.
  function leaders() {
    mx.lineCap = 'round';
    mx.lineWidth = 1.25;
    mx.strokeStyle = cols['--fg'];
    mx.globalAlpha = 0.45;
    for (const l of spots) {
      const ax = Math.max(l.x0, Math.min(l.x1, l.x)),
        ay = Math.max(l.y0, Math.min(l.y1, l.y));
      if (Math.hypot(l.x - ax, l.y - ay) <= 24) continue;
      mx.beginPath();
      mx.moveTo(ax, ay);
      mx.lineTo(l.x, l.y);
      mx.stroke();
    }
    mx.globalAlpha = 1;
  }
  function labels() {
    if (placedFor !== $('lab').value + $('by').value) placeLabels();
    mx.setTransform(dpr, 0, 0, dpr, 0, 0);
    mx.globalAlpha = 1;
    mx.font = LABEL_FONT;
    mx.textBaseline = 'middle';
    mx.textAlign = 'center';
    mx.lineJoin = 'round';
    leaders();
    for (const l of spots) {
      const put = (t, x, y, font, ink) => {
        mx.font = font;
        mx.lineWidth = 4;
        mx.strokeStyle = cols['--bg'];
        mx.strokeText(t, x, y);
        mx.fillStyle = ink;
        mx.fillText(t, x, y);
      };
      put(
        l.t,
        l.cx,
        l.cy - (l.s ? 8 : 0),
        LABEL_FONT,
        l.heat != null ? hue(floored(l.heat)) : l.lit == null ? cols['--fg'] : hue(floored(l.lit)),
      );
      const SUB = '11px system-ui, sans-serif';
      if (l.games) {
        // each game in its own demand color, the line centered as a whole
        mx.font = SUB;
        const parts = l.games.flatMap(([n, b], i) =>
            i
              ? [
                  [', ', null],
                  [n, b],
                ]
              : [[n, b]],
          ),
          widths = parts.map(([t]) => mx.measureText(t).width);
        let x = l.cx - widths.reduce((a, b) => a + b, 0) / 2;
        mx.textAlign = 'left';
        parts.forEach(([t, b], i) => {
          put(t, x, l.cy + 9, SUB, b == null ? cols['--muted'] : hue(b));
          x += widths[i];
        });
        mx.textAlign = 'center';
      } else if (l.s) put(l.s, l.cx, l.cy + 9, SUB, cols['--muted']);
    }
  }
  // The color a checked-out game's dot has right now; the hover tooltip uses it too.
  const dotColor = (g, t, now) =>
    now && $('by').value === 'unavailable'
      ? g.k
        ? NOW[Math.round(15 * shareOut(g, t))]
        : cols['--c0']
      : BY[$('by').value](g, t);
  let shown = [],
    mouse = null; // dots in the order drawn, with their size; where the pointer is
  function draw() {
    const whole = p < 0,
      build = $('mode').value === 'build',
      t = toT(pos()),
      un = !whole && unk(t),
      u = un && !build,
      now = !whole && !build,
      na = $('by').value === 'unavailable';
    let ng = 0;
    shown = [];
    mx.setTransform(1, 0, 0, 1, 0, 0);
    mx.clearRect(0, 0, map.width, map.height);
    if (scatter) {
      scale();
      mx.setTransform(1, 0, 0, 1, 0, 0);
    }
    mx.globalAlpha = u ? 0.5 : 1;
    mx.drawImage(base, 0, 0);
    mx.globalAlpha = 1;
    mx.scale(dpr, dpr);
    if (!u) {
      for (const g of OUT) {
        if (whole || (build ? g.iv.some(([a]) => a <= t) : outCount(g, t))) ng++;
        const tt = whole ? 1e9 : t,
          n = soFar(g, tt),
          f = !now ? Math.min(1, n) : na ? fade(g.iv, t) : Math.max(NOWFAINT * fade(g.iv, t), fade(g.ao, t));
        if (f <= 0) continue;
        mx.globalAlpha = f;
        mx.fillStyle = dotColor(g, tt, now);
        const r = now ? 3 : radius(n);
        shown.push([g, r]);
        mx.beginPath();
        mx.arc(g.px, g.py, r, 0, 7);
        mx.fill();
        if (r > 3) {
          mx.lineWidth = 1;
          mx.strokeStyle = cols['--bg'];
          mx.stroke();
        }
      }
      for (const g of DATA.OFF) if (whole || (build ? g.iv.some(([a]) => a <= t) : outCount(g, t))) ng++;
      mx.globalAlpha = 1;
    }
    if (!scatter && $('proj').value === 'pca') axes();
    if (!scatter && $('lab').value && W >= 420) labels(); // no room for names on a phone-width map
    $('clock').textContent = whole ? 'Whole con' : clock(Math.floor(t / 10) * 10);
    $('n').textContent =
      un && !build
        ? ''
        : whole
          ? `${ng.toLocaleString()} of ${DATA.N.toLocaleString()} games checked out*`
          : build
            ? `${ng.toLocaleString()} games checked out so far*`
            : `${ng.toLocaleString()} games out*`;
    $('warn').textContent = un && !inOutage(t) ? 'Not observed' : '';
    if (!whole && inOutage(t)) outageNote();
    timeline(t);
    hover();
  }
  // checkouts per 15 minutes of open time, as a small profile under the scrubber

  const bins = new Array(Math.ceil(total / 15)).fill(0);
  for (const g of [...G, ...DATA.OFF])
    for (const [a] of g.iv) {
      const s = SEG.find((s) => a >= s.a && a < s.b);
      if (s) bins[Math.floor((s.p + a - s.a) / 15)]++;
    }
  const peak = Math.max(...bins);
  function timeline() {
    const w = line.clientWidth,
      h = 40;
    lx.setTransform(dpr, 0, 0, dpr, 0, 0);
    lx.clearRect(0, 0, w, h);
    bins.forEach((n, i) => {
      const x = ((i * 15) / total) * w;
      lx.fillStyle = p < 0 || i * 15 <= pos() ? cols['--lit'] : cols['--closed'];
      lx.fillRect(x, 26 - (24 * n) / peak, Math.max(1, (15 / total) * w - 1), (24 * n) / peak);
    });
    lx.fillStyle = cols['--border'];
    for (const w_ of DATA.U) {
      const [a, b] = w_,
        s = SEG.find((s) => a >= s.a && a < s.b),
        xa = ((s.p + a - s.a) / total) * w,
        xb = ((s.p + b - s.a) / total) * w;
      lx.save();
      lx.beginPath();
      lx.rect(xa, 2, xb - xa, 24);
      lx.clip();
      lx.fillStyle = cols['--bg'];
      lx.fill();
      lx.strokeStyle = cols['--muted'];
      lx.globalAlpha = 0.6;
      lx.lineWidth = 1;
      for (let x = xa - 24; x < xb; x += 5) {
        lx.beginPath();
        lx.moveTo(x, 26);
        lx.lineTo(x + 24, 2);
        lx.stroke();
      }
      lx.restore();
      if (isOutage(w_)) {
        lx.font = '600 11px system-ui';
        const tw = lx.measureText('Outage').width + 8,
          cx = (xa + xb) / 2;
        lx.fillStyle = cols['--bg'];
        lx.fillRect(cx - tw / 2, 6, tw, 16);
        lx.fillStyle = cols['--fg'];
        lx.textAlign = 'center';
        lx.fillText('Outage', cx, 18);
        lx.textAlign = 'left';
      }
    }
    lx.fillStyle = cols['--muted'];
    lx.font = '11px system-ui';
    SEG.forEach((s, i) => {
      const x = (s.p / total) * w;
      if (i) {
        lx.fillStyle = cols['--muted'];
        lx.fillRect(x, 2, 1, 24);
      }
      lx.fillStyle = cols['--muted'];
      lx.fillText(DAYS[i], x + 3, 38);
    });
    if (p >= 0) {
      lx.fillStyle = cols['--fg'];
      lx.fillRect((pos() / total) * w - 1, 0, 2, 28);
    }
    line.setAttribute('aria-valuetext', p < 0 ? 'Whole con' : clock(toT(pos())));
  }
  function tick(ts) {
    const dt = Math.min(100, ts - last) / 1000;
    last = ts;
    if (playing) {
      if (p < 0) {
        hold -= dt;
        if (hold <= 0) {
          p = 0;
          key();
        }
      } else {
        p += dt * $('speed').value * (unk(toT(p)) ? 4 : 1);
        if (p >= total) {
          p = -1;
          hold = 3;
          key();
        }
      } // loop: hold the whole con for 3 seconds
      draw();
    }
    requestAnimationFrame(tick);
  }
  const label = () => ($('play').textContent = playing ? 'Pause' : 'Play');
  const seek = (e) => {
    const r = line.getBoundingClientRect();
    p = Math.max(0, Math.min(total - 1, ((e.clientX - r.left) / r.width) * total));
    key();
    draw();
  };
  $('play').onclick = () => {
    playing = !playing;
    hold = 0;
    label();
  };
  $('all').onclick = () => {
    playing = false;
    p = -1;
    key();
    label();
    draw();
  };
  line.onpointerdown = (e) => {
    line.setPointerCapture(e.pointerId);
    seek(e);
  };
  line.onpointermove = (e) => {
    if (e.buttons) seek(e);
  };
  line.onkeydown = (e) => {
    const d = { ArrowRight: 10, ArrowLeft: -10 }[e.key];
    if (d) {
      p = Math.max(0, Math.min(total - 1, p + d));
      key();
      draw();
      e.preventDefault();
    }
  };
  map.onpointermove = (e) => {
    const r = map.getBoundingClientRect();
    mouse = [((e.clientX - r.left) * W) / r.width, ((e.clientY - r.top) * H) / r.height]; // in the map's own pixels, even if the page is scaled
    hover();
  };
  // The game under the pointer is the dot you see there: the topmost one covering it, else the nearest edge within 4px.
  // The small gray dots of games that aren't showing count only when no showing dot is that close.
  function pick(x, y) {
    let best = null,
      bd = 4;
    for (let i = shown.length - 1; i >= 0; i--) {
      const [g, r] = shown[i],
        d = Math.hypot(g.px - x, g.py - y) - r;
      if (d <= 0) return g;
      if (d < bd) {
        bd = d;
        best = g;
      }
    }
    if (best) return best;
    for (const g of G) {
      const d = Math.hypot(g.px - x, g.py - y);
      if (d < bd) {
        bd = d;
        best = g;
      }
    }
    return best;
  }
  function hover() {
    if (!mouse) return;
    const [x, y] = mouse,
      best = pick(x, y);
    const tip = $('tip');
    tip.style.display = best ? 'block' : 'none';
    if (!best) return;
    const t = toT(pos()),
      cum = p < 0 || $('mode').value === 'build',
      n = p < 0 ? best.iv.length : cum ? best.iv.filter(([a]) => a <= t).length : outCount(best, t);
    tip.textContent =
      best.n +
      (best.y4 ? ` (${best.y4})` : '') +
      (cum
        ? ` · ${n} checkout${n === 1 ? '' : 's'}` +
          (n && best.k ? `, all copies out ${Math.round(100 * unavailable(best, p < 0 ? 1e9 : t))}% of the con` : '')
        : unk(t)
          ? ''
          : n
            ? ` · ${n}${best.k ? ` of ${best.k}` : ''} out`
            : ' · none out');
    if (scatter)
      tip.textContent = `${best.n}${best.y4 ? ` (${best.y4})` : ''}
Complexity ${best.w.toFixed(2)}
Average rating ${best.r.toFixed(2)}
${n} checkout${n === 1 ? '' : 's'}${n && best.k ? `, all copies out ${Math.round(100 * unavailable(best, 1e9))}% of the con` : ''}`;
    const isNow = p >= 0 && $('mode').value === 'now',
      lit = isNow ? !unk(t) && n > 0 : n > 0;
    tip.style.color = lit && !scatter ? dotColor(best, p < 0 ? 1e9 : t, isNow) : cols['--fg'];
    tip.style.borderColor = lit ? dotColor(best, p < 0 ? 1e9 : t, isNow) : cols['--border'];
    tip.style.left = Math.min(x + 12, W - 230) + 'px';
    tip.style.top = y + 12 + 'px';
  }
  map.onpointerleave = () => {
    mouse = null;
    $('tip').style.display = 'none';
  };
  R.seg(
    $('spd'),
    'Speed',
    [
      ['40', 'Slow'],
      ['80', 'Normal'],
      ['160', 'Fast'],
    ],
    '80',
    (v) => {
      $('speed').value = v;
    },
  );
  root.classList.toggle('still', still || scatter);
  root.classList.toggle('scatter', scatter);
  $('by').value = color;
  let setLab;
  for (const i of ['proj', 'mode', 'by', 'lab']) {
    // the viewer's segmented control in place of each menu
    const s = $(i);
    if (i === 'lab') s.value = labelSet;
    const set = R.seg(
      s.parentNode,
      s.parentNode.firstChild.textContent.trim(),
      [...s.options].map((o) => [o.value, o.text]),
      s.value,
      (v) => {
        s.value = v;
        s.onchange();
      },
    );
    if (i === 'lab')
      setLab = (v) => {
        s.value = v;
        set(v);
      };
  }
  const regions = $('lab').value;
  setLab(regions);
  $('proj').onchange = () => {
    setLab($('proj').value === 'pca' ? '' : regions);
    size();
  }; // PCA opens with just its two dimensions named
  $('lab').onchange =
    $('by').onchange =
    $('mode').onchange =
      () => {
        key();
        draw();
      };
  label();
  let lastW = $('wrap').clientWidth;
  new ResizeObserver(() => {
    const w = $('wrap').clientWidth;
    if (w && w !== lastW) {
      lastW = w;
      size();
    }
  }).observe($('wrap'));
  matchMedia('(prefers-color-scheme: dark)').addEventListener('change', size);
  size();
  if (!still)
    requestAnimationFrame((ts) => {
      last = ts;
      tick(ts);
    });
};
