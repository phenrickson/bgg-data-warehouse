# BGG.CON pagers: responsive layout — plan

Spec: `docs/superpowers/specs/2026-12-01-bggcon-responsive-pagers-design.md`

**Delivery:** on `feat/bggcon-analysis` (PR #181, open), not `main`. Commit locally after each step that renders correctly; push only when Phil asks. Conventional commits, `feat(bggcon): …` / `fix(bggcon): …`, matching the branch's log.

**Goal:** the one-pager and multipager reflow to the screen (16:9 grid on wide screens, one column on narrow) with no scale script and no hand-tuned pixel rows; slide PNGs still come from a 1920-wide window.

**Verification throughout:** there are no tests for this page code. Each step is checked by rendering and screenshotting (headless Edge, `--user-data-dir`, tall window per HANDOFF practical notes) at 1920×1080, 1366×768 and 390×844. The current `slides/*.png` are a reference for content only; their hand-tuned alignment is not the target. Render command from the README (`QUARTO_PYTHON` from `uv run --group analysis`, `PYTHONUTF8=1 quarto render …`). Screenshots go to the scratchpad, not the repo.

## Affected files

- `analysis/bggcon-2026/assets/onepager.css`, `assets/multipager.css`
- `analysis/bggcon-2026/onepager.qmd`, `multipager.qmd`
- `analysis/bggcon-2026/assets/js/base.js` (`room`, `fit`), `games.js` (`facetPanels`, `games`), `map.js` (`size`, resize observer), `plots.js`/`dots.js` only if they need the `room()` null fallback
- `analysis/bggcon-2026/bggcon_report/charts/exhibits.py` (`fill` on `game_map`, `game_list`, maybe `timeline`/`hourly`)
- `analysis/bggcon-2026/README.md`, `slides/*.png`

## Steps

- [ ] **0. Baseline.** Render both pages as they are; screenshot at the three sizes. These are the "before" images. (No commit.)

- [ ] **1. `fill` survives height changes and no-clip layouts** (`base.js`, `games.js`).
  - `room(el)` returns `null` when it reaches `body` without a clipping ancestor; `plot()` and `dots()` use `heights[narrow?0:1]` when `room` is `null`.
  - `fit(el, f)` also observes the clipping cell and redraws when `room(el)` changes, not only the width.
  - `facetPanels` with `fillCell` recomputes its row count inside a resize handler, measuring its header and the space below from the DOM instead of `- 22 - 2 - 16`.
  - One shared axis-space constant in `base.js` for charts that sit side by side (pareto, dots, hourly), replacing the per-chart "spaced like pareto's" tuning.
  - Check: render the *current* one-pager; nothing broken (sizes may shift slightly where magic numbers went). Commit.

- [ ] **2. Map and game list can fill** (`map.js`, `games.js`, `exhibits.py`).
  - `R.map(…, { fill })`: `H = fill && room(wrap) || height || default`; its `ResizeObserver` reacts to height too.
  - `games(…, { fill })`: list box height from `room()`, falling back to `height`.
  - `exhibits.game_map(fill=…)`, `exhibits.game_list(fill=…)`.
  - Check: same render as step 1, still identical (the pagers don't use `fill` here yet). Commit.

- [ ] **3. One-pager on a grid** (`onepager.css`, `onepager.qmd`).
  - Delete the scale script and `transform-origin`; `html,body{overflow:hidden}` goes.
  - Narrow default: `.op` one column, areas stacked (title, kpis, top, map, left, right, b1, b2, b3), cells don't clip.
  - `@media (min-width: 1280px)`: `.slide{width:100%;aspect-ratio:16/9}`, `.op` keeps its areas with rows `auto auto auto minmax(0,1.6fr) minmax(0,1fr)` (ratios from today's 432:270), cells clip.
  - `.qmd`: map and game list → `fill=True`; pareto, dots, hourly → `fill=True` with their current heights as the narrow fallback.
  - Check at 1920×1080 (panels in each row end level, pareto/dots/hourly share a baseline, all from the grid), 1366×768, 390 wide, dark and light. Commit.

- [ ] **4. Multipager on a grid** (`multipager.css`, `multipager.qmd`).
  - Same treatment for `.s1`–`.s3`; delete `fitSlides`, the `.frame` height setting and `.s1 .op-left{margin-bottom:26px}`; slides stack, 16:9 each on wide, flow on narrow.
  - `.s2`/`.s3` grids are already `1fr` rows: just make sure charts there use `fill` where they had pixel heights (`hourly` `heights=[340, 340]`).
  - Check: 1920×3243 screenshot cut into three with the README's crop; rows end level with no per-panel offsets; 1366, 390, dark/light. Commit.

- [ ] **5. Breakpoint tuning.** Try 1280 against 1366×768 and ~1100 widths; move the breakpoint up if the wide layout crowds. Commit if changed.

- [ ] **6. README and slide images.** Replace the "fixed 1920×1080 canvases" paragraph with the grid/breakpoint description; note the 1920-wide window is what makes slide-sized pages. Regenerate `slides/*.png` (needs ffmpeg for the multipager crop, not installed on this machine: install it or crop another way). Commit.

## Risks / unknowns / rollback

- **Slides will look different from the current PNGs.** That's expected: the old alignment came from hand-tuned pixels. If something doesn't line up after the grid change, fix it structurally (same row, shared constant), never with a per-panel offset.
- **Crowding at 1280–1600 wide.** Text keeps its pixel size, so cells shrink. The 40-row "most checked out" list shows fewer rows (by design with `fillCell`); the map gets smaller. Step 5 tunes the breakpoint.
- **Redraw loops.** A chart that changes its own cell height on redraw could trigger the observer again; `fit()` only redraws when the measured size actually changes, and cells clip (`min-height:0`), so the chart can't push the row.
- **Tooltips.** Code that compensates for a scaled page (`room()`'s `k`, map pointer math) becomes a no-op at scale 1; leave it unless it gets in the way.
- **Rollback:** each step is its own commit on the branch; `git revert` any one.

## Out of scope

- `report.qmd` layout.
- Restyling, copy, new charts, changing what's on each slide.
- Quarto dashboard format or any CSS framework.
- Pushing / PR description updates (Phil asks).
