# BGG.CON pagers: responsive layout — plan

Spec: `docs/superpowers/specs/2026-12-01-bggcon-responsive-pagers-design.md`

**Delivery:** on `feat/bggcon-analysis` (PR #181, open), not `main`. Commit locally after each step that renders correctly; push only when Phil asks. Conventional commits, `feat(bggcon): …` / `fix(bggcon): …`. Rendered `onepager.html` / `multipager.html` stay untracked (gitignored).

**Goal:** both pagers are ordinary responsive pages (three, two or one column by width; content-height panels; page scrolls), and `slides/*.png` come from a Playwright element-screenshot script.

**History:** a first pass (commits `958daac`..`136d7a1`) kept a 16:9 frame and made charts fill their cells. It worked at 1920 but was cramped on laptops and needed custom measuring code. Phil confirmed the PNGs don't need a fixed frame, so this plan replaces it.

**Verification throughout:** no tests cover the page code. Render (README command), then screenshot at 1920, 1366 and 390 wide, dark and light (headless Edge; phone width through a 390px iframe, since headless windows won't go below ~500px). Screenshots go to the scratchpad.

## Steps

- [ ] **1. Remove the fitting machinery.** `base.js`: drop `cell`, `room`; `fit()` back to width only. `plots.js`, `dots.js`: drop `fill`. `games.js`: drop `fill` from `games()`, `fillCell` from `facetPanels` (back to a scrolling box, header measuring no longer needed). `map.js`: drop `fill` and the cell observer. `exhibits.py`: drop `fill` parameters and the `cell` export. Keep `AXIS_BOTTOM*`.
  Check: `node --check` each file; nothing in the repo still references `room`, `cell`, `fill=` or `fillCell` (grep). Commit with step 2 (the pagers call `fill` until then).

- [ ] **2. Pagers as plain grids.** `onepager.css` / `multipager.css`: one column by default; `@media (min-width:760px)` two columns; `@media (min-width:1280px)` the three-column areas; rows `auto`; no `overflow:hidden`, no `aspect-ratio`. `.qmd`: drop every `heights=`, `height=`, `fill=`.
  Check at 1920, 1366, 390, dark and light: panels reflow, nothing clipped, no horizontal scroll. Commit.

- [ ] **3. Screenshot script.** `bggcon_report/pipeline/screenshots.py`: Playwright Chromium, viewport 1920 wide, `color_scheme` dark (and light with a flag), open `onepager.html` / `multipager.html`, wait for charts, `locator('.slide').nth(i).screenshot()` to `slides/onepager.png`, `slides/multipager-{1,2,3}.png`.
  Check: run it; open the four PNGs. Commit the script and the new PNGs.

- [ ] **4. README.** Replace the fixed-canvas paragraph and the Chrome/ffmpeg recipe with the grid description and `uv run --group analysis python -m bggcon_report.pipeline.screenshots`. Commit.

## Risks / unknowns / rollback

- **Default heights in a three-column row** may leave panels of different heights side by side. That's normal for this pattern; if a row looks ragged, pick defaults per chart kind, not per-panel pixels.
- **Map default height** is `min(width × 0.9, 640)`; in the middle column it may be taller than its neighbours. Same answer.
- **Playwright Chromium** is installed on this machine (`ms-playwright/chromium-1208`); a fresh machine needs `uv run playwright install chromium` (add to the README).
- **Rollback:** each step is its own commit.

## Out of scope

- `report.qmd` layout; restyling, copy, new charts.
- Pushing / PR description updates (Phil asks).
