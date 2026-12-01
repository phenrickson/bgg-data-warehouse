# BGG.CON 2026 one-pager and multipager: responsive layout

## Problem

`analysis/bggcon-2026/onepager.qmd` and `multipager.qmd` were drawn on a fixed 1920×1080 canvas and scaled to the window by a script. Grid rows were pixel heights, charts got hand-tuned pixel `heights=[…]`, and alignment came from nudges (`margin-bottom:26px` on one list, `- 22 - 2 - 16` in `facetPanels`). On a laptop the page shrank as a picture; on a phone it was unreadable.

The fixed frame existed only so the pages could be screenshot as slides. Those PNGs (`slides/`) are worth keeping, but they don't need an exact 1920×1080 frame.

## Solution

The standard responsive pattern: panels in a CSS grid whose column count follows the window width, each panel as tall as its content, the page scrolls.

- **Wide (≥ 1280px):** three columns, the current arrangement as `grid-template-areas`.
- **Medium (≥ 760px):** two columns.
- **Narrow:** one column, in page order.
- All rows `auto`. Charts take their width from the panel (`fit()` already redraws on width) and use their normal default heights. Lists scroll inside at their usual max height.

**Slide images** come from a small Playwright script: each page at a 1920-wide viewport, dark and light, an element screenshot per `.slide`. Same file names in `slides/`. Each image is 1920 wide and as tall as that slide's content.

## Components

1. **Remove the fitting machinery.** `cell()`, `room()` and the height-watching in `fit()` (`base.js`); every `fill` / `fillCell` option in `plots.js`, `dots.js`, `games.js`, `map.js` and `exhibits.py`; the `cell` export. Nothing uses it once rows are `auto`.
2. **Keep** the shared axis constants (`AXIS_BOTTOM`, `AXIS_BOTTOM_NAMED`) and the removal of the scale scripts.
3. **Page CSS** (`assets/onepager.css`, `assets/multipager.css`): one column by default; two- and three-column grids at the breakpoints, rows `auto`, no clipping, no `aspect-ratio`.
4. **Pager `.qmd` calls:** no `heights`, `height` or `fill` arguments; charts use their defaults.
5. **`bggcon_report/pipeline/screenshots.py`:** renders `slides/*.png` from the built HTML with Playwright (already a project dependency).
6. **README:** layout paragraph and the slide-images recipe point at the grid and the script; no Chrome path or ffmpeg.

## Validation

Render both pages; screenshot at 1920, 1366 and phone width (390), dark and light. Panels reflow at each breakpoint, nothing clipped, no horizontal scroll on a phone. Then run the screenshot script and check `slides/`.

## What this doesn't change

- `report.qmd` and its layout.
- What's on each slide, the charts' look, data and copy.
- The data, the bucket copy, the other pipeline modules.
