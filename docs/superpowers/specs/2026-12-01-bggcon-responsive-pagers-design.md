# BGG.CON 2026 one-pager and multipager: responsive layout

## Problem

`analysis/bggcon-2026/onepager.qmd` and `multipager.qmd` are drawn on a fixed 1920×1080 canvas and scaled to the window by a script. Grid rows are pixel heights (`assets/onepager.css`, `assets/multipager.css`) and most charts get hand-tuned pixel `heights=[…]` from the `.qmd` files. On a laptop the page shrinks as a picture; on a phone it's unreadable. Any panel change means re-tuning heights by hand.

The pixel tuning was a workaround, not a design to preserve: row heights, chart `heights`, a `margin-bottom:26px` to make one list end level with its neighbours, and magic offsets in `facetPanels` (`- 22 - 2 - 16`). Alignment should come from the layout, not from nudges.

The charts already redraw to their container's width (`fit()` in `assets/js/base.js`, a `ResizeObserver`). What's fixed is the page layout and the chart heights.

## Solution

Standard CSS grid with one breakpoint. No scale script.

- **Wide (≥ 1280px, to tune):** each slide is `width: 100%; aspect-ratio: 16/9`, and the existing `grid-template-areas` stay, with `fr` rows in place of pixel rows (title, numbers and timeline rows `auto`). Text stays at its pixel sizes, so a smaller screen gets smaller cells, not smaller text. Charts in the flexible rows take the height of their cell (`fill`).
- **Narrow (< 1280px):** one column, the areas stacked in reading order, the page scrolls. Cells don't clip, so `fill` charts fall back to their normal narrow heights.
- **Slide PNGs:** unchanged workflow. A 1920-wide window makes each slide 1920×1080 (16:9 of the width), so the README's headless Chrome commands and the multipager crop still work.

## Components

1. **Page CSS** (`assets/onepager.css`, `assets/multipager.css`): pixel rows → `auto`/`fr`, `aspect-ratio: 16/9` on `.slide` inside a `min-width` media query; a narrow default that stacks areas and drops `overflow: hidden`.
2. **Scale scripts removed** from the `include-after-body` of both `.qmd` files, and the `transform`/`transform-origin` CSS that served them.
3. **`fill` that follows the cell's height:**
   - `room()` (`base.js`) returns `null` when no ancestor clips (narrow layout), so callers use their `heights` fallback.
   - `fit()` redraws when the width **or** the available height changes (observe the clipping cell as well as the element).
   - `facetPanels` (`games.js`) recomputes how many rows fit on resize, not only at first draw.
   - The map (`map.js`) and `games()` list get a `fill` option, like the charts, replacing `height=330` / `height=322` in the pagers. The map's `ResizeObserver` also reacts to height.
   - `exhibits.py`: `fill` added to `game_map`, `game_list`, `hourly`, `timeline` where needed.
4. **Alignment by structure, not nudges.** Panels in the same grid row get the same cell height, so they end level by construction (`align-items: stretch`). Where charts beside each other should share a baseline, they use one shared bottom-margin constant for their axis space (in `base.js`), not per-chart pixel offsets. `facetPanels` measures its header instead of subtracting constants. The `.s1 .op-left{margin-bottom:26px}` fix goes.
5. **Pager `.qmd` calls:** pixel `heights=[…]` swapped for `fill=True` in flexible rows; `heights` stay only as the narrow fallback.
6. **README:** the layout paragraph describes the grid and breakpoint instead of the fixed canvas.

## Validation

Render both pages, then screenshot in headless Chrome/Edge at:

- **1920×1080** (and 1920×3243 for the multipager): the current `slides/*.png` show what's on each slide, not a layout to match. Panels in a row end level and neighbouring axes share a baseline because of the grid, with no per-panel offsets left in the CSS or JS.
- **1366×768** (common laptop): nothing clipped mid-row, text not overlapping.
- **390 wide** (phone): one column, every chart readable, no horizontal scroll.
- Dark and light.

Then regenerate `slides/*.png` from the new pages.

## What this doesn't change

- `report.qmd` and its layout.
- Chart code beyond height handling; the charts' look, data and copy.
- The 16:9 look at 1920 wide, which is what the slide PNGs are for.
- The data, the bucket copy, the pipeline modules.
