"""Writes slides/*.png: a picture of each slide of the one-pager and multipager, at 1920 wide, for posting where HTML won't open.

Render the pages first (they're read from this folder). Dark by default; --light for light versions. Each image is twice
the size (device scale 2), 1920 CSS pixels wide and as tall as that slide's content.
"""
import argparse

from playwright.sync_api import sync_playwright

from bggcon_report.paths import ROOT

PAGES = {"onepager": ["onepager"], "multipager": ["multipager-1", "multipager-2", "multipager-3", "multipager-4"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--light", action="store_true", help="light versions in place of dark")
    args = parser.parse_args()
    out = ROOT / "slides"
    out.mkdir(exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1920, "height": 1080}, device_scale_factor=2, color_scheme="light" if args.light else "dark")
        for name, files in PAGES.items():
            page.goto((ROOT / f"{name}.html").as_uri())
            page.add_style_tag(content="html{scrollbar-gutter:auto;scrollbar-width:none}")  # the slides get the full 1920, no room kept for a scrollbar
            page.wait_for_load_state("networkidle")
            page.wait_for_timeout(1500)  # the charts draw after load
            slides = page.locator(".slide")
            assert slides.count() == len(files), f"{name}.html has {slides.count()} slides, expected {len(files)}"
            for i, file in enumerate(files):
                slides.nth(i).screenshot(path=out / f"{file}.png")
                print(out / f"{file}.png")
        browser.close()


if __name__ == "__main__":
    main()
