"""Writes trends.html: every game's demand chart on one page, with a menu for the smoothing."""
from bggcon_report.analysis.patterns import library_out
from bggcon_report.charts.trends import D, DEFAULT_HALF_LIFE, HALF_LIVES, MIN_CHECKOUTS, baseline, card
from bggcon_report.paths import ASSETS, DATA
from bggcon_report.readers.flat_files import games as all_games


def main():
    library, base = library_out(), baseline()
    games = [g for g in all_games.iter_rows(named=True) if g["copies"] and g["checkouts"] >= MIN_CHECKOUTS]
    page = (ASSETS / "trends.template.html").read_text(encoding="utf-8")
    for key, value in (("/*CSS*/", (ASSETS / "report.css").read_text(encoding="utf-8")), ("/*SMOOTH*/", str(HALF_LIVES)), ("/*DEFAULT*/", str(DEFAULT_HALF_LIFE)), ("/*STRIP*/", str(D)),
                       ("<!--CARDS-->", "".join(card(g, library, base) for g in games))):
        page = page.replace(key, value)
    (DATA / "trends.html").write_text(page, encoding="utf-8")
    print(len(games), "games")


if __name__ == "__main__":
    main()
