"""Where the files live."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]  # analysis/bggcon-2026
ASSETS = ROOT / "assets"  # chart code, styles and page templates
DATA = ROOT.parents[1] / "data" / "bggcon-2026"  # gitignored: source files in, built pages out
