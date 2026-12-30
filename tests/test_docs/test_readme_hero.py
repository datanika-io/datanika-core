"""core#1840 — README hero, screenshot, shorter path to Quick Start, one star line."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
README = ROOT / "README.md"
SCREENSHOT = "docs/images/csv-first-run.png"
STAR_LINE = (
    "If this saved you a glue repo, a star on this repository helps the next person find it."
)
HERO = (
    "Open-source data pipeline platform — Extract, Load, Transform, "
    "and Orchestrate from a single UI."
)


def _text() -> str:
    return README.read_text(encoding="utf-8")


def test_hero_sentence_comes_before_quick_start() -> None:
    text = _text()
    assert HERO in text
    assert text.index(HERO) < text.index("## Quick Start")


def test_existing_screenshot_is_in_the_hero() -> None:
    text = _text()
    assert SCREENSHOT in text
    assert text.index(SCREENSHOT) < text.index("## Quick Start")
    path = ROOT / SCREENSHOT
    assert path.is_file()
    assert path.stat().st_size > 0
    assert f"]({SCREENSHOT})" in text


def test_quick_start_comes_before_features() -> None:
    text = _text()
    assert text.index("## Quick Start") < text.index("## Features")


def test_releases_come_after_features() -> None:
    text = _text()
    assert text.index("## Features") < text.index("## Releases")


def test_one_star_line_follows_quick_start() -> None:
    text = _text()
    assert text.count(STAR_LINE) == 1
    assert text.index("## Quick Start") < text.index(STAR_LINE) < text.index("## Features")


def test_readme_does_not_add_a_gif() -> None:
    text = _text().lower()
    assert ".gif" not in text
