"""core#1841 — GitHub social preview PNG is committed at the documented path."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PREVIEW = ROOT / "docs" / "assets" / "social-preview.png"
PNG_SIG = b"\x89PNG\r\n\x1a\n"
# GitHub recommends 1280x640 and requires the file to stay under 1 MB.
WIDTH = 1280
HEIGHT = 640
MAX_BYTES = 1_000_000


def _png_size(data: bytes) -> tuple[int, int]:
    assert data[:8] == PNG_SIG
    assert data[12:16] == b"IHDR"
    width = int.from_bytes(data[16:20], "big")
    height = int.from_bytes(data[20:24], "big")
    return width, height


def test_social_preview_png_is_committed() -> None:
    assert PREVIEW.is_file()
    data = PREVIEW.read_bytes()
    assert data[:8] == PNG_SIG
    assert 0 < len(data) < MAX_BYTES


def test_social_preview_png_is_1280_by_640() -> None:
    data = PREVIEW.read_bytes()
    assert _png_size(data) == (WIDTH, HEIGHT)
