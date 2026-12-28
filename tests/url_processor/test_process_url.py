"""
Tests for GoogleDriveURL.sanitize (src/url_processor/source_url.py).

Mirrors every case of confluence_processor._sanitize_drive_file_url
(tests/ingest_utils/test_confluence_units.py) and adds the cases that the
single combined regex is meant to handle.
"""

import sys
from pathlib import Path

import pytest

from url_processor.source_url import from_url

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))


def sanitize(url):
    source = from_url(url) if url else None
    return source.sanitize() if source else url


@pytest.mark.parametrize(
    "url, expected",
    [
        # empty input is returned as given
        (None, None),
        ("", ""),
        # file
        (
            "https://drive.google.com/file/d/ABC123/view?usp=sharing",
            "https://drive.google.com/file/d/ABC123",
        ),
        (
            "https://drive.google.com/file/d/ABC123/view?usp=drivesdk",
            "https://drive.google.com/file/d/ABC123",
        ),
        (
            "https://drive.google.com/file/d/ABC123",
            "https://drive.google.com/file/d/ABC123",
        ),
        (
            "https://drive.google.com/file/d/ABC123?usp=sharing",
            "https://drive.google.com/file/d/ABC123",
        ),
        # native Docs, Sheets, Slides
        (
            "https://docs.google.com/document/d/DOC1/edit#heading=h.x",
            "https://docs.google.com/document/d/DOC1",
        ),
        (
            "https://docs.google.com/spreadsheets/d/SHEET1/edit",
            "https://docs.google.com/spreadsheets/d/SHEET1",
        ),
        (
            "https://docs.google.com/presentation/d/SLIDE1/edit",
            "https://docs.google.com/presentation/d/SLIDE1",
        ),
        # folder
        (
            "https://drive.google.com/drive/folders/FOLD1?usp=sharing",
            "https://drive.google.com/drive/folders/FOLD1",
        ),
        (
            "https://drive.google.com/drive/folders/FOLD1",
            "https://drive.google.com/drive/folders/FOLD1",
        ),
        # IDs with underscores and hyphens
        (
            "https://drive.google.com/file/d/A-b_9/view",
            "https://drive.google.com/file/d/A-b_9",
        ),
        # not a Drive file or folder: returned unchanged
        ("https://example.org/file.pdf?x=1", "https://example.org/file.pdf?x=1"),
        (
            "https://docs.google.com/forms/d/e/X/viewform",
            "https://docs.google.com/forms/d/e/X/viewform",
        ),
        (
            "https://drive.google.com/open?id=FILE1",
            "https://drive.google.com/open?id=FILE1",
        ),
    ],
)
def test_sanitize(url, expected):
    assert sanitize(url) == expected
