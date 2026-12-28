"""
Tests for URL matching in src/url_processor/source_url.py:
from_url() picks the class for a URL, and returns None (with a warning) for no match.
"""

import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from url_processor.source_url import (
    GoogleDriveFileURL,
    GoogleDriveFolderURL,
    SourceURL,
    from_url,
)

# ---------- from_url: folder URLs ----------


@pytest.mark.parametrize(
    "url",
    [
        "https://drive.google.com/drive/folders/FOLD1",
        "https://drive.google.com/drive/folders/FOLD1?usp=sharing",
        "https://drive.google.com/drive/u/0/folders/FOLD1",
        "https://drive.google.com/drive/folders/A-b_9",
        # input is normalized before matching
        "http://drive.google.com/drive/folders/FOLD1",
        "https://DRIVE.google.com/drive/folders/FOLD1",
        "https://www.drive.google.com/drive/folders/FOLD1",
        "  https://drive.google.com/drive/folders/FOLD1  ",
        "https://drive.google.com/drive/folders/FOLD1#section",
    ],
)
def test_from_url_folder(url):
    assert isinstance(from_url(url), GoogleDriveFolderURL)


# ---------- from_url: file URLs ----------


@pytest.mark.parametrize(
    "url",
    [
        "https://drive.google.com/file/d/ABC123/view?usp=sharing",
        "https://drive.google.com/file/d/ABC123/view?usp=drivesdk",
        "https://drive.google.com/file/d/ABC123",
        "https://drive.google.com/file/d/A-b_9/view",
        "http://drive.google.com/file/d/ABC123/view",
        "https://DRIVE.google.com/file/d/ABC123/view",
        "https://www.drive.google.com/file/d/ABC123/view",
        "  https://drive.google.com/file/d/ABC123/view  ",
    ],
)
def test_from_url_file(url):
    assert isinstance(from_url(url), GoogleDriveFileURL)


@pytest.mark.parametrize(
    "url",
    [
        "https://docs.google.com/document/d/DOC1/edit",
        "https://docs.google.com/spreadsheets/d/SHEET1/edit",
        "https://docs.google.com/presentation/d/SLIDE1/edit",
    ],
)
def test_from_url_native_google_files(url):
    assert isinstance(from_url(url), GoogleDriveFileURL)


def test_folder_is_not_a_file_and_file_is_not_a_folder():
    folder = from_url("https://drive.google.com/drive/folders/FOLD1")
    file = from_url("https://drive.google.com/file/d/ABC123/view")
    assert not isinstance(folder, GoogleDriveFileURL)
    assert not isinstance(file, GoogleDriveFolderURL)


def test_from_url_stores_the_normalized_url():
    result = from_url("  http://WWW.Drive.Google.com/file/d/AbC/view?usp=sharing#x ")
    assert result.url == "https://drive.google.com/file/d/AbC/view"


# ---------- from_url: no match ----------


@pytest.mark.parametrize(
    "url",
    [
        # other sites
        "https://example.org/file.pdf",
        "https://www.youtube.com/watch?v=abcDEF12345",
        # Google, but not a file or folder
        "https://docs.google.com/forms/d/e/X/viewform",
        "https://drive.google.com/",
        "https://drive.google.com/drive/my-drive",
        # Drive forms the registry does not recognize
        "https://drive.google.com/open?id=FILE1",
        "https://drive.google.com/uc?export=download&id=FILE1",
        "https://drive.google.com/folderview?id=FOLD1",
        # the Drive URL is not at the start
        "https://example.org/?next=https://drive.google.com/file/d/ABC123",
        # look-alike host
        "https://drive.google.com.evil.com/file/d/ABC123",
        # not URLs
        "not a url",
        "",
    ],
)
def test_from_url_no_match_returns_none(url):
    assert from_url(url) is None


def test_from_url_no_match_logs_warning(caplog):
    with caplog.at_level(logging.WARNING, logger="url_processor.source_url"):
        from_url("https://example.org/x")
    assert "Unsupported URL" in caplog.text
    assert "https://example.org/x" in caplog.text


def test_from_url_match_does_not_log_warning(caplog):
    with caplog.at_level(logging.WARNING, logger="url_processor.source_url"):
        from_url("https://drive.google.com/file/d/ABC123/view")
    assert "Unsupported URL" not in caplog.text


# ---------- SourceURL.normalize ----------


@pytest.mark.parametrize(
    "url, expected",
    [
        ("https://drive.google.com/file/d/A/view", "https://drive.google.com/file/d/A/view"),
        ("http://drive.google.com/file/d/A/view", "https://drive.google.com/file/d/A/view"),
        ("https://DRIVE.Google.COM/file/d/A/view", "https://drive.google.com/file/d/A/view"),
        ("https://www.drive.google.com/file/d/A/view", "https://drive.google.com/file/d/A/view"),
        ("  https://drive.google.com/file/d/A/view  ", "https://drive.google.com/file/d/A/view"),
        # query and fragment dropped
        ("https://drive.google.com/file/d/A/view?usp=sharing#x", "https://drive.google.com/file/d/A/view"),
        ("https://drive.google.com/drive/folders/F1?usp=sharing", "https://drive.google.com/drive/folders/F1"),
        # IDs are case-sensitive: the path keeps its case
        ("https://drive.google.com/file/d/AbCd/view", "https://drive.google.com/file/d/AbCd/view"),
    ],
)
def test_normalize(url, expected):
    assert SourceURL.normalize(url) == expected


@pytest.mark.parametrize(
    "url, expected_id",
    [
        ("https://drive.google.com/file/d/1AbC_d-9/view?usp=sharing", "1AbC_d-9"),
        ("https://docs.google.com/document/d/1DocId/edit", "1DocId"),
        ("https://docs.google.com/spreadsheets/d/1SheetId/edit#gid=0", "1SheetId"),
        ("https://docs.google.com/presentation/d/1SlideId/edit", "1SlideId"),
    ],
)
def test_file_url_extracts_id(url, expected_id):
    assert GoogleDriveFileURL(url).id == expected_id
    assert from_url(url).id == expected_id


def test_file_url_without_id_raises():
    with pytest.raises(ValueError):
        GoogleDriveFileURL("https://drive.google.com/file/")
