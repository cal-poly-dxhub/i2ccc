import pytest

from url_processor.source_url import sanitize_drive_url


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
        (
            "  http://WWW.Drive.Google.com/file/d/AbC/view?usp=sharing#x  ",
            "https://drive.google.com/file/d/AbC",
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
    assert sanitize_drive_url(url) == expected
