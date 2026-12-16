import pytest

from url_processor.source_url import match_drive_url


@pytest.mark.parametrize(
    "url, subtype, identity",
    [
        ("https://drive.google.com/drive/folders/FOLD1", "folder", "FOLD1"),
        ("https://drive.google.com/drive/folders/FOLD1?usp=sharing", "folder", "FOLD1"),
        ("https://drive.google.com/drive/u/0/folders/A-b_9/", "folder", "A-b_9"),
        ("  http://WWW.Drive.Google.com/drive/folders/AbC#x  ", "folder", "AbC"),
        ("https://drive.google.com/file/d/A-b_9/view?usp=sharing", "file", "A-b_9"),
        ("  http://WWW.Drive.Google.com/file/d/AbC/view?usp=sharing#x  ", "file", "AbC"),
        ("https://docs.google.com/document/d/DOC1/edit", "document", "DOC1"),
        ("https://docs.google.com/spreadsheets/d/S1/edit", "spreadsheets", "S1"),
        ("https://docs.google.com/presentation/d/S2/edit", "presentation", "S2"),
        ("https://drive.google.com/open?id=AbC&usp=sharing", "unknown", "AbC"),
        ("https://drive.google.com/uc?export=download&id=F%2D1", "file", "F-1"),
        ("https://drive.google.com/folderview?id=FOLD1", "folder", "FOLD1"),
        ("https://drive.google.com/embeddedfolderview?id=F2", "folder", "F2"),
    ],
)
def test_match_drive_url(url, subtype, identity):
    match = match_drive_url(url)
    assert (match.subtype, match.id) == (subtype, identity)


@pytest.mark.parametrize(
    "url",
    [
        None,
        "",
        "not a url",
        "https://[bad",
        "ftp://drive.google.com/file/d/ABC",
        "https://example.org/file.pdf",
        "https://example.org/?next=https://drive.google.com/file/d/ABC",
        "https://drive.google.com.evil.com/file/d/ABC",
        "https://drive.google.com@evil.com/drive/folders/ABC",
        "https://docs.google.com/forms/d/e/X/viewform",
        "https://docs.google.com/drive/folders/ABC",
        "https://drive.google.com/document/d/ABC",
        "https://drive.google.com/drive/my-drive",
        "https://drive.google.com/drive/u/me/folders/ABC",
        "https://drive.google.com/file/d/partial.invalid/view",
        "https://drive.google.com/drive/folders/ABC!",
        "https://drive.google.com/open?id=",
        "https://drive.google.com/open?id=bad%2Fid",
        "https://drive.google.com/other?id=ABC",
        "https://example.hosted.panopto.com/Panopto/Pages/Viewer.aspx?id=ABC",
    ],
)
def test_unrelated_or_invalid_urls(url):
    assert match_drive_url(url) is None
