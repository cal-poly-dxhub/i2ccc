import json

import pytest

from url_processor import source_url
from url_processor.source_url import match_drive_url, match_source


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
        ("drive.google.com/open?next=https://example.org&id=AbC", "unknown", "AbC"),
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
        "https://user:pw@drive.google.com/file/d/x",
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


def test_panopto_matches_subdomains_and_normalizes_ids_only_when_configured():
    url = "https://school.panopto.eu/panopto/Pages/EMBED.aspx?start=2&id=AbC-1"
    match = match_source(url)
    assert (match.kind, match.id) == ("panopto", "abc-1")
    assert match_drive_url(url) is None
    assert match_source(url.replace(".eu/", ".eu.example.org/")) is None
    assert match_source(url.replace(".aspx", "Xaspx")) is None


def test_new_source_needs_only_rules(tmp_path, monkeypatch):
    path = tmp_path / "sources.json"
    path.write_text(json.dumps({"talks": [
        {"url": "media.example.org/v1.0/{id}", "subtype": "recording"},
        {"url": "media.example.org/play?video={id}"},
    ]}))
    monkeypatch.setattr(source_url, "SOURCE_RULES", source_url.load_rules(path))
    match = match_source("https://media.example.org/v1.0/AbC/view")
    assert (match.kind, match.id, match.subtype) == ("talks", "AbC", "recording")
    assert match_source("https://media.example.org/play?t=1&video=AbC").id == "AbC"
    assert match_source("https://media.example.org/v1x0/AbC") is None


@pytest.mark.parametrize("template", ["no-id", "{id}?q={id}", "{typo}/{id}", "{subtype}/{id}"])
def test_invalid_template_identifies_rule(tmp_path, template):
    path = tmp_path / "sources.json"
    path.write_text(json.dumps({"talks": [{"url": f"host.test/{template}"}]}))
    with pytest.raises(ValueError, match=r"talks\[0\]"):
        source_url.load_rules(path)
