import json

import pytest

from url_processor import source_url
from url_processor.source_url import SourceMatch, file_extension, match_drive_url, match_source


@pytest.mark.parametrize(
    "url, subtype, identity",
    [
        ("https://drive.google.com/drive/folders/FOLD1", "folder", "FOLD1"),
        ("https://drive.google.com:443/drive/folders/FOLD1", "folder", "FOLD1"),
        ("http://drive.google.com:80/open?id=AbC", "unknown", "AbC"),
        ("https://drive.google.com/drive/folders/FOLD1?usp=sharing", "folder", "FOLD1"),
        ("https://drive.google.com/drive/u/0/folders/A-b_9/", "folder", "A-b_9"),
        ("https://drive.google.com/a/school.example.edu/drive/folders/AbC?usp=sharing", "folder", "AbC"),
        ("https://drive.google.com/drive/mobile/folders/AbC/", "folder", "AbC"),
        ("  http://WWW.Drive.Google.com/drive/folders/AbC#x  ", "folder", "AbC"),
        ("https://drive.google.com/file/d/A-b_9/view?usp=sharing", "file", "A-b_9"),
        ("  http://WWW.Drive.Google.com/file/d/AbC/view?usp=sharing#x  ", "file", "AbC"),
        ("https://docs.google.com/document/d/DOC1/edit", "document", "DOC1"),
        ("https://docs.google.com/spreadsheets/d/S1/edit", "spreadsheets", "S1"),
        ("https://docs.google.com/presentation/d/S2/edit", "presentation", "S2"),
        ("https://drive.google.com/open?id=AbC&usp=sharing", "unknown", "AbC"),
        ("https://drive.google.com/open/?id=AbC", "unknown", "AbC"),
        ("https://drive.google.com/drive/u/12/open?usp=sharing&id=AbC", "unknown", "AbC"),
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
        "https://user@drive.google.com:443/file/d/x",
        "https://drive.google.com:80/file/d/x",
        "http://drive.google.com:443/file/d/x",
        "https://drive.google.com:invalid/file/d/x",
        "https://docs.google.com/forms/d/e/X/viewform",
        "https://docs.google.com/drive/folders/ABC",
        "https://drive.google.com/document/d/ABC",
        "https://drive.google.com/drive/my-drive",
        "https://drive.google.com/drive/u/me/folders/ABC",
        "https://drive.google.com/drive/u/me/open?id=ABC",
        "https://drive.google.com/a/../drive/folders/ABC",
        "https://drive.google.com/a/example.edu/drive/folders/partial.invalid",
        "https://example.org/a/example.edu/drive/folders/ABC",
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


@pytest.mark.parametrize("ext, category", [
    ("PDF", "document"), ("pptx", "presentation"), ("ods", "spreadsheet"),
    ("mov", "video"), ("flac", "audio"), ("vtt", "text"),
])
def test_direct_files_preserve_the_download_url(ext, category):
    url = f"https://example.org//a.{ext}?token=a/b#page=2"
    assert match_source(url) == SourceMatch("file", None, category, url)
    assert file_extension(url) == ext.lower()


def test_file_ids_match_scraper_engine_across_refreshed_signatures():
    # IDs from scraper-engine's possible_storage_keys for the unsigned URLs.
    url = "https://WWW.Files.Example.org:443/slides.pdf?id=1"
    assert source_url.file_url_id(url) == "87fade9c82611c2b"
    assert source_url.file_url_id(url + "&X-Amz-Signature=abc#page=2") == "87fade9c82611c2b"
    assert source_url.file_url_id("files.example.org/slides.pdf?id=2") == "b57ed428cf17be37"


@pytest.mark.parametrize("url", [
    "https://docs.google.com/other.pdf", "drive.google.com/file/d/bad.pdf",
    "school.panopto.com/invalid.mp4", "https://m.youtube.com/watch.mp4",
    "https://example.org:8443/movie.mp4", "https://user@example.org:443/movie.mp4",
    "https://example.org/page?file=x.pdf", "https://example.org/a/", "example.pdf",
])
def test_provider_mismatches_and_pages_are_not_direct_files(url):
    assert match_source(url) is None


@pytest.mark.parametrize("path, ext", [("view.CFM?download=slides.pdf", "cfm"), ("folder/", ""), ("noext", "")])
def test_raw_extension_is_available_even_without_a_match(path, ext):
    url = "https://example.org/" + path
    assert file_extension(url) == ext
    assert match_source(url) is None


def test_new_source_needs_only_rules(tmp_path, monkeypatch):
    path = tmp_path / "sources.json"
    providers = {"talks": [
        {"url": "media.example.org/v1.0/{id}", "subtype": "recording"},
        {"url": "media.example.org/play?video={id}"},
    ]}
    path.write_text(json.dumps({"providers": providers, "extensions": {}}))
    rules, _ = source_url.load_rules(path)
    monkeypatch.setattr(source_url, "SOURCE_RULES", rules)
    match = match_source("https://media.example.org/v1.0/AbC/view")
    assert (match.kind, match.id, match.subtype) == ("talks", "AbC", "recording")
    assert match_source("https://media.example.org/play?t=1&video=AbC").id == "AbC"
    assert match_source("https://media.example.org/v1x0/AbC") is None


@pytest.mark.parametrize("template", ["no-id", "{id}?q={id}", "{typo}/{id}", "{subtype}/{id}"])
def test_invalid_template_identifies_rule(tmp_path, template):
    path = tmp_path / "sources.json"
    providers = {"talks": [{"url": f"host.test/{template}"}]}
    path.write_text(json.dumps({"providers": providers, "extensions": {}}))
    with pytest.raises(ValueError, match=r"talks\[0\]"):
        source_url.load_rules(path)


@pytest.mark.parametrize("extensions", [{"a": ["abc"], "b": ["abc"]}, {"a": [".abc"]}, {"a": "abc"}])
def test_invalid_extensions(tmp_path, extensions):
    path = tmp_path / "sources.json"
    path.write_text(json.dumps({"providers": {}, "extensions": extensions}))
    with pytest.raises(ValueError, match="extension"):
        source_url.load_rules(path)
