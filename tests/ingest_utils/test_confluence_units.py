"""
Unit tests for confluence_processor (URL helpers, download_file), ConfluenceScraper, S3Uploader.
"""

import sys
from pathlib import Path

import boto3
import pandas as pd
import pytest
import requests
import responses
from moto import mock_aws

COLLECTOR_SRC = (
    Path(__file__).resolve().parents[2] / "ingest_utils" / "confluence_processor"
)
sys.path.insert(0, str(COLLECTOR_SRC))

import confluence_processor as cp
from confluence_scraper import ConfluenceScraper
from s3_uploader import S3Uploader

PAGE = "https://wiki.example.org/calendar"


def test_drive_processing_list_only_includes_folders_and_ambiguous_open_links():
    import google_drive_processor as drive

    urls = [
        "https://drive.google.com/drive/u/1/folders/AbC?usp=sharing",
        "https://drive.google.com/open?id=F2",
        "https://drive.google.com/uc?id=FILE",
        "https://drive.google.com/file/d/FILE/view",
        "https://example.org/?next=drive.google.com/drive/folders/BAD",
    ]
    assets = pd.DataFrame({"url": urls, "is_subscriber_content": [True, False, False, False, False]})
    assert drive.create_processing_list(assets) == [
        {"url": urls[0], "folder_id": "AbC", "is_subscriber": True},
        {"url": urls[1], "folder_id": "F2", "is_subscriber": False},
    ]


# ---------- download_file ----------


@responses.activate
def test_download_file_writes_body_and_sends_browser_user_agent(tmp_path):
    responses.add(responses.GET, "https://example.org/f.pdf", body=b"pdf-bytes")
    out = tmp_path / "f.pdf"
    assert cp.download_file("https://example.org/f.pdf", str(out)) == str(out)
    assert out.read_bytes() == b"pdf-bytes"
    assert "Mozilla" in responses.calls[0].request.headers["User-Agent"]


@responses.activate
def test_download_file_http_error_returns_none_and_writes_nothing(tmp_path):
    responses.add(responses.GET, "https://example.org/f.pdf", status=404)
    out = tmp_path / "f.pdf"
    assert cp.download_file("https://example.org/f.pdf", str(out)) is None
    assert not out.exists()


@responses.activate
def test_download_file_connection_error_returns_none(tmp_path):
    responses.add(
        responses.GET,
        "https://example.org/f.pdf",
        body=requests.ConnectionError("down"),
    )
    assert (
        cp.download_file("https://example.org/f.pdf", str(tmp_path / "f.pdf")) is None
    )


def test_authorization_header_only_with_token():
    assert "Authorization" not in ConfluenceScraper(PAGE).headers
    assert ConfluenceScraper(PAGE, "tok").headers["Authorization"] == "Bearer tok"


# ---------- ConfluenceScraper.scrape_assets ----------


def _page(*asset_cells, header="Assets"):
    rows = "".join(
        f"<tr><td>d</td><td>t</td><td>w</td><td>x</td><td>{cell}</td></tr>"
        for cell in asset_cells
    )
    return (
        f"<table><thead><tr><th>Date</th><th>{header}</th></tr></thead>"
        f"<tbody>{rows}</tbody></table>"
    )


def _scrape(html, status=200):
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PAGE, body=html, status=status)
        return ConfluenceScraper(PAGE).scrape_assets()


def test_scrape_keeps_drive_folders_with_trailing_slashes():
    url = "https://drive.google.com/drive/u/1/folders/AbC"
    assets = _scrape(_page(f'<a href="{url}/">folder</a>'))
    assert [asset["url"] for asset in assets] == [url]


@pytest.fixture
def collector_config(tmp_path, monkeypatch, s3):
    monkeypatch.chdir(tmp_path)
    config = {"confluence_urls": [PAGE], "s3_bucket_name": "bkt", "aws_region": "us-east-1"}
    monkeypatch.setattr(cp, "load_config", lambda **kwargs: config)
    return config


def test_collector_only_downloads_matched_files(collector_config):
    captions = "https://files.example.org//talk.vtt?token=a/b"
    page = _page(
        '<a href="https://school.panopto.com/invalid.mp4">video</a>'
        '<a href="https://drive.google.com/file/d/AbC/preview.mp4">preview</a>'
        '<a href="https://docs.google.com/other.pdf">slides</a>'
        '<a href="/slides.pptx">presentation</a>'
        f'<a href="{captions}#part">captions</a><a href="/talk.m4a">audio</a>',
        '<a href="https://drive.google.com:443/drive/folders/F1/">folder</a>',
    )
    with responses.RequestsMock() as http:
        http.get(PAGE, body=page)
        http.get(captions, body=b"captions")
        http.get("https://wiki.example.org/talk.m4a", body=b"audio")
        result = cp.main()
        assert len(http.calls) == 3
    assert result["uploaded_files"] == ["talk-aec3cea7c3332b78.vtt", "talk-88d9d7249c7f63a3.m4a"]
    assert result["drive_folders_deferred"] == 1
    assert "https://drive.google.com/drive/folders/F1" in pd.read_csv(cp.ASSET_LINKS_CSV).url.values


@pytest.mark.parametrize("skip", [True, False])
def test_same_filename_keeps_distinct_files_across_runs(collector_config, s3, skip):
    collector_config.update(skip_existing_s3_files=skip, s3_subfolder="docs/")
    origins = ["files.example.org/a", "files.example.org/b", "other.example.org/b"]

    def collect(sources, token):
        links = {f"https://{origin}/slides.pdf?token={token}/part": origin for origin in sources}
        with responses.RequestsMock(assert_all_requests_are_fired=False) as http:
            http.get(PAGE, body=_page(*(f'<a href="{url}">slides</a>' for url in links)))
            for url, origin in links.items():
                http.get(url, body=origin)
            result = cp.main()
            assert len(http.calls) == 1 + result["uploaded"]
        return result["uploaded_files"]

    keys = []
    for origin in origins:
        keys.extend(collect([origin], "first"))
    assert len(set(keys)) == len(origins)
    assert all(k.startswith("docs/") and k.endswith(".pdf") and "first" not in k for k in keys)
    assert collect(reversed(origins), "rotated") == ([] if skip else keys[::-1])
    assert collect(origins[:1], "again") == ([] if skip else keys[:1])
    for key, origin in zip(keys, origins):
        assert s3.get_object(Bucket="bkt", Key=key)["Body"].read() == origin.encode()


def test_scrape_mp4_suppresses_vtt_and_m4a_in_same_cell():
    assets = _scrape(
        _page(
            '<a href="/d/rec.mp4">v</a><a href="/d/rec.vtt">c</a><a href="/d/rec.m4a">a</a>'
            '<a href="/d/slides.pdf">s</a>'
        )
    )
    assert [(a["url"], a["file_type"]) for a in assets] == [
        ("https://wiki.example.org/d/rec.mp4", "mp4"),
        ("https://wiki.example.org/d/slides.pdf", "pdf"),
    ]


def test_scrape_keeps_vtt_when_no_mp4_in_cell():
    assets = _scrape(_page('<a href="/d/rec.vtt">c</a>'))
    assert [a["file_type"] for a in assets] == ["vtt"]


def test_scrape_skips_folder_links_and_thumbnails_but_keeps_other_images():
    assets = _scrape(
        _page(
            '<a href="/folder/">f</a><img src="/download/thumbnails/1/x.png">'
            '<img src="/images/pic.png">'
        )
    )
    assert [a["url"] for a in assets] == ["https://wiki.example.org/images/pic.png"]


def test_scrape_links_come_before_images_and_urls_are_absolute():
    assets = _scrape(
        _page('<img src="/i/pic.png"><a href="https://other.example.org/a.pdf">a</a>')
    )
    assert [a["url"] for a in assets] == [
        "https://other.example.org/a.pdf",
        "https://wiki.example.org/i/pic.png",
    ]


def test_scrape_subscriber_marker_applies_to_whole_cell_case_insensitive():
    assets = _scrape(
        _page(
            '<a href="/a.pdf">a</a><a href="/b.mp4">b</a> (Subscribers)',
            '<a href="/c.pdf">c</a>',
        )
    )
    assert [a["is_subscriber_content"] for a in assets] == [True, True, False]


def test_scrape_ignores_rows_with_fewer_than_five_cells():
    html = (
        "<table><thead><tr><th>Assets</th></tr></thead><tbody>"
        '<tr><td colspan="5"><a href="/a.pdf">a</a></td></tr></tbody></table>'
    )
    assert _scrape(html) == []


def test_scrape_accepts_meeting_assets_header():
    assert len(_scrape(_page('<a href="/a.pdf">a</a>', header="Meeting Assets"))) == 1


def test_scrape_picks_first_table_with_assets_header():
    other = "<table><thead><tr><th>Other</th></tr></thead><tbody></tbody></table>"
    assert len(_scrape(other + _page('<a href="/a.pdf">a</a>'))) == 1


def test_scrape_no_matching_table_returns_empty():
    assert _scrape(_page('<a href="/a.pdf">a</a>', header="Other")) == []


def test_scrape_http_error_returns_empty():
    assert _scrape("", status=403) == []


def test_scrape_sends_bearer_token():
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PAGE, body=_page('<a href="/a.pdf">a</a>'))
        ConfluenceScraper(PAGE, "tok").scrape_assets()
        assert rsps.calls[0].request.headers["Authorization"] == "Bearer tok"


# ---------- S3Uploader ----------


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="bkt")
        yield client


@pytest.fixture
def src(tmp_path):
    p = tmp_path / "f.txt"
    p.write_text("hello")
    return str(p)


def test_upload_sets_member_content_and_optional_metadata(s3, src):
    up = S3Uploader("bkt", "us-east-1")
    assert up.upload_file(
        src,
        "sub\\f.txt",
        True,
        source_url="u",
        parent_folder_name="n",
        parent_folder_url="pu",
        relative_start_time=0,
    )
    meta = s3.head_object(Bucket="bkt", Key="sub/f.txt")["Metadata"]
    assert meta == {
        "member-content": "true",
        "source-url": "u",
        "parent-folder-name": "n",
        "parent-folder-url": "pu",
        "relative-start-time": "0",
    }


def test_upload_minimal_metadata(s3, src):
    S3Uploader("bkt", "us-east-1").upload_file(src, "f.txt", False)
    assert s3.head_object(Bucket="bkt", Key="f.txt")["Metadata"] == {
        "member-content": "false"
    }


def test_upload_failure_returns_false(s3, src):
    assert S3Uploader("nope", "us-east-1").upload_file(src, "f.txt", False) is False


def test_file_exists_checks_key_and_quarantine_prefix(s3):
    s3.put_object(Bucket="bkt", Key="a.txt", Body=b"x")
    s3.put_object(Bucket="bkt", Key="quarantine/b.txt", Body=b"x")
    up = S3Uploader("bkt", "us-east-1")
    assert up.file_exists("a.txt")
    assert up.file_exists("b.txt")
    assert not up.file_exists("c.txt")


def test_skip_if_exists_does_not_overwrite(s3, src):
    s3.put_object(Bucket="bkt", Key="f.txt", Body=b"old")
    up = S3Uploader("bkt", "us-east-1")
    assert up.upload_file(src, "f.txt", False, skip_if_exists=True) is True
    assert s3.get_object(Bucket="bkt", Key="f.txt")["Body"].read() == b"old"


def test_existing_keys_listed_once_and_updated_after_upload(s3, src):
    up = S3Uploader("bkt", "us-east-1")
    assert not up.file_exists("f.txt")  # loads and caches the listing
    up.upload_file(src, "f.txt", False)
    assert up.file_exists("f.txt")  # cache updated, no re-list
