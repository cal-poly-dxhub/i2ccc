"""Google Drive URL matching shared by the collector and scraper."""
import json
import re
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

_RULES = Path(__file__).resolve().parents[2] / "shared" / "source_urls.json"
_DRIVE = json.loads(_RULES.read_text(encoding="utf-8"))["classifier"]["google_drive"]


@dataclass(frozen=True)
class DriveURL:
    subtype: str
    id: str
    url: str


def match_drive_url(url: str | None) -> DriveURL | None:
    """Match a Drive link, keeping case-sensitive IDs and ambiguous /open links."""
    if not url:
        return None
    try:
        parts = urlsplit(url.strip())
    except ValueError:
        return None
    host = parts.netloc.lower().removeprefix("www.")
    kinds = _DRIVE["item_kinds_by_host"].get(host)
    if parts.scheme not in ("http", "https") or not kinds:
        return None

    item = re.match(_DRIVE["item_path_pattern"], parts.path, re.ASCII)
    if item and item[1] in kinds:
        return DriveURL(item[1], item[2], f"https://{host}{item[0]}")
    if host != "drive.google.com":
        return None
    if folder := re.match(_DRIVE["folder_path_pattern"], parts.path, re.ASCII):
        return DriveURL("folder", folder[1], f"https://{host}{folder[0]}")

    if subtype := _DRIVE["query_subtypes"].get(parts.path):
        identity = parse_qs(parts.query).get(_DRIVE["id_query_param"], [""])[0]
        if re.fullmatch(_DRIVE["id_pattern"], identity, re.ASCII):
            return DriveURL(subtype, identity, url)
    return None


def sanitize_drive_url(url: str | None) -> str | None:
    """Strip editor suffixes and tracking parameters without losing query-based IDs."""
    match = match_drive_url(url)
    return match.url if match else url
