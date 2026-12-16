import json
import logging
import re
from abc import ABC, abstractmethod
from pathlib import Path
from urllib.parse import urlparse, urlunparse

logger = logging.getLogger(__name__)

# shared/source_urls.json, with the keys "sources" and "classifier"
SOURCE_URLS: dict = json.loads(
    (Path(__file__).resolve().parents[2] / "shared" / "source_urls.json").read_text(
        encoding="utf-8"
    )
)

print(json.dumps(SOURCE_URLS, indent=2))

_DRIVE_URL_RE = re.compile(
    r"(https://(?:"
    r"drive\.google\.com/(?:file/d|drive/folders)"
    r"|docs\.google\.com/(?:document|spreadsheets|presentation)/d"
    r")/[\w-]+)"
)


class SourceURL(ABC):
    def __init__(self, url: str, is_subscriber_content: bool = False):
        self.url = url
        self.is_subscriber_content = is_subscriber_content

    @abstractmethod
    def extract_id(self) -> int:
        pass

    def normalize(url: str) -> str:
        parts = urlparse(url.strip())
        host = parts.netloc.lower().removeprefix("www.")
        return urlunparse(("https", host, parts.path, "", "", ""))


class GoogleDriveURL(SourceURL):
    def extract_id(self) -> int:
        pass

    def sanitize(self, url) -> str:
        if not url:
            return url
        match = _DRIVE_URL_RE.match(url)
        return match.group(1) if match else url


class GoogleDriveFolderURL(GoogleDriveURL):
    def extract_id(self):
        """Extract folder ID from a Google Drive folder URL."""
        if not (match := _FOLDER_ID_RE.search(url)):
            raise ValueError(f"Could not extract folder ID from URL: {url}")
        return match.group(1)

    def sanitize(self):
        pass


class GoogleDriveFileURL(GoogleDriveURL):
    pass


# class PanaptoURL:
#     def __init__(self, url: str):
#         self.url = url

# TODO
CLASS_REGISTRY = [
    (GoogleDriveFolderURL, r"https://drive\.google\.com/drive/.*folders/.+"),
    (
        GoogleDriveFileURL,
        r"https://(?:drive\.google\.com/file/d"
        r"|docs\.google\.com/(?:document|spreadsheets|presentation)/d)/.+",
    ),
]


def from_url(url: str, is_subscriber_content: bool = False) -> SourceURL:
    url = SourceURL.normalize(url)
    for cls, pattern in CLASS_REGISTRY:
        if re.match(pattern, url):
            return cls(url, is_subscriber_content)
    logger.warning("Unsupported URL, skipping: %s", url)
    return None
