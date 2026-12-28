import json
import logging
import re
from abc import ABC, abstractmethod
from pathlib import Path
from urllib.parse import urlparse, urlunparse

logger = logging.getLogger(__name__)

# TODO
# shared/source_urls.json, with the keys "sources" and "classifier"
SOURCE_URLS: dict = json.loads(
    (Path(__file__).resolve().parents[2] / "shared" / "source_urls.json").read_text(
        encoding="utf-8"
    )
)

_DRIVE_URL_RE = re.compile(
    r"(https://(?:"
    r"drive\.google\.com/(?:file/d|drive/folders)"
    r"|docs\.google\.com/(?:document|spreadsheets|presentation)/d"
    r")/[\w-]+)"
)
_FOLDER_ID_RE = re.compile(r"/folders/([\w-]+)")
_FILE_ID_RE = re.compile(
    r"(?:drive\.google\.com/file|docs\.google\.com/(?:document|spreadsheets|presentation))"
    r"/d/([\w-]+)"
)


class SourceURL(ABC):
    def __init__(self, url: str, is_subscriber_content: bool = False):
        self.url = url
        self.is_subscriber_content = is_subscriber_content

    @abstractmethod
    def extract_id(self) -> str:
        pass

    @staticmethod
    def normalize(url: str) -> str:
        parts = urlparse(url.strip())
        host = parts.netloc.lower().removeprefix("www.")
        return urlunparse(("https", host, parts.path, "", "", ""))


class GoogleDriveURL(SourceURL):
    def __init__(self, url: str, is_subscriber_content: bool = False):
        super().__init__(url, is_subscriber_content)
        self.id = self.extract_id()

    def sanitize(self) -> str:
        match = _DRIVE_URL_RE.match(self.url)
        return match.group(1) if match else self.url


class GoogleDriveFolderURL(GoogleDriveURL):
    def extract_id(self) -> str:
        """Extract folder ID from a Google Drive folder URL."""
        if not (match := _FOLDER_ID_RE.search(self.url)):
            raise ValueError("Could not extract folder ID")
        return match.group(1)


class GoogleDriveFileURL(GoogleDriveURL):
    def extract_id(self) -> str:
        """Extract file ID from a Drive file or Google Docs/Sheets/Slides URL."""
        if not (match := _FILE_ID_RE.search(self.url)):
            raise ValueError("Could not extract file ID")
        return match.group(1)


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
            try:
                return cls(url, is_subscriber_content)
            except ValueError as e:
                logger.warning("Rejected URL: %s (%s)", url, e)
                return None
    logger.warning("Unsupported URL, skipping: %s", url)
    return None
