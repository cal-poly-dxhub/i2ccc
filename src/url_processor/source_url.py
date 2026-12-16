import re
from abc import ABC, abstractmethod

_DRIVE_URL_RE = re.compile(
    r"(https://(?:"
    r"drive\.google\.com/(?:file/d|drive/folders)"
    r"|docs\.google\.com/(?:document|spreadsheets|presentation)/d"
    r")/[\w-]+)"
)


class SourceURL(ABC):
    def __init__(self):
        pass

    @abstractmethod
    def extract_id(self) -> int:
        pass


class GoogleDriveURL(SourceURL):
    def extract_id(self) -> int:
        pass

    def sanitize(self, url) -> str:
        if not url:
            return url
        match = _DRIVE_URL_RE.match(url)
        return match.group(1) if match else url


class GoogleDriveFolderURL:
    def __init__(self, url: str):
        self.url = url

    def extract_id():
        """Extract folder ID from a Google Drive folder URL."""
        if not (match := _FOLDER_ID_RE.search(url)):
            raise ValueError(f"Could not extract folder ID from URL: {url}")
        return match.group(1)

    def sanitize():
        pass


class GoogleDriveFileURL:
    def __init__(self, url: str):
        self.url = url


# class PanaptoURL:
#     def __init__(self, url: str):
#         self.url = url


URL_TYPES = [GoogleDriveFolderURL, GoogleDriveFileURL]
