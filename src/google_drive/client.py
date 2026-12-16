from __future__ import annotations

import json
import logging
import os
import re

from google.oauth2 import service_account
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build

# TODO: Move into config?
SCOPES = ["https://www.googleapis.com/auth/drive.readonly"]
# SERVICE_ACCOUNT_FILE = os.get("GOOGLE_DRIVE_CREDENTIALS")
FILE_FIELDS = (
    "id,name,mimeType,size,shortcutDetails,exportLinks,modifiedTime,version,md5Checksum"
)
PAGE_SIZE = 100
NUM_RETRIES = 3

_FOLDER_ID_RE = re.compile(r"/folders/([A-Za-z0-9_-]+)")

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# TODO: Consider breaking apart further into subclasses, like GoogleDriveSearcher, DriveFile, etc


class GoogleDriveClient:
    def __init__(self, credentials: Credentials, scopes: list[str]):
        """
        credentials: google oauth2 credentials for the service account
        scopes: the permitted API scopes the client can call
        """

        self.credentials = credentials
        self.service = build("drive", "v3", credentials=credentials)

    @classmethod
    def from_env(cls) -> GoogleDriveClient:
        """
        Builds a client from a service account key. Reads the key JSON from
        GOOGLE_SERVICE_ACCOUNT_JSON (cloud job), else from the file named by
        GOOGLE_DRIVE_CREDENTIALS (local run).
        """
        key_json = os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON")
        if key_json:
            service_account_info = json.loads(key_json)
        else:
            path = os.environ.get("GOOGLE_DRIVE_CREDENTIALS")
            if not path:
                raise RuntimeError(
                    "No Google credentials found. Set GOOGLE_SERVICE_ACCOUNT_JSON or GOOGLE_DRIVE_CREDENTIALS."
                )
            with open(path) as f:
                service_account_info = json.load(f)

        credentials = service_account.Credentials.from_service_account_info(
            service_account_info,
            scopes=SCOPES,
        )
        return cls(credentials, SCOPES)

    def list_folder(self, folder_id: str) -> list[dict]:
        """Lists metadata for every item in a given folder."""
        query = f"'{folder_id}' in parents and trashed = false"
        fields = f"nextPageToken,incompleteSearch,files({FILE_FIELDS})"

        items = []
        page_token = None
        while True:
            response = (
                self.service.files()
                .list(
                    q=query,
                    pageSize=PAGE_SIZE,
                    pageToken=page_token,
                    fields=fields,
                    orderBy="folder,name",
                    supportsAllDrives=True,
                    includeItemsFromAllDrives=True,
                )
                .execute(num_retries=NUM_RETRIES)
            )

            items += response.get("files", [])
            page_token = response.get("nextPageToken")
            if not page_token:
                if len(items) == 0:
                    logger.warning("Listing folder %s returned no items", folder_id)
                else:
                    logger.info("Listed %d items in folder %s", len(items), folder_id)
                return items
