"""
Unit tests for google_drive_processor.walk_folders_recursively.

Spec: recursively process a Drive folder, including subfolders and files, and
return one complete flat list of the files to process.
"""

import ast
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO = Path(__file__).resolve().parents[2]
COLLECTOR_SRC = REPO / "ingest_utils" / "confluence_processor"

FOLDER = "application/vnd.google-apps.folder"


@pytest.fixture(scope="module")
def walk():
    # google_drive_processor calls main() at import time (a real Drive sync),
    # so load the module source without that top-level call.
    sys.path.insert(0, str(COLLECTOR_SRC))
    sys.path.insert(0, str(REPO / "src"))
    try:
        path = COLLECTOR_SRC / "google_drive_processor.py"
        tree = ast.parse(path.read_text())
        tree.body = [
            n
            for n in tree.body
            if not (
                isinstance(n, ast.Expr)
                and isinstance(n.value, ast.Call)
                and getattr(n.value.func, "id", None) == "main"
            )
        ]
        namespace = {"__name__": "google_drive_processor_under_test"}
        exec(compile(tree, str(path), "exec"), namespace)
    finally:
        sys.path.remove(str(COLLECTOR_SRC))
        sys.path.remove(str(REPO / "src"))
    return namespace["walk_folders_recursively"]


class FakeDriveClient:
    """Serves a made-up tree: {folder_id: {"name": str, "items": [...]}}."""

    def __init__(self, tree):
        self.tree = tree
        self.listed = []
        self.service = self  # client.service.files().get(...).execute()

    def list_folder(self, folder_id):
        self.listed.append(folder_id)
        return self.tree[folder_id]["items"]

    def files(self):
        return self

    def get(self, fileId, **_):
        self._current = fileId
        return self

    def execute(self):
        return {"name": self.tree[self._current]["name"]}


def _file(file_id, name, mime="application/pdf"):
    return {
        "id": file_id,
        "name": name,
        "mimeType": mime,
        "webViewLink": f"https://drive.google.com/file/d/{file_id}/view",
        "size": 1,
    }


def _folder(folder_id, name):
    return {
        "id": folder_id,
        "name": name,
        "mimeType": FOLDER,
        "webViewLink": f"https://drive.google.com/drive/folders/{folder_id}",
    }


def _ids(files):
    return [f.source_url.id for f in files]


def _root(folder_id="root"):
    from url_processor.source_url import GoogleDriveFolderURL

    return GoogleDriveFolderURL(f"https://drive.google.com/drive/folders/{folder_id}")


@pytest.fixture
def tree():
    return {
        "root": {
            "name": "Root",
            "items": [
                _file("f1", "Intro.pdf"),
                _folder("sub1", "Sub One"),
                _folder("sub2", "Sub Two"),
            ],
        },
        "sub1": {
            "name": "Sub One",
            "items": [_file("f2", "Notes.pdf"), _folder("deep", "Deep")],
        },
        "sub2": {"name": "Sub Two", "items": [_file("f3", "Slides.pdf")]},
        "deep": {"name": "Deep", "items": [_file("f4", "Deep.pdf")]},
    }


def test_returns_flat_list_of_files_from_all_depths(walk, tree):
    result = walk(FakeDriveClient(tree), _root())

    assert isinstance(result, list)
    assert sorted(_ids(result)) == ["f1", "f2", "f3", "f4"]


def test_no_file_is_returned_twice(walk, tree):
    result = walk(FakeDriveClient(tree), _root())

    assert len(_ids(result)) == len(set(_ids(result)))


def test_folders_are_not_in_the_result(walk, tree):
    result = walk(FakeDriveClient(tree), _root())

    assert all(f.mime_type != FOLDER for f in result)


def test_each_folder_is_listed_once_by_its_own_id(walk, tree):
    client = FakeDriveClient(tree)

    walk(client, _root())

    assert sorted(client.listed) == ["deep", "root", "sub1", "sub2"]


def test_folder_with_only_files(walk):
    tree = {"root": {"name": "Root", "items": [_file("f1", "Intro.pdf")]}}

    assert _ids(walk(FakeDriveClient(tree), _root())) == ["f1"]


def test_folder_with_only_subfolders_returns_their_files(walk):
    tree = {
        "root": {"name": "Root", "items": [_folder("sub", "Sub")]},
        "sub": {"name": "Sub", "items": [_file("f1", "A.pdf")]},
    }

    assert _ids(walk(FakeDriveClient(tree), _root())) == ["f1"]


def test_empty_folder_returns_empty_list(walk):
    tree = {"root": {"name": "Root", "items": []}}

    assert walk(FakeDriveClient(tree), _root()) == []


def test_mp4_dominance_applies_in_subfolders(walk):
    tree = {
        "root": {"name": "Root", "items": [_folder("sub", "Sub")]},
        "sub": {
            "name": "Sub",
            "items": [
                _file("v", "Talk_video.mp4", "video/mp4"),
                _file("a", "Talk_audio.m4a", "audio/mp4"),
                _file("t", "Talk_transcript.vtt", "text/vtt"),
            ],
        },
    }

    assert _ids(walk(FakeDriveClient(tree), _root())) == ["v"]
