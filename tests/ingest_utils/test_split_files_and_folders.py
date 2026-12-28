"""Unit tests for google_drive_processor.split_files_and_folders."""

import ast
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
COLLECTOR_SRC = REPO / "ingest_utils" / "confluence_processor"

import pytest


FOLDER = "application/vnd.google-apps.folder"


@pytest.fixture(scope="module")
def split_files_and_folders():
    # google_drive_processor calls main() at import time, so importing it would
    # start a real Drive sync. Compile just this pure function from the source.
    source = (COLLECTOR_SRC / "google_drive_processor.py").read_text()
    node = next(
        n
        for n in ast.parse(source).body
        if isinstance(n, ast.FunctionDef) and n.name == "split_files_and_folders"
    )
    namespace = {}
    exec(compile(ast.Module([node], type_ignores=[]), "google_drive_processor.py", "exec"), namespace)
    return namespace["split_files_and_folders"]


def _item(item_id, mime):
    return {"id": item_id, "name": f"name-{item_id}", "mimeType": mime}


def test_empty_input(split_files_and_folders):
    assert split_files_and_folders([]) == ([], [])


def test_only_folders(split_files_and_folders):
    items = [_item("d1", FOLDER), _item("d2", FOLDER)]
    files, folders = split_files_and_folders(items)
    assert files == []
    assert folders == items


def test_only_files(split_files_and_folders):
    items = [_item("f1", "application/pdf"), _item("f2", "video/mp4")]
    files, folders = split_files_and_folders(items)
    assert files == items
    assert folders == []


def test_mixed_items_are_split_and_keep_order(split_files_and_folders):
    f1 = _item("f1", "application/pdf")
    d1 = _item("d1", FOLDER)
    f2 = _item("f2", "application/vnd.google-apps.document")
    d2 = _item("d2", FOLDER)

    files, folders = split_files_and_folders([f1, d1, f2, d2])

    assert files == [f1, f2]
    assert folders == [d1, d2]


def test_google_native_types_other_than_folder_are_files(split_files_and_folders):
    doc = _item("g1", "application/vnd.google-apps.document")
    shortcut = _item("g2", "application/vnd.google-apps.shortcut")

    files, folders = split_files_and_folders([doc, shortcut])

    assert files == [doc, shortcut]
    assert folders == []
