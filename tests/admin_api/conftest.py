"""Import the admin handler with test settings, isolated from the other suites."""

import importlib.util
import os
import sys
from pathlib import Path
from unittest.mock import patch

import boto3


path = Path(__file__).resolve().parents[2] / "src" / "admin_api" / "handler.py"
spec = importlib.util.spec_from_file_location("handler", path)
handler = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = handler
with patch.object(boto3, 'DEFAULT_SESSION', None), patch.dict(os.environ, {
    "STATE_MACHINE_ARN": "arn:aws:states:us-east-1:123456789012:stateMachine:test",
    "SCRAPER_MACHINE_ARN": "arn:aws:states:us-east-1:123456789012:stateMachine:scraper",
    "DOCUMENTS_TABLE": "test-documents",
    "LOCK_TABLE": "test-lock",
    "RUN_TABLE": "test-runs",
    "ROOT_QUERY_GSI_NAME": "test-root-query",
    "AWS_ACCESS_KEY_ID": "testing",
    "AWS_SECRET_ACCESS_KEY": "testing",
    "AWS_DEFAULT_REGION": "us-east-1",
}):
    os.environ.pop("DELETIONS_TABLE", None)
    spec.loader.exec_module(handler)
