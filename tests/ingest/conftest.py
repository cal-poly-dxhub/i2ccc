"""Import path and env for the shared ingest helper tests.

The helpers are copied flat into each processor image, so tests import them as
top-level modules (``import ingest_helpers``) from src/ingest/shared_utils.
Env vars are set here because opensearch_utils reads them at import.
"""

import os
import sys
from pathlib import Path

sys.dont_write_bytecode = True  # stray __pycache__ would change image asset hashes
sys.path.insert(
    0, str(Path(__file__).resolve().parents[2] / "src" / "ingest" / "shared_utils")
)

# Isolate from the developer's AWS config/profile; moto needs only dummy credentials.
os.environ.pop("AWS_PROFILE", None)
os.environ["AWS_CONFIG_FILE"] = os.devnull
os.environ["AWS_SHARED_CREDENTIALS_FILE"] = os.devnull
os.environ["AWS_ACCESS_KEY_ID"] = "testing"
os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"
os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
os.environ["AWS_REGION"] = "us-east-1"
os.environ["OPENSEARCH_ENDPOINT"] = "example.invalid"
os.environ["INDEX_NAME"] = "test-index"
