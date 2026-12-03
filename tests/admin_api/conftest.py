"""Env vars and import path for admin_api tests.

pytest imports conftest.py before collecting test modules, so these are set
before `import handler` reads os.environ at module load.
"""

import os
import sys
from pathlib import Path

os.environ.setdefault("STATE_MACHINE_ARN", "arn:aws:states:us-east-1:123456789012:stateMachine:test")
os.environ.setdefault("SCRAPER_MACHINE_ARN", "arn:aws:states:us-east-1:123456789012:stateMachine:scraper")
os.environ.setdefault("DOCUMENTS_TABLE", "test-documents")
os.environ.setdefault("LOCK_TABLE", "test-lock")
os.environ.setdefault("RUN_TABLE", "test-runs")
os.environ.setdefault("ROOT_QUERY_GSI_NAME", "test-root-query")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

# Make src/admin_api importable so `import handler` works
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src" / "admin_api"))
