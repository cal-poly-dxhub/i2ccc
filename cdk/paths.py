"""Filesystem anchors for CDK assets.

Asset paths must not depend on the process working directory: the CDK runs in a
Node subprocess (jsii) that keeps the cwd it started with, so relative paths
break when `cdk synth` or the tests run from anywhere but the repo root.
"""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
