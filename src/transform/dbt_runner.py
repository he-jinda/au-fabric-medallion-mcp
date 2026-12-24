"""Runs the dbt project under `transform/` in a throwaway DuckDB file."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

DBT_PROJECT_DIR = Path(__file__).resolve().parents[2] / "transform"


def run_dbt(
    database: Path, dbt_vars: Mapping[str, Any], select: Sequence[str] = ()
) -> None:
    """Run `dbt build` in its own process; failed dbt tests raise RuntimeError."""
    command = [
        sys.executable,
        "-m",
        "dbt.cli.main",
        "build",
        f"--project-dir={DBT_PROJECT_DIR}",
        f"--profiles-dir={DBT_PROJECT_DIR}",
        f"--target-path={database.parent / 'target'}",
        f"--log-path={database.parent / 'logs'}",
        f"--vars={json.dumps(dbt_vars)}",
        "--no-use-colors",
        "--no-version-check",
    ]
    if select:
        command += ["--select", *select]
    env = os.environ | {"SILVER_DUCKDB_PATH": str(database), "PYTHONUTF8": "1"}
    result = subprocess.run(
        command,
        env=env,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"dbt build failed:\n{result.stdout}\n{result.stderr}")
