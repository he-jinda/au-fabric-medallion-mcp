"""Manifest-driven capture cadence gate for scheduled Bronze ingestion.

Decides whether a source is *due* for capture by inspecting the run manifests
already committed to the snapshot store, instead of relying on which cron
expression fired. This makes lower-frequency sources (e.g., hourly Live
Traffic Hazards inside a 30-minute Trains cadence) self-healing: if a
scheduled slot is delayed or dropped by the scheduler, the next run sees that
the last completed capture is too old and captures again.

Design rules:
- Fail-open: any missing directory, unreadable manifest, or unexpected error
  results in "due" so data capture is never silently skipped.
- Only ``SUCCESS`` and ``EMPTY`` manifests count as a completed capture;
  ``FAILED`` runs never postpone the next attempt.
- Standard library only, so it can run before heavier dependencies load.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

COMPLETED_STATUSES = frozenset({"SUCCESS", "EMPTY"})
MANIFESTS_DIRNAME = "_manifests"
PARTITION_PREFIX = "ingestion_date="


def latest_completed_capture_ts(
    bronze_root: Path,
    table_name: str,
    lookback_partitions: int = 3,
) -> datetime | None:
    """Return the newest completed (SUCCESS/EMPTY) capture timestamp for a table.

    Scans only the most recent ``lookback_partitions`` ``ingestion_date=``
    manifest partitions to stay fast as the snapshot store grows.
    """
    manifests_root = bronze_root / MANIFESTS_DIRNAME
    if not manifests_root.is_dir():
        return None

    partitions = sorted(
        (
            p
            for p in manifests_root.iterdir()
            if p.is_dir() and p.name.startswith(PARTITION_PREFIX)
        ),
        key=lambda p: p.name,
        reverse=True,
    )[: max(lookback_partitions, 1)]

    latest: datetime | None = None
    for partition in partitions:
        for manifest_file in partition.glob(f"{table_name}_*.json"):
            try:
                data = json.loads(manifest_file.read_text(encoding="utf-8"))
                if data.get("table_name") != table_name:
                    continue
                if data.get("status") not in COMPLETED_STATUSES:
                    continue
                ts = datetime.fromisoformat(data["ingestion_ts_utc"])
            except (OSError, ValueError, KeyError, TypeError):
                continue
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            if latest is None or ts > latest:
                latest = ts
    return latest


def is_capture_due(
    bronze_root: Path,
    table_name: str,
    min_interval_minutes: float,
    now_utc: datetime | None = None,
) -> tuple[bool, str]:
    """Return ``(due, reason)`` for whether ``table_name`` should be captured now."""
    now = now_utc or datetime.now(timezone.utc)
    try:
        latest = latest_completed_capture_ts(bronze_root, table_name)
    except Exception as exc:  # noqa: BLE001 - fail-open by design
        return True, f"fail-open: could not inspect manifests ({exc.__class__.__name__})"

    if latest is None:
        return True, "no completed capture found in recent manifests"

    age_minutes = (now - latest).total_seconds() / 60.0
    if age_minutes >= min_interval_minutes:
        return True, (
            f"last completed capture {age_minutes:.1f} min ago "
            f">= {min_interval_minutes:.0f} min interval"
        )
    return False, (
        f"last completed capture {age_minutes:.1f} min ago "
        f"< {min_interval_minutes:.0f} min interval"
    )


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Print 'true' if a Bronze table is due for capture, else 'false'."
    )
    parser.add_argument("--bronze-root", type=Path, required=True)
    parser.add_argument("--table-name", type=str, required=True)
    parser.add_argument("--min-interval-minutes", type=float, required=True)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint: stdout is exactly 'true' or 'false'; the reason goes to stderr."""
    args = _parse_args(argv)
    due, reason = is_capture_due(
        bronze_root=args.bronze_root,
        table_name=args.table_name,
        min_interval_minutes=args.min_interval_minutes,
    )
    print(f"[cadence] table={args.table_name} due={due} ({reason})", file=sys.stderr)
    print("true" if due else "false")
    return 0


if __name__ == "__main__":
    sys.exit(main())
