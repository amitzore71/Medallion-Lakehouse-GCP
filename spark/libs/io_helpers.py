from __future__ import annotations

import argparse
from datetime import datetime
from typing import Any


def parse_job_args(required: list[str]) -> dict[str, Any]:
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-id", required=True)
    parser.add_argument("--lakehouse-bucket", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--processing-date", required=True)
    parser.add_argument("--schema-version", default="v1")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--lookback-days", type=int, default=7)
    args = parser.parse_args()
    parsed = vars(args)
    missing = [key for key in required if key not in parsed or parsed[key] is None]
    if missing:
        raise ValueError(f"Missing required args: {missing}")
    return parsed


def build_partition_path(base_path: str, processing_date: str) -> str:
    _ = datetime.strptime(processing_date, "%Y-%m-%d")
    return f"{base_path}/event_date={processing_date}"
