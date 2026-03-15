from __future__ import annotations

import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[2]
sys.path.append(str(ROOT / "airflow" / "dags"))

from common import enforce_scan_guard, generate_date_chunks, parse_iso_date  # noqa: E402


def test_parse_iso_date_valid() -> None:
    parsed = parse_iso_date("2025-01-31")
    assert parsed.isoformat() == "2025-01-31"


def test_parse_iso_date_invalid() -> None:
    with pytest.raises(ValueError):
        parse_iso_date("2025/01/31")


def test_generate_date_chunks_daily() -> None:
    chunks = generate_date_chunks("2025-01-01", "2025-01-03", chunk_days=1)
    assert chunks == [["2025-01-01"], ["2025-01-02"], ["2025-01-03"]]


def test_generate_date_chunks_grouped() -> None:
    chunks = generate_date_chunks("2025-01-01", "2025-01-05", chunk_days=2)
    assert chunks == [["2025-01-01", "2025-01-02"], ["2025-01-03", "2025-01-04"], ["2025-01-05"]]


def test_scan_guard_raises() -> None:
    with pytest.raises(ValueError):
        enforce_scan_guard(requested_days=8, max_scan_days=7, job_name="gold_marts")


def test_scan_guard_passes() -> None:
    enforce_scan_guard(requested_days=7, max_scan_days=7, job_name="gold_marts")
