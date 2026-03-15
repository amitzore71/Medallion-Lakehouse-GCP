from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml


AIRFLOW_DIR = Path(__file__).resolve().parents[1]
CONFIG_DIR = AIRFLOW_DIR / "include" / "config"


BRONZE_DATASET_URIS = {
    "api_orders": "lakehouse://bronze/api_orders",
    "app_events": "lakehouse://bronze/app_events",
    "erp_exports": "lakehouse://bronze/erp_exports",
}

SILVER_DATASET_URIS = {
    "orders_clean": "lakehouse://silver/orders_clean",
}

GOLD_DATASET_URIS = {
    "fct_orders": "lakehouse://gold/fct_orders",
    "fct_revenue_daily": "lakehouse://gold/fct_revenue_daily",
    "fct_returns": "lakehouse://gold/fct_returns",
    "dim_customer": "lakehouse://gold/dim_customer",
}


@dataclass(frozen=True)
class SLAConfig:
    pool: str
    priority_weight: int
    retries: int
    retry_delay_minutes: int
    execution_timeout_minutes: int
    max_scan_days: int


def _load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        loaded = yaml.safe_load(f) or {}
    if not isinstance(loaded, dict):
        raise ValueError(f"YAML file must contain a mapping: {path}")
    return loaded


def load_config(name: str) -> dict[str, Any]:
    path = CONFIG_DIR / name
    if not path.exists():
        raise FileNotFoundError(f"Missing config file: {path}")
    return _load_yaml(path)


def get_sla_config(tier: str) -> SLAConfig:
    slas = load_config("slas.yaml")
    if tier not in slas:
        raise KeyError(f"Unknown SLA tier: {tier}")
    cfg = slas[tier]
    return SLAConfig(
        pool=cfg["pool"],
        priority_weight=int(cfg["priority_weight"]),
        retries=int(cfg["retries"]),
        retry_delay_minutes=int(cfg["retry_delay_minutes"]),
        execution_timeout_minutes=int(cfg["execution_timeout_minutes"]),
        max_scan_days=int(cfg["max_scan_days"]),
    )


def parse_iso_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise ValueError(f"Invalid date: {value}. Expected YYYY-MM-DD.") from exc


def generate_date_chunks(start_date: str, end_date: str, chunk_days: int = 1) -> list[list[str]]:
    start = parse_iso_date(start_date)
    end = parse_iso_date(end_date)
    if start > end:
        raise ValueError("start_date must be less than or equal to end_date")
    if chunk_days < 1:
        raise ValueError("chunk_days must be >= 1")

    chunks: list[list[str]] = []
    cursor = start
    while cursor <= end:
        upper = min(cursor + timedelta(days=chunk_days - 1), end)
        chunk = []
        date_cursor = cursor
        while date_cursor <= upper:
            chunk.append(date_cursor.isoformat())
            date_cursor += timedelta(days=1)
        chunks.append(chunk)
        cursor = upper + timedelta(days=1)
    return chunks


def enforce_scan_guard(requested_days: int, max_scan_days: int, job_name: str) -> None:
    if requested_days > max_scan_days:
        raise ValueError(
            f"{job_name} requested {requested_days} days, exceeds max_scan_days={max_scan_days}. "
            "Use backfill workflow or override with explicit approval."
        )


def classify_failure(message: str) -> str:
    lowered = message.lower()
    transient_markers = ["timeout", "temporary", "rate limit", "quota exceeded", "connection reset"]
    if any(marker in lowered for marker in transient_markers):
        return "transient"
    return "deterministic"
