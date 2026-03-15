from __future__ import annotations

from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[2]
DATASETS_CONFIG = ROOT / "airflow" / "include" / "config" / "datasets.yaml"


def test_source_contract_columns_defined() -> None:
    with DATASETS_CONFIG.open("r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    required_source_keys = {"sla_tier", "bronze_path", "schema_version", "primary_date_column"}
    for source_name, source_cfg in cfg["sources"].items():
        missing = required_source_keys.difference(source_cfg.keys())
        assert not missing, f"source={source_name} missing keys={sorted(missing)}"


def test_gold_serving_tables_defined() -> None:
    with DATASETS_CONFIG.open("r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    for model_name, model_cfg in cfg["gold"].items():
        assert "serving_table" in model_cfg, f"gold model={model_name} missing serving_table"
