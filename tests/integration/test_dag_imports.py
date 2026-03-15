from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = ROOT / "airflow" / "dags"


@pytest.mark.parametrize(
    "dag_file",
    sorted(p for p in DAGS_DIR.glob("*.py") if p.name.startswith("dag_")),
)
def test_dag_module_import(dag_file: Path) -> None:
    airflow_available = importlib.util.find_spec("airflow") is not None
    if not airflow_available:
        pytest.skip("airflow is not installed in this environment")

    sys.path.insert(0, str(DAGS_DIR))
    module_name = dag_file.stem
    spec = importlib.util.spec_from_file_location(module_name, dag_file)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert hasattr(module, "dag")
