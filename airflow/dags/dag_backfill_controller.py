from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule

from common import generate_date_chunks, get_sla_config, parse_iso_date


TIER_2 = get_sla_config("tier_2")


def _should_run_stage(stage_param_name: str):
    def _inner(**context: Any) -> bool:
        conf = context.get("dag_run").conf if context.get("dag_run") else {}
        raw = conf.get(stage_param_name, context["params"][stage_param_name])
        if isinstance(raw, bool):
            return raw
        return str(raw).lower() in {"true", "1", "yes"}

    return _inner


with DAG(
    dag_id="dag_backfill_controller",
    description="Shared historical backfill DAG with concurrency and stage controls.",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": TIER_2.retries,
        "retry_delay": timedelta(minutes=TIER_2.retry_delay_minutes),
    },
    params={
        "dataset": Param("orders_clean", type="string"),
        "start_date": Param("2025-01-01", type="string"),
        "end_date": Param("2025-01-03", type="string"),
        "chunk_days": Param(1, type="integer", minimum=1, maximum=7),
        "max_parallel_partitions": Param(3, type="integer", minimum=1, maximum=30),
        "include_bronze": Param(True, type="boolean"),
        "include_silver": Param(True, type="boolean"),
        "include_gold": Param(True, type="boolean"),
    },
    tags=["medallion", "backfill", "operations"],
) as dag:
    start = EmptyOperator(task_id="start")

    @task(task_id="validate_backfill_request", pool=TIER_2.pool, priority_weight=TIER_2.priority_weight)
    def validate_backfill_request(
        dataset: str,
        start_date: str,
        end_date: str,
        chunk_days: int,
        max_parallel_partitions: int,
    ) -> dict[str, Any]:
        chunk_days = int(chunk_days)
        max_parallel_partitions = int(max_parallel_partitions)
        allowed_datasets = {"orders_clean", "fct_orders", "fct_revenue_daily", "fct_returns", "dim_customer"}
        if dataset not in allowed_datasets:
            raise ValueError(f"Unknown dataset={dataset}. Allowed: {sorted(allowed_datasets)}")

        start_d = parse_iso_date(start_date)
        end_d = parse_iso_date(end_date)
        if start_d > end_d:
            raise ValueError("start_date must be <= end_date")

        total_days = (end_d - start_d).days + 1
        if total_days > 120:
            raise ValueError("Backfill range too large (>120 days). Split into smaller windows.")

        if max_parallel_partitions < 1:
            raise ValueError("max_parallel_partitions must be >= 1")

        return {
            "dataset": dataset,
            "start_date": start_date,
            "end_date": end_date,
            "chunk_days": chunk_days,
            "max_parallel_partitions": max_parallel_partitions,
            "total_days": total_days,
        }

    @task(task_id="build_chunk_plan")
    def build_chunk_plan(request: dict[str, Any]) -> dict[str, Any]:
        chunks = generate_date_chunks(
            start_date=request["start_date"],
            end_date=request["end_date"],
            chunk_days=request["chunk_days"],
        )
        if len(chunks) > (request["max_parallel_partitions"] * 40):
            raise ValueError("Chunk plan is too large for a single backfill run. Reduce date range.")
        request["chunks"] = chunks
        request["chunk_count"] = len(chunks)
        return request

    @task(task_id="build_stage_payloads")
    def build_stage_payloads(plan: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
        bronze_payloads: list[dict[str, Any]] = []
        silver_payloads: list[dict[str, Any]] = []
        gold_payloads: list[dict[str, Any]] = []

        for chunk in plan["chunks"]:
            for partition_date in chunk:
                bronze_payloads.append(
                    {
                        "source_name": "all",
                        "ingestion_date": partition_date,
                        "schema_version": "",
                    }
                )
                silver_payloads.append({"processing_date": partition_date})
                gold_payloads.append(
                    {
                        "as_of_date": partition_date,
                        "lookback_days": 7,
                        "full_refresh": False,
                        "allow_full_refresh": False,
                    }
                )

        return {
            "bronze": bronze_payloads,
            "silver": silver_payloads,
            "gold": gold_payloads,
        }

    run_bronze = ShortCircuitOperator(
        task_id="run_bronze_stage",
        python_callable=_should_run_stage("include_bronze"),
    )
    run_silver = ShortCircuitOperator(
        task_id="run_silver_stage",
        python_callable=_should_run_stage("include_silver"),
    )
    run_gold = ShortCircuitOperator(
        task_id="run_gold_stage",
        python_callable=_should_run_stage("include_gold"),
    )

    @task(task_id="bronze_payloads")
    def bronze_payloads(payload_map: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
        return payload_map["bronze"]

    @task(task_id="silver_payloads")
    def silver_payloads(payload_map: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
        return payload_map["silver"]

    @task(task_id="gold_payloads")
    def gold_payloads(payload_map: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
        return payload_map["gold"]

    request = validate_backfill_request(
        dataset="{{ dag_run.conf.get('dataset', params.dataset) if dag_run else params.dataset }}",
        start_date="{{ dag_run.conf.get('start_date', params.start_date) if dag_run else params.start_date }}",
        end_date="{{ dag_run.conf.get('end_date', params.end_date) if dag_run else params.end_date }}",
        chunk_days="{{ dag_run.conf.get('chunk_days', params.chunk_days) if dag_run else params.chunk_days }}",
        max_parallel_partitions="{{ dag_run.conf.get('max_parallel_partitions', params.max_parallel_partitions) if dag_run else params.max_parallel_partitions }}",
    )
    plan = build_chunk_plan(request)
    payload_map = build_stage_payloads(plan)
    bronze_conf = bronze_payloads(payload_map)
    silver_conf = silver_payloads(payload_map)
    gold_conf = gold_payloads(payload_map)

    trigger_bronze = TriggerDagRunOperator.partial(
        task_id="trigger_bronze_ingest",
        trigger_dag_id="dag_bronze_ingest",
        wait_for_completion=False,
        reset_dag_run=False,
        pool="backfill_pool",
    ).expand(conf=bronze_conf)

    trigger_silver = TriggerDagRunOperator.partial(
        task_id="trigger_silver_clean",
        trigger_dag_id="dag_silver_clean",
        wait_for_completion=False,
        reset_dag_run=False,
        pool="backfill_pool",
    ).expand(conf=silver_conf)

    trigger_gold = TriggerDagRunOperator.partial(
        task_id="trigger_gold_marts",
        trigger_dag_id="dag_gold_marts",
        wait_for_completion=False,
        reset_dag_run=False,
        pool="backfill_pool",
    ).expand(conf=gold_conf)

    done = EmptyOperator(
        task_id="done",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    start >> request >> plan >> payload_map
    payload_map >> run_bronze >> trigger_bronze
    payload_map >> run_silver >> trigger_silver
    payload_map >> run_gold >> trigger_gold
    [trigger_bronze, trigger_silver, trigger_gold] >> done
