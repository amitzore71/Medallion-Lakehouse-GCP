# Architecture Overview

## Medallion Layers
- Bronze: immutable ingestion partitions with source metadata.
- Silver: standardized and deduplicated conformed records.
- Gold: business marts for BI and analytics.

## Orchestration Boundaries
- `dag_bronze_ingest`: source pulls and metadata tagging.
- `dag_silver_clean`: standardization, dedupe, conformance, watermark updates.
- `dag_gold_marts`: incremental marts and dual publish (Iceberg + BigQuery).
- `dag_backfill_controller`: date-range backfills with stage toggles and concurrency limits.

## Data Flow Diagram
```mermaid
flowchart LR
    A[APIs / App Events / ERP Exports] --> B[Bronze Iceberg on GCS]
    B --> C[Silver Iceberg on GCS]
    C --> D[Gold Iceberg Canonical]
    D --> E[BigQuery Gold Serving Tables]
    F[Airflow DAGs] --> B
    F --> C
    F --> D
    F --> E
    G[Billing Export + BQ JOBS Metadata] --> H[Telemetry Marts]
    F --> H
    H --> I[Looker Studio KPI Dashboard]
```

## Cost and SLA Controls
- SLA tiers map to pools and priority weights.
- Sensors gate downstream layers until upstream assets are available.
- Incremental models and partition pruning reduce scanned bytes.
- Guardrails block unbounded scans and unauthorized full refreshes.
