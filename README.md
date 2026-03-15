# Medallion Lakehouse: Cost & SLA Controls

Infrastructure and pipelines for a cost-optimized Medallion Lakehouse on GCP. This repository implements automated data management across Bronze, Silver, and Gold layers with integrated SLA controls and telemetry-driven cost monitoring.

## Key Features

- **Workflow Orchestration**: End-to-end management from raw ingestion to serving layers using Airflow.
- **Compute Optimization**: Spark jobs for bulk processing in Bronze/Silver; dbt for modular modeling in the Gold layer.
- **Cost Management**: BigQuery telemetry tracking and automated cost monitoring scripts.
- **Data Integrity**: Integrated guardrails to prevent unpartitioned scans and runaway backfills.

## The Tech Stack

- **Cloud**: Google Cloud Platform.
- **Storage**: Apache Iceberg on GCS for all layers.
- **Serving**: BigQuery handles the final Gold tables.
- **Tools**: Airflow 2.x, Dataproc Serverless (Spark), and dbt.

## Project Structure

```text
.
├── airflow/           # DAGs, pools, and custom operators
├── spark/             # Bronze and Silver transformation jobs
├── dbt/               # Gold layer modeling and tests
├── telemetry/         # SQL for cost and runtime monitoring
├── infra/             # Infrastructure definitions
├── docs/              # Detailed guides and narratives
└── tests/             # Quality and contract checks
```

## Get It Running

1. **Setup variables**:
   ```bash
   cp .env.example .env
   ```
2. **Start the containers**:
   ```bash
   docker compose up airflow-init && docker compose up -d
   ```
3. **Access the UI**:
   Open `http://localhost:8080`. Log in with the credentials in `docker-compose.yml`.
4. **Verify**:
   ```bash
   make lint test
   ```

## Implementation Details

- **SLA Tiers**: Priority-based scheduling mapped to Airflow pools (Tier 1-3).
- **Watermarking**: Incremental loading tracked via high-watermark sensors for late data handling.
- **Incremental Processing**: Gold layer models utilize incremental strategies to minimize compute overhead.
- **Concurrency Control**: Dedicated backfill controller with concurrency limits to prevent production schedule impact.
- **Scan Guard**: Pre-execution checks on query volume to block unbounded scan costs.

## Documentation

Refer to the `docs/` directory for technical specifications:

- [Architecture](docs/architecture.md): Data flow and medallion layer design.
- [Backfill Guide](docs/backfill_examples.md): Procedures for historical data loads.
