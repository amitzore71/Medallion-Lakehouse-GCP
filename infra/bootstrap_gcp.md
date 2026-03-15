# GCP Infrastructure Setup

## 1) Create core resources
```bash
gcloud projects create <PROJECT_ID>
gcloud config set project <PROJECT_ID>
gcloud services enable bigquery.googleapis.com storage.googleapis.com dataproc.googleapis.com composer.googleapis.com billingbudgets.googleapis.com
gsutil mb -l us-central1 gs://<LAKEHOUSE_BUCKET>
```

## 2) BigQuery datasets
```bash
bq --location=US mk -d <PROJECT_ID>:lakehouse_raw
bq --location=US mk -d <PROJECT_ID>:lakehouse_silver
bq --location=US mk -d <PROJECT_ID>:lakehouse_gold
bq --location=US mk -d <PROJECT_ID>:lakehouse_telemetry
```

## 3) Billing export
1. Enable BigQuery billing export in Cloud Billing.
2. Point export to `<PROJECT_ID>.lakehouse_telemetry.gcp_billing_export_v1`.
3. Retain billing data for internal cost monitoring.

## 4) Dataproc Serverless baseline
```bash
gcloud dataproc batches submit pyspark gs://<CODE_BUCKET>/spark/jobs/silver/normalize_orders.py \
  --region=us-central1 \
  --version=2.2 \
  --subnet=default \
  -- --project-id=<PROJECT_ID> --lakehouse-bucket=gs://<LAKEHOUSE_BUCKET> --dataset=orders_clean --processing-date=2025-01-01
```

## 5) Airflow pools
Create pools to enforce SLA and backfill isolation:
- `tier1_pool`
- `tier2_pool`
- `tier3_pool`
- `backfill_pool`

Example:
```bash
airflow pools set tier1_pool 8 "Critical SLA tier"
airflow pools set tier2_pool 6 "Business tier"
airflow pools set tier3_pool 4 "Batch tier"
airflow pools set backfill_pool 2 "Backfill guardrail"
```
