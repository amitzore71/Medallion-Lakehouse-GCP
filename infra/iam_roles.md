# IAM Roles Template

Use dedicated service accounts per execution layer.

## Service accounts
- `airflow-orchestrator@<PROJECT_ID>.iam.gserviceaccount.com`
- `spark-transform@<PROJECT_ID>.iam.gserviceaccount.com`
- `dbt-runner@<PROJECT_ID>.iam.gserviceaccount.com`

## Minimum suggested roles

### Airflow orchestrator
- `roles/storage.objectViewer`
- `roles/bigquery.jobUser`
- `roles/bigquery.dataEditor` (telemetry and control tables)
- `roles/dataproc.editor` (or narrower batch submission role)

### Spark transform
- `roles/storage.objectAdmin` (scoped to lakehouse bucket path if possible)
- `roles/bigquery.dataEditor` (if writing serving or telemetry)
- `roles/logging.logWriter`

### dbt runner
- `roles/bigquery.jobUser`
- `roles/bigquery.dataEditor`
- `roles/bigquery.dataViewer` (silver source datasets)

## Hardening notes
- Restrict service account key usage; prefer Workload Identity.
- Split prod/non-prod buckets and datasets.
- Add row/column level controls if domain data becomes sensitive.
