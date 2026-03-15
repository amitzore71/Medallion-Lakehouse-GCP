-- Placeholder query for DAG-level cost telemetry in BigQuery.
-- Replace table names with your billing export and metadata datasets.
SELECT
  DATE(creation_time) AS run_date,
  job_id,
  user_email,
  total_bytes_billed,
  total_slot_ms,
  (total_bytes_billed / POW(1024, 4)) * 5.0 AS estimated_cost_usd
FROM `your_project.your_region.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
WHERE
  DATE(creation_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
  AND statement_type IN ("SELECT", "MERGE", "CREATE_TABLE_AS_SELECT");
