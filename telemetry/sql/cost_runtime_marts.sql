-- Build telemetry marts for cost and runtime analysis.
-- Assumes:
-- 1) Airflow task run events are exported to lakehouse_telemetry.airflow_task_runs
-- 2) BigQuery job metadata is available from INFORMATION_SCHEMA.JOBS_BY_PROJECT

CREATE OR REPLACE TABLE `{{project_id}}.lakehouse_telemetry.mart_pipeline_runtime_daily` AS
SELECT
  DATE(start_time) AS run_date,
  dag_id,
  COUNTIF(state = 'success') AS successful_tasks,
  COUNT(*) AS total_tasks,
  ROUND(AVG(TIMESTAMP_DIFF(end_time, start_time, SECOND)) / 60.0, 2) AS avg_task_runtime_minutes,
  ROUND(MAX(TIMESTAMP_DIFF(end_time, start_time, SECOND)) / 60.0, 2) AS max_task_runtime_minutes
FROM `{{project_id}}.lakehouse_telemetry.airflow_task_runs`
WHERE DATE(start_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 60 DAY)
GROUP BY 1, 2;

CREATE OR REPLACE TABLE `{{project_id}}.lakehouse_telemetry.mart_pipeline_cost_daily` AS
SELECT
  DATE(creation_time) AS run_date,
  REGEXP_EXTRACT(query, r'dag_id=([a-zA-Z0-9_\\-]+)') AS dag_id,
  SUM(total_bytes_billed) / POW(1024, 4) AS tb_billed,
  SUM(total_slot_ms) / 1000.0 AS slot_seconds,
  SUM((total_bytes_billed / POW(1024, 4)) * 5.0) AS estimated_cost_usd
FROM `{{project_id}}.region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE DATE(creation_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 60 DAY)
GROUP BY 1, 2;

CREATE OR REPLACE VIEW `{{project_id}}.lakehouse_telemetry.vw_pipeline_cost_per_success` AS
SELECT
  c.run_date,
  c.dag_id,
  c.estimated_cost_usd,
  r.successful_tasks,
  SAFE_DIVIDE(c.estimated_cost_usd, NULLIF(r.successful_tasks, 0)) AS cost_per_successful_task_usd
FROM `{{project_id}}.lakehouse_telemetry.mart_pipeline_cost_daily` c
LEFT JOIN `{{project_id}}.lakehouse_telemetry.mart_pipeline_runtime_daily` r
  ON c.run_date = r.run_date
 AND c.dag_id = r.dag_id;
