CREATE OR REPLACE TABLE `{{project_id}}.lakehouse_telemetry.mart_sla_delivery_daily` AS
SELECT
  DATE(execution_date) AS run_date,
  dag_id,
  COUNT(*) AS total_runs,
  COUNTIF(sla_missed = FALSE) AS on_time_runs,
  ROUND(100 * SAFE_DIVIDE(COUNTIF(sla_missed = FALSE), COUNT(*)), 2) AS on_time_pct
FROM `{{project_id}}.lakehouse_telemetry.airflow_dag_runs`
WHERE DATE(execution_date) >= DATE_SUB(CURRENT_DATE(), INTERVAL 60 DAY)
GROUP BY 1, 2;
