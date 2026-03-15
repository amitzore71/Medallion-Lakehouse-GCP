{{ config(
    materialized='incremental',
    unique_key='return_id',
    incremental_strategy='merge',
    partition_by={"field": "return_date", "data_type": "date"},
    cluster_by=["reason_code", "region"]
) }}

WITH base AS (
    SELECT
        CONCAT(order_id, '-', CAST(event_ts AS STRING)) AS return_id,
        CAST(order_id AS STRING) AS order_id,
        DATE(event_ts) AS return_date,
        COALESCE(return_reason, 'unknown') AS reason_code,
        region,
        SAFE_CAST(order_total AS NUMERIC) AS return_amount_usd
    FROM {{ source('silver', 'orders_clean') }}
    WHERE COALESCE(is_return, FALSE) = TRUE
    {% if is_incremental() %}
      AND DATE(event_ts) >= DATE_SUB(
        (SELECT COALESCE(MAX(return_date), DATE('1970-01-01')) FROM {{ this }}),
        INTERVAL {{ var('lookback_days', 7) }} DAY
      )
    {% endif %}
)

SELECT * FROM base
