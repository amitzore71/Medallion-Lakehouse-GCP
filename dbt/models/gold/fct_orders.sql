{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='merge',
    partition_by={"field": "order_date", "data_type": "date"},
    cluster_by=["customer_id", "status"]
) }}

WITH base AS (
    SELECT
        CAST(order_id AS STRING) AS order_id,
        CAST(customer_id AS STRING) AS customer_id,
        DATE(event_ts) AS order_date,
        event_ts,
        status,
        SAFE_CAST(order_total AS NUMERIC) AS order_total,
        channel,
        region,
        _event_date,
        etl_processed_ts
    FROM {{ source('silver', 'orders_clean') }}
    WHERE DATE(event_ts) IS NOT NULL
    {% if is_incremental() %}
      AND DATE(event_ts) >= DATE_SUB(
        (SELECT COALESCE(MAX(order_date), DATE('1970-01-01')) FROM {{ this }}),
        INTERVAL {{ var('lookback_days', 7) }} DAY
      )
    {% endif %}
)

SELECT * FROM base
