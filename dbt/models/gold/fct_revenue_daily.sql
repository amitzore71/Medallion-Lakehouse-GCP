{{ config(
    materialized='incremental',
    unique_key='revenue_grain_key',
    incremental_strategy='merge',
    partition_by={"field": "order_date", "data_type": "date"},
    cluster_by=["channel", "region"]
) }}

WITH orders AS (
    SELECT
        order_date,
        channel,
        region,
        order_total
    FROM {{ ref('fct_orders') }}
    {% if is_incremental() %}
      WHERE order_date >= DATE_SUB(
        (SELECT COALESCE(MAX(order_date), DATE('1970-01-01')) FROM {{ this }}),
        INTERVAL {{ var('lookback_days', 7) }} DAY
      )
    {% endif %}
),
agg AS (
    SELECT
        order_date,
        channel,
        region,
        COUNT(*) AS order_count,
        SUM(order_total) AS revenue_usd
    FROM orders
    GROUP BY 1, 2, 3
)

SELECT
    TO_HEX(MD5(CONCAT(CAST(order_date AS STRING), '|', channel, '|', region))) AS revenue_grain_key,
    order_date,
    channel,
    region,
    order_count,
    revenue_usd
FROM agg
