{{ config(
    materialized='incremental',
    unique_key='customer_id',
    incremental_strategy='merge',
    partition_by={"field": "snapshot_date", "data_type": "date"},
    cluster_by=["customer_tier", "country"]
) }}

WITH staged AS (
    SELECT
        CAST(customer_id AS STRING) AS customer_id,
        ANY_VALUE(customer_email) AS customer_email,
        ANY_VALUE(country) AS country,
        ANY_VALUE(customer_tier) AS customer_tier,
        DATE(MAX(event_ts)) AS last_order_date,
        CURRENT_DATE() AS snapshot_date
    FROM {{ source('silver', 'orders_clean') }}
    GROUP BY customer_id
),
final AS (
    SELECT
        customer_id,
        customer_email,
        country,
        customer_tier,
        last_order_date,
        snapshot_date
    FROM staged
    {% if is_incremental() %}
      WHERE snapshot_date >= DATE_SUB(CURRENT_DATE(), INTERVAL {{ var('lookback_days', 7) }} DAY)
    {% endif %}
)

SELECT * FROM final
