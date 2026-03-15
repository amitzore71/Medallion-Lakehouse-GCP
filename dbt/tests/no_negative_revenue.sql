SELECT *
FROM {{ ref('fct_revenue_daily') }}
WHERE revenue_usd < 0
