SELECT
    r.payment_method,
    r.year,
    r.month,
    r.total_trips,
    r.total_revenue_usd,
    t.total_tips_usd,
    ROUND((100 * t.total_tips_usd / NULLIF(r.total_revenue_usd, 0))::numeric, 2) AS tips_pct_of_revenue
FROM {{ ref('stg_gold_revenue_by_payment') }} AS r
JOIN {{ ref('stg_gold_tip_analysis') }} AS t
    ON r.payment_method = t.payment_method
    AND r.year = t.year
    AND r.month = t.month
