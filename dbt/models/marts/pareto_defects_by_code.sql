-- ============================================================
-- pareto_defects_by_code : Pareto des rebuts par code défaut
-- ============================================================
{{ config(materialized='table') }}

WITH defect_counts AS (
    SELECT
        defect_code,
        defect_description,
        line_id,
        COUNT(*) AS scrap_count
    FROM {{ ref('fct_production') }}
    WHERE NOT is_good AND defect_code IS NOT NULL
    GROUP BY defect_code, defect_description, line_id
),
with_cum AS (
    SELECT
        *,
        SUM(scrap_count) OVER (ORDER BY scrap_count DESC) AS cum_count,
        SUM(scrap_count) OVER () AS grand_total
    FROM defect_counts
)
SELECT
    defect_code,
    defect_description,
    line_id,
    scrap_count,
    ROUND(100.0 * scrap_count / NULLIF(grand_total, 0), 1) AS pct_count,
    ROUND(100.0 * cum_count / NULLIF(grand_total, 0), 1) AS cum_pct,
    NOW() AT TIME ZONE 'UTC' AS computed_at
FROM with_cum
ORDER BY scrap_count DESC
