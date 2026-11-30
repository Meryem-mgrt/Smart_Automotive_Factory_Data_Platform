-- ============================================================
-- pareto_stops_by_code : Pareto des arrêts par code (toutes machines)
-- ============================================================
{{ config(materialized='table') }}

WITH stop_counts AS (
    SELECT
        s.stop_code,
        r.stop_description,
        r.is_planned,
        COUNT(*)        AS stop_count,
        SUM(s.duration_s) AS total_stop_s
    FROM {{ ref('fct_stops') }} s
    LEFT JOIN {{ ref('dim_stop_reasons') }} r USING (stop_code)
    WHERE s.stop_code IS NOT NULL
    GROUP BY s.stop_code, r.stop_description, r.is_planned
),
with_cum AS (
    SELECT
        *,
        SUM(stop_count) OVER (ORDER BY stop_count DESC) AS cum_count,
        SUM(stop_count) OVER () AS grand_total
    FROM stop_counts
)
SELECT
    stop_code,
    stop_description,
    is_planned,
    stop_count,
    ROUND(total_stop_s / 60.0, 1) AS total_stop_min,
    ROUND(100.0 * stop_count / NULLIF(grand_total, 0), 1) AS pct_count,
    ROUND(100.0 * cum_count / NULLIF(grand_total, 0), 1) AS cum_pct,
    NOW() AT TIME ZONE 'UTC' AS computed_at
FROM with_cum
ORDER BY stop_count DESC
