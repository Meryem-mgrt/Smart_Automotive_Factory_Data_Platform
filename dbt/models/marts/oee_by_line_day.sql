-- ============================================================
-- oee_by_line_day : TRS/OEE agrégé par ligne et par jour
-- ============================================================
{{ config(materialized='table') }}

SELECT
    line_id,
    date_day,
    SUM(total_pieces)       AS total_pieces,
    SUM(good_pieces)        AS good_pieces,
    SUM(scrap_pieces)       AS scrap_pieces,
    ROUND(AVG(availability), 4) AS avg_availability,
    ROUND(AVG(performance), 4)  AS avg_performance,
    ROUND(AVG(quality), 4)      AS avg_quality,
    ROUND(AVG(oee), 4)          AS avg_oee,
    ROUND(AVG(scrap_rate), 4)   AS avg_scrap_rate,
    COUNT(DISTINCT machine_id)  AS machine_count,
    NOW() AT TIME ZONE 'UTC'    AS computed_at
FROM {{ ref('oee_by_machine_shift') }}
GROUP BY line_id, date_day
ORDER BY date_day DESC, line_id
