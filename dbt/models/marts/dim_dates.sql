-- ============================================================
-- dim_dates : dimension calendrier (1 ligne par jour-équipe unique)
-- ============================================================
{{ config(materialized='table') }}

SELECT DISTINCT
    date_day,
    shift_id,
    EXTRACT(YEAR FROM date_day)::int AS year,
    EXTRACT(MONTH FROM date_day)::int AS month,
    EXTRACT(WEEK FROM date_day)::int AS week,
    TO_CHAR(date_day, 'YYYY-MM') AS year_month,
    s.name AS shift_name,
    s.start_time AS shift_start,
    s.end_time AS shift_end
FROM {{ ref('fct_telemetry_5min') }} t
LEFT JOIN {{ ref('shifts') }} s USING (shift_id)
WHERE shift_id != 'NUIT'
ORDER BY date_day, shift_id
