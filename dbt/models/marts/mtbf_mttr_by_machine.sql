-- ============================================================
-- mtbf_mttr_by_machine : MTBF et MTTR par machine (toutes dates)
--
-- MTBF = temps_de_fonctionnement / nombre_de_pannes
-- MTTR = durée_cumulée_pannes / nombre_de_pannes
-- ============================================================
{{ config(materialized='table') }}

WITH faults AS (
    SELECT
        machine_id,
        line_id,
        date_day,
        shift_id,
        stop_start,
        stop_end,
        duration_s,
        stop_code,
        ROW_NUMBER() OVER (PARTITION BY machine_id ORDER BY stop_start) AS fault_num,
        LAG(stop_end) OVER (PARTITION BY machine_id ORDER BY stop_start) AS prev_stop_end
    FROM {{ ref('fct_stops') }}
    WHERE machine_state = 'FAULT'
      AND stop_code IN ('S01', 'S02')   -- pannes mécaniques et électriques uniquement
      AND shift_id != 'NUIT'
),
uptime AS (
    SELECT
        machine_id,
        SUM(EXTRACT(EPOCH FROM (stop_start - coalesce(prev_stop_end, stop_start)))::int) AS total_uptime_s,
        COUNT(*) AS fault_count,
        SUM(duration_s) AS total_repair_s
    FROM faults
    GROUP BY machine_id
)
SELECT
    u.machine_id,
    m.line_id,
    m.machine_name,
    m.machine_type,
    u.fault_count,
    CASE WHEN u.fault_count > 0
        THEN ROUND(u.total_uptime_s::numeric / u.fault_count / 60, 1)
        ELSE NULL
    END AS mtbf_min,
    CASE WHEN u.fault_count > 0
        THEN ROUND(u.total_repair_s::numeric / u.fault_count / 60, 1)
        ELSE NULL
    END AS mttr_min,
    NOW() AT TIME ZONE 'UTC' AS computed_at
FROM uptime u
LEFT JOIN {{ ref('dim_machines') }} m USING (machine_id)
