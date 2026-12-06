-- mtbf_mttr_by_machine : MTBF et MTTR par machine (toutes dates)
--
-- MTBF = temps_de_fonctionnement_réel / nombre_de_pannes
-- MTTR = durée_cumulée_des_pannes / nombre_de_pannes
--
-- Le temps de fonctionnement est le temps passé à l'état RUN, mesuré avec la télémétrie
-- (1 échantillon = var telemetry_interval_s secondes). Les nuits, week-ends et pauses
-- ne comptent donc PAS dans le MTBF (contrairement à l'écart "fin de panne -> début de la suivante").
-- Les 27 machines sont présentes : sans panne, MTBF et MTTR valent NULL.
-- ============================================================
{{ config(materialized='table') }}

WITH run_time AS (
    -- Temps de fonctionnement par machine = nombre d'échantillons RUN × intervalle d'échantillonnage
    SELECT
        machine_id,
        SUM(run_samples) * {{ var('telemetry_interval_s') }} AS run_s
    FROM {{ ref('fct_telemetry_5min') }}
    WHERE shift_id != 'NUIT'  -- cohérent avec les autres KPI : seuls les postes MATIN / APRES_MIDI comptent
    GROUP BY machine_id
),
faults AS (
    -- Pannes franches uniquement : mécaniques (S01) et électriques (S02)
    SELECT
        machine_id,
        COUNT(*)        AS fault_count,
        SUM(duration_s) AS total_repair_s
    FROM {{ ref('fct_stops') }}
    WHERE machine_state = 'FAULT'
      AND stop_code IN ('S01', 'S02')
      AND shift_id != 'NUIT'
    GROUP BY machine_id
)
SELECT
    m.machine_id,
    m.line_id,
    m.machine_name,
    m.machine_type,
    COALESCE(f.fault_count, 0) AS fault_count,
    COALESCE(r.run_s, 0)       AS run_s,
    -- MTBF en minutes (NULL si aucune panne ou aucun temps de marche mesuré)
    CASE WHEN COALESCE(f.fault_count, 0) > 0 AND COALESCE(r.run_s, 0) > 0
        THEN ROUND(r.run_s::numeric / f.fault_count / 60, 1)
        ELSE NULL
    END AS mtbf_min,
    -- MTTR en minutes (NULL si aucune panne)
    CASE WHEN COALESCE(f.fault_count, 0) > 0
        THEN ROUND(f.total_repair_s::numeric / f.fault_count / 60, 1)
        ELSE NULL
    END AS mttr_min,
    NOW() AT TIME ZONE 'UTC' AS computed_at
FROM {{ ref('dim_machines') }} m
LEFT JOIN run_time r ON r.machine_id = m.machine_id
LEFT JOIN faults   f ON f.machine_id = m.machine_id