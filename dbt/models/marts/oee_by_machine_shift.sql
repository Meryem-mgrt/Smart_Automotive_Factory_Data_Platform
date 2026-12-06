-- ============================================================
-- oee_by_machine_shift : TRS/OEE par machine et par poste
--
-- TRS = Disponibilité × Performance × Qualité
--   D = (temps_ouverture - arrêts_non_planifiés) / temps_ouverture
--   P = (pièces_produites × cycle_théorique) / (temps_ouverture - arrêts_non_planifiés)
--   Q = pièces_bonnes / pièces_produites
-- ============================================================
{{ config(materialized='table') }}

WITH shift_seconds AS (
    -- Durée d'un poste : 8h = 28 800 s, moins les pauses planifiées 2 × 30 min = 1 800 s
    -- Durée nette disponible : 27 000 s
    SELECT 27000 AS available_s
),
unplanned_stops AS (
    SELECT
        machine_id,
        date_day,
        shift_id,
        SUM(duration_s) AS unplanned_stop_s
    FROM {{ ref('fct_stops') }}
    WHERE is_unplanned = 1
      AND shift_id != 'NUIT'
    GROUP BY machine_id, date_day, shift_id
),
production_agg AS (
    SELECT
        machine_id,
        line_id,
        date_day,
        shift_id,
        COUNT(*) AS total_pieces,
        SUM(CASE WHEN is_good THEN 1 ELSE 0 END) AS good_pieces,
        SUM(CASE WHEN NOT is_good THEN 1 ELSE 0 END) AS scrap_pieces
    FROM {{ ref('fct_production') }}
    WHERE shift_id != 'NUIT'
    GROUP BY machine_id, line_id, date_day, shift_id
),
combined AS (
    SELECT
        p.machine_id,
        p.line_id,
        p.date_day,
        p.shift_id,
        p.total_pieces,
        p.good_pieces,
        p.scrap_pieces,
        COALESCE(u.unplanned_stop_s, 0) AS unplanned_stop_s,
        (SELECT available_s FROM shift_seconds) AS available_s,
        m.theoretical_cycle_s
    FROM production_agg p
    LEFT JOIN unplanned_stops u
        ON p.machine_id = u.machine_id AND p.date_day = u.date_day AND p.shift_id = u.shift_id
    LEFT JOIN {{ ref('dim_machines') }} m ON p.machine_id = m.machine_id
)
SELECT
    machine_id,
    line_id,
    date_day,
    shift_id,
    total_pieces,
    good_pieces,
    scrap_pieces,
    unplanned_stop_s,
    available_s,
    theoretical_cycle_s,
    -- Disponibilité
    ROUND(
        GREATEST(0, (available_s - unplanned_stop_s)::numeric / NULLIF(available_s, 0)),
        4
    ) AS availability,
    -- Performance
    ROUND(
        GREATEST(
            0,
            LEAST(1, (total_pieces * theoretical_cycle_s)::numeric / NULLIF(GREATEST(0, available_s - unplanned_stop_s), 0))
        ),
        4
    ) AS performance,
    -- Qualité
    ROUND(
        good_pieces::numeric / NULLIF(total_pieces, 0),
        4
    ) AS quality,
    -- TRS / OEE
    ROUND(
        GREATEST(0, (available_s - unplanned_stop_s)::numeric / NULLIF(available_s, 0))
        * GREATEST(
            0,
            LEAST(1, (total_pieces * theoretical_cycle_s)::numeric / NULLIF(GREATEST(0, available_s - unplanned_stop_s), 0))
        )
        * (good_pieces::numeric / NULLIF(total_pieces, 0)),
        4
    ) AS oee,
    -- Taux de rebut
    ROUND(
        scrap_pieces::numeric / NULLIF(total_pieces, 0),
        4
    ) AS scrap_rate,
    NOW() AT TIME ZONE 'UTC' AS computed_at
FROM combined
WHERE total_pieces > 0
