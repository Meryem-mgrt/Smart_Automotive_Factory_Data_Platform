-- ============================================================
-- fct_stops : intervalles d'arrêt calculés depuis les state_events
-- ============================================================
{{ config(materialized='incremental', unique_key='stop_id') }}

WITH ordered_states AS (
    SELECT
        message_id,
        machine_id,
        line_id,
        ts,
        date_day,
        shift_id,
        machine_state,
        stop_code,
        LEAD(ts) OVER (PARTITION BY machine_id ORDER BY ts, message_id) AS next_ts
    FROM {{ ref('stg_state_events') }}
    {% if is_incremental() %}
    WHERE ts > (SELECT coalesce(max(stop_start), '1970-01-01'::timestamptz) - interval '10 minutes' FROM {{ this }})
    {% endif %}
)
SELECT
    o.message_id::text AS stop_id,
    o.machine_id,
    o.line_id,
    o.ts AS stop_start,
    o.next_ts AS stop_end,
    LEAST(
        GREATEST(0, EXTRACT(EPOCH FROM (o.next_ts - o.ts))::int),
        28800
    ) AS duration_s,
    o.machine_state,
    o.stop_code,
    o.date_day,
    o.shift_id,
    CASE
        WHEN o.machine_state IN ('STOP', 'FAULT')
         AND o.stop_code IS NOT NULL
         AND coalesce(sc.is_planned, 0) = 0
        THEN 1
        ELSE 0
    END AS is_unplanned
FROM ordered_states o
LEFT JOIN {{ ref('stop_codes') }} sc ON o.stop_code = sc.stop_code
WHERE o.machine_state IN ('STOP', 'FAULT', 'MAINT')
  AND o.next_ts IS NOT NULL
