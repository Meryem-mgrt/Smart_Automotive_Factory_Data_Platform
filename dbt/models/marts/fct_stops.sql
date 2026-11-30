-- ============================================================
-- fct_stops : intervalles d'arrêt calculés depuis les state_events
-- ============================================================
{{ config(materialized='incremental', unique_key='stop_id') }}

WITH ordered_states AS (
    SELECT
        machine_id,
        line_id,
        ts,
        date_day,
        shift_id,
        machine_state,
        stop_code,
        LEAD(ts) OVER (PARTITION BY machine_id ORDER BY ts) AS next_ts,
        LEAD(machine_state) OVER (PARTITION BY machine_id ORDER BY ts) AS next_state
    FROM {{ ref('stg_state_events') }}
    {% if is_incremental() %}
    WHERE ts > (SELECT coalesce(max(stop_start), '1970-01-01'::timestamptz) - interval '10 minutes' FROM {{ this }})
    {% endif %}
)
SELECT
    md5(machine_id || ts::text) AS stop_id,
    machine_id,
    line_id,
    ts AS stop_start,
    next_ts AS stop_end,
    EXTRACT(EPOCH FROM (coalesce(next_ts, ts + interval '5 minutes') - ts))::int AS duration_s,
    machine_state,
    stop_code,
    date_day,
    shift_id,
    CASE WHEN machine_state IN ('STOP', 'FAULT') THEN 1 ELSE 0 END AS is_unplanned
FROM ordered_states
WHERE machine_state IN ('STOP', 'FAULT', 'MAINT')
  AND next_ts IS NOT NULL
