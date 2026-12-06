-- ============================================================
-- fct_telemetry_5min : agrégation des mesures capteurs par fenêtre de 5 minutes
-- ============================================================
{{ config(materialized='incremental', unique_key='telemetry_bucket_id') }}

WITH bucketed AS (
    SELECT
        machine_id,
        line_id,
        date_day,
        shift_id,
        date_trunc('hour', ts)
            + interval '5 minutes' * floor(extract(minute FROM ts) / 5)::int AS bucket_5min,
        temperature_c,
        vibration_mms,
        current_a,
        pressure_bar,
        cadence_ppm,
        machine_state
    FROM {{ ref('stg_telemetry') }}
    {% if is_incremental() %}
    WHERE ts >= (
        SELECT coalesce(max(bucket_5min), '1970-01-01'::timestamptz) - interval '10 minutes'
        FROM {{ this }}
    )
    {% endif %}
)
SELECT
    md5(machine_id || '|' || bucket_5min::text) AS telemetry_bucket_id,
    machine_id,
    line_id,
    date_day,
    shift_id,
    bucket_5min,
    COUNT(*) AS sample_count,
    ROUND(AVG(temperature_c)::numeric, 2) AS avg_temperature_c,
    ROUND(MAX(temperature_c)::numeric, 2) AS max_temperature_c,
    ROUND(AVG(vibration_mms)::numeric, 2) AS avg_vibration_mms,
    ROUND(MAX(vibration_mms)::numeric, 2) AS max_vibration_mms,
    ROUND(AVG(current_a)::numeric, 2) AS avg_current_a,
    ROUND(MAX(current_a)::numeric, 2) AS max_current_a,
    ROUND(AVG(pressure_bar)::numeric, 2) AS avg_pressure_bar,
    ROUND(MIN(pressure_bar)::numeric, 2) AS min_pressure_bar,
    ROUND(AVG(cadence_ppm)::numeric, 2) AS avg_cadence_ppm,
    SUM(CASE WHEN machine_state = 'RUN' THEN 1 ELSE 0 END) AS run_samples,
    SUM(CASE WHEN machine_state = 'FAULT' THEN 1 ELSE 0 END) AS fault_samples
FROM bucketed
GROUP BY machine_id, line_id, date_day, shift_id, bucket_5min
