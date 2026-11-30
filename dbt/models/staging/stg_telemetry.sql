{{
    config(
        materialized='incremental',
        unique_key='message_id',
        post_hook=[
            "CREATE INDEX IF NOT EXISTS idx_stg_telemetry_machine_ts ON {{ this }} (machine_id, ts DESC)"
        ]
    )
}}

WITH source_rows AS (
    SELECT
        message_id,
        trim(machine_id) AS machine_id,
        trim(line_id) AS line_id,
        ts,
        received_at,
        payload
    FROM {{ source('raw', 'telemetry') }}
    {% if is_incremental() %}
    WHERE received_at >= (
        SELECT coalesce(max(received_at), '1970-01-01'::timestamptz) - interval '1 minute'
        FROM {{ this }}
    )
    {% endif %}
),
dedup AS (
    SELECT DISTINCT ON (message_id)
        message_id,
        machine_id,
        line_id,
        ts,
        received_at,
        {{ factory_date('ts') }} AS date_day,
        {{ factory_shift_id('ts') }} AS shift_id,
        (payload -> 'mesures' ->> 'temperature')::double precision AS temperature_c,
        (payload -> 'mesures' ->> 'vibration')::double precision AS vibration_mms,
        (payload -> 'mesures' ->> 'courant')::double precision AS current_a,
        (payload -> 'mesures' ->> 'pression')::double precision AS pressure_bar,
        (payload ->> 'cadence')::double precision AS cadence_ppm,
        upper(trim(payload ->> 'etat')) AS machine_state,
        nullif(trim(payload -> 'sim' ->> 'scenario'), '') AS sim_scenario,
        nullif(trim(payload -> 'sim' ->> 'phase'), '') AS sim_phase,
        (payload -> 'sim' ->> 'minutes_to_fault')::double precision AS sim_minutes_to_fault,
        coalesce((payload -> 'sim' ->> 'quality_burst')::boolean, false) AS sim_quality_burst
    FROM source_rows
    ORDER BY message_id, ts DESC, received_at DESC
)
SELECT * FROM dedup
