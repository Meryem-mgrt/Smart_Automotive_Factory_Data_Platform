{{
    config(
        materialized='incremental',
        unique_key='message_id',
        post_hook=[
            "CREATE INDEX IF NOT EXISTS idx_stg_state_machine_ts ON {{ this }} (machine_id, ts DESC)"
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
        upper(trim(state)) AS machine_state,
        nullif(trim(stop_code), '') AS stop_code
    FROM {{ source('raw', 'state_events') }}
    {% if is_incremental() %}
    WHERE received_at >= (
        SELECT coalesce(max(received_at), '1970-01-01'::timestamptz) - interval '1 minute'
        FROM {{ this }}
    )
    {% endif %}
)
SELECT DISTINCT ON (message_id)
    message_id,
    machine_id,
    line_id,
    ts,
    received_at,
    {{ factory_date('ts') }} AS date_day,
    {{ factory_shift_id('ts') }} AS shift_id,
    machine_state,
    stop_code
FROM source_rows
ORDER BY message_id, ts DESC, received_at DESC
