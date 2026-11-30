-- ============================================================
-- fct_production : faits de production par pièce
-- ============================================================
{{ config(materialized='incremental', unique_key='message_id') }}

SELECT
    p.message_id,
    p.machine_id,
    p.line_id,
    p.ts,
    p.date_day,
    p.shift_id,
    p.product_variant,
    p.production_result,
    p.is_good,
    p.defect_code,
    d.defect_code AS defect_code_key,
    d.description AS defect_description,
    1 AS piece_count
FROM {{ ref('stg_production') }} p
LEFT JOIN {{ ref('defect_codes') }} d ON p.defect_code = d.defect_code
{% if is_incremental() %}
WHERE p.ts > (SELECT coalesce(max(ts), '1970-01-01'::timestamptz) - interval '5 minutes' FROM {{ this }})
{% endif %}
