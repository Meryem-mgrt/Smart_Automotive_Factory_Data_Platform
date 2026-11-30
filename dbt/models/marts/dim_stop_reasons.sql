-- ============================================================
-- dim_stop_reasons : dimension codes arrêt
-- ============================================================
{{ config(materialized='table') }}

SELECT
    stop_code,
    description AS stop_description,
    is_planned::boolean AS is_planned
FROM {{ ref('stop_codes') }}
