-- ============================================================
-- dim_machines : dimension machines (de la seed ref.machines)
-- ============================================================
{{ config(materialized='table') }}

SELECT
    m.machine_id,
    m.line_id,
    m.machine_type,
    m.name AS machine_name,
    m.theoretical_cycle_s,
    l.name AS line_name,
    l.process AS line_process,
    l.sequence_order AS line_order
FROM {{ ref('machines') }} m
LEFT JOIN {{ ref('lines') }} l USING (line_id)
