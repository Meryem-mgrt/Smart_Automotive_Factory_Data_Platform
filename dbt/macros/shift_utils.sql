{% macro factory_date(ts_col) -%}
    ({{ ts_col }} AT TIME ZONE '{{ var("factory_tz") }}')::date
{%- endmacro %}

{% macro factory_shift_id(ts_col) -%}
    CASE
        WHEN EXTRACT(HOUR FROM ({{ ts_col }} AT TIME ZONE '{{ var("factory_tz") }}')) >= 6
         AND EXTRACT(HOUR FROM ({{ ts_col }} AT TIME ZONE '{{ var("factory_tz") }}')) < 14 THEN 'MATIN'
        WHEN EXTRACT(HOUR FROM ({{ ts_col }} AT TIME ZONE '{{ var("factory_tz") }}')) >= 14
         AND EXTRACT(HOUR FROM ({{ ts_col }} AT TIME ZONE '{{ var("factory_tz") }}')) < 22 THEN 'APRES_MIDI'
        ELSE 'NUIT'
    END
{%- endmacro %}
