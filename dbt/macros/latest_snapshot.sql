{# Keep only the most recent snapshot of a tracker. Each load stamps all rows alike. #}
{% macro latest_snapshot(table) %}
    select *
    from (
        select *, max(_loaded_at) over () as latest_load
        from {{ source('landing', table) }}
    ) as loads
    where _loaded_at = latest_load
{% endmacro %}
