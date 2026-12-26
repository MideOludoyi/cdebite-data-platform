{# Keep the current version of each key. Landing keeps every loaded version. #}
{% macro latest_version(table, key, order_by) %}
    select *
    from (
        select
            *,
            row_number() over (partition by {{ key }} order by {{ order_by }}) as version_rank
        from {{ source('landing', table) }}
    ) as versions
    where version_rank = 1
{% endmacro %}
