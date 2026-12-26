-- Shapes of every tracker cell without its content: letter runs become "a" and
-- digits become "9". Brackets reveal padding. Shows the six commonest per column.
{% set trackers = [
    'courier_shifts_incentives',
    'marketing_campaigns_promos',
    'restaurant_commission_contracts',
    'support_refunds_disputes',
] %}
{% set parts = [] %}
{% for tracker in trackers %}
    {% set relation = adapter.get_relation(database=target.database, schema='landing', identifier=tracker) %}
    {% for column in adapter.get_columns_in_relation(relation) %}
        {% if not column.name.startswith('_') %}
            {% do parts.append(
                "select '" ~ tracker ~ "' as tracker, '" ~ column.name ~ "' as col, "
                ~ "'[' || coalesce(regexp_replace(regexp_replace(" ~ column.name
                ~ ", '[[:alpha:]]+', 'a'), '[[:digit:]]', '9'), '<null>') || ']' as shape, "
                ~ "count(*) as n from landing." ~ tracker ~ " group by 1, 2, 3"
            ) %}
        {% endif %}
    {% endfor %}
{% endfor %}

select tracker, col, shape, n
from (
    select *, row_number() over (partition by tracker, col order by n desc) as shape_rank
    from ({{ parts | join(' union all ') }}) as shapes
) as ranked
where shape_rank <= 6
order by tracker, col, n desc
