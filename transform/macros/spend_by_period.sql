{# Roll the dense daily category mart up to weeks (Monday start) or months. A period is
   complete when every one of its days is inside the data's date range; averages should
   use complete periods only, since the first and last ones are usually partial. #}
{% macro spend_by_period(period) %}
with daily as (
    select *, cast(date_trunc('{{ period }}', spend_date) as date) as period_start
    from {{ ref('fct_daily_spend_by_category') }}
),

coverage as (
    select period_start, count(distinct spend_date) as days_in_data
    from daily
    group by period_start
)

select
    d.period_start as {{ period }}_start,
    d.category,
    d.category_group,
    cast(c.days_in_data as integer) as days_in_data,
    c.days_in_data = {% if period == 'week' %}7{% else %}
        datediff('day', d.period_start, d.period_start + interval 1 month){% endif %}
        as is_complete,
    cast(sum(d.purchase_count) as integer) as purchase_count,
    cast(sum(d.gross_spend) as decimal(12, 2)) as gross_spend,
    cast(sum(d.refunds) as decimal(12, 2)) as refunds,
    cast(sum(d.net_spend) as decimal(12, 2)) as net_spend
from daily as d
join coverage as c on c.period_start = d.period_start
group by d.period_start, d.category, d.category_group, c.days_in_data
{% endmacro %}
