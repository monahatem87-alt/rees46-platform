select 1 as step_order, '1 sessions' as step, count_big(*) as sessions from {{ ref('fct_sessions') }}
union all
select 2, '2 with a view', sum(cast(case when views > 0 then 1 else 0 end as bigint)) from {{ ref('fct_sessions') }}
union all
select 3, '3 with a cart (incomplete in source)', sum(cast(reached_cart as bigint)) from {{ ref('fct_sessions') }}
union all
select 4, '4 with a purchase', sum(cast(converted as bigint)) from {{ ref('fct_sessions') }}
