{#- Helpers for the daily (incremental) build. Airflow passes --vars '{run_date: 2019-10-05}'. -#}

{#- fct_events filter. With run_date: only that day.
    Without it (manual run): only days newer than what the table already has. -#}
{% macro run_date_filter(column) -%}
  {%- if is_incremental() and var('run_date') -%}
    and {{ column }} = '{{ var("run_date") }}'
  {%- elif is_incremental() -%}
    and {{ column }} > (select coalesce(max({{ column }}), '1900-01-01') from {{ this }})
  {%- endif -%}
{%- endmacro %}

{#- Pre-hook for fct_events: remove the day before it is inserted again, so reruns never duplicate. -#}
{% macro delete_run_date(column) -%}
  {%- if is_incremental() and var('run_date') -%}
    delete from {{ this }} where {{ column }} = '{{ var("run_date") }}'
  {%- endif -%}
{%- endmacro %}

{#- True when this build only has to touch the run's day. -#}
{% macro is_daily_run() -%}
  {{ return(is_incremental() and var('run_date') is not none) }}
{%- endmacro %}

{#- The run's day as an integer date_key (yyyymmdd). -#}
{% macro run_date_key() -%}
  {{ var('run_date') | string | replace('-', '') }}
{%- endmacro %}

{#- True when an existing table already has the column (checked at run time). -#}
{% macro has_column(relation, column) -%}
  {%- if not execute -%}{{ return(true) }}{%- endif -%}
  {%- set names = adapter.get_columns_in_relation(relation) | map(attribute='name') | map('lower') | list -%}
  {{ return(column | lower in names) }}
{%- endmacro %}
