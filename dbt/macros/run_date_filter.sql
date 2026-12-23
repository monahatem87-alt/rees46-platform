{#- Incremental filter. With run_date (Airflow): only that day.
    Without it (manual run): only days newer than what the table already has. -#}
{% macro run_date_filter(column) -%}
  {%- if is_incremental() and var('run_date') -%}
    and {{ column }} = '{{ var("run_date") }}'
  {%- elif is_incremental() -%}
    and {{ column }} > (select coalesce(max({{ column }}), '1900-01-01') from {{ this }})
  {%- endif -%}
{%- endmacro %}

{#- Pre-hook: remove the day before it is inserted again, so reruns never duplicate. -#}
{% macro delete_run_date(column) -%}
  {%- if is_incremental() and var('run_date') -%}
    delete from {{ this }} where {{ column }} = '{{ var("run_date") }}'
  {%- endif -%}
{%- endmacro %}
