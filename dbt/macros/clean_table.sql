{#
  Where a clean-layer table comes from (phase 6).
  - engine duckdb (default): the table in this DuckDB file, as a dbt source (shows in lineage).
  - engine spark: the Iceberg table written by PySpark, read at ONE fixed snapshot. `transform` looks up
    each table's newest snapshot once, before dbt starts, and passes it in, so every model and test in
    the run reads the same data even if Spark commits new rows meanwhile.
#}
{% macro clean_table(name) %}
  {%- if var('engine', 'duckdb') == 'spark' -%}
    iceberg_scan('{{ var("warehouse") }}/{{ name }}', snapshot_from_id = {{ var("snapshots")[name] }})
  {%- else -%}
    {{ source('clean', name) }}
  {%- endif -%}
{% endmacro %}
