{#- Reading Bronze Parquet files. Paths are discovered at run time. -#}

{%- macro sql_string(value) -%}
'{{ value | string | replace("'", "''") }}'
{%- endmacro -%}


{#- SQL list literal of file paths. -#}
{%- macro sql_file_list(files) -%}
[{%- for file in files -%}{{ sql_string(file) }}{{ ", " if not loop.last }}{%- endfor -%}]
{%- endmacro -%}


{#- Every Parquet file of one Bronze table, in path order. -#}
{%- macro bronze_files(table_name) -%}
  {%- set files = [] -%}
  {%- if execute -%}
    {%- for root in [var("bronze_root"), var("extra_bronze_root")] if root -%}
      {%- set pattern = (root | replace("\\", "/")) ~ "/" ~ table_name ~ "/**/*.parquet" -%}
      {%- set found = run_query("SELECT file FROM glob(" ~ sql_string(pattern) ~ ") ORDER BY file") -%}
      {%- for row in found.rows -%}
        {%- do files.append(row[0]) -%}
      {%- endfor -%}
    {%- endfor -%}
  {%- endif -%}
  {{- return(files) -}}
{%- endmacro -%}


{#-
  Groups the files by identical Parquet schema. Each group is a dict with its
  `files` and its `columns` (name -> DuckDB type).
-#}
{%- macro bronze_file_groups(table_name) -%}
  {%- set files = bronze_files(table_name) -%}
  {%- set files_by_schema = {} -%}
  {%- if files -%}
    {%- set schemas = run_query(
        "SELECT file_name, string_agg(concat_ws(':', name, type, logical_type, duckdb_type), ',' ORDER BY column_id)"
        ~ " FROM parquet_schema(" ~ sql_file_list(files) ~ ") GROUP BY file_name ORDER BY file_name"
    ) -%}
    {%- for row in schemas.rows -%}
      {%- do files_by_schema.setdefault(row[1], []).append(row[0]) -%}
    {%- endfor -%}
  {%- endif -%}
  {%- set groups = [] -%}
  {%- for group_files in files_by_schema.values() -%}
    {%- set described = run_query(
        "DESCRIBE SELECT * FROM read_parquet(" ~ sql_file_list(group_files[:1]) ~ ", hive_partitioning = false)"
    ) -%}
    {%- set columns = {} -%}
    {%- for row in described.rows -%}
      {%- do columns.update({row[0]: row[1]}) -%}
    {%- endfor -%}
    {%- do groups.append({"files": group_files, "columns": columns}) -%}
  {%- endfor -%}
  {{- return(groups) -}}
{%- endmacro -%}


{#-
  Cast to the contract type. A column that is NULL in a whole file is stored
  without a type and read as INTEGER, which has no direct cast to a timestamp.
-#}
{%- macro cast_bronze_column(name, source_type, target_type) -%}
{%- if target_type.startswith("TIMESTAMP") and "INT" in source_type -%}
CAST(CAST("{{ name }}" AS VARCHAR) AS {{ target_type }})
{%- else -%}
CAST("{{ name }}" AS {{ target_type }})
{%- endif -%}
{%- endmacro -%}


{#- NaN and infinity are not valid JSON numbers, so they are kept as strings. -#}
{%- macro json_value(name, source_type) -%}
{%- if source_type in ("DOUBLE", "FLOAT") -%}
CASE WHEN isfinite("{{ name }}") THEN to_json("{{ name }}") ELSE to_json(CAST("{{ name }}" AS VARCHAR)) END
{%- else -%}
"{{ name }}"
{%- endif -%}
{%- endmacro -%}


{#-
  All rows of a Bronze table with `columns` (name -> type) cast to those types,
  plus `bronze_row_number` and `raw_payload_json`.

  Files are read one schema at a time instead of with union_by_name, so the JSON
  holds exactly the columns of the row's own file. Columns a file lacks are NULL.
-#}
{%- macro bronze_rows(table_name, columns) -%}
{%- for group in bronze_file_groups(table_name) %}
SELECT
    file_row_number + 1 AS bronze_row_number,
    {%- for name, type in columns.items() %}
    {% if name in group.columns -%}
    {{ cast_bronze_column(name, group.columns[name], type) }} AS "{{ name }}",
    {%- else -%}
    CAST(NULL AS {{ type }}) AS "{{ name }}",
    {%- endif -%}
    {%- endfor %}
    CAST(json_object(
        {%- for name, type in group.columns.items() %}
        {{ sql_string(name) }}, {{ json_value(name, type) }}{{ "," if not loop.last }}
        {%- endfor %}
    ) AS VARCHAR) AS raw_payload_json
FROM read_parquet(
    {{ sql_file_list(group.files) }},
    file_row_number = true,
    hive_partitioning = false
)
{{ "UNION ALL" if not loop.last }}
{%- else %}
SELECT
    CAST(NULL AS BIGINT) AS bronze_row_number,
    {%- for name, type in columns.items() %}
    CAST(NULL AS {{ type }}) AS "{{ name }}",
    {%- endfor %}
    CAST(NULL AS VARCHAR) AS raw_payload_json
WHERE false
{%- endfor %}
{%- endmacro -%}


{#- Row count per batch, straight from the files and independent of staging. -#}
{%- macro bronze_batch_counts(table_name) -%}
{%- set files = bronze_files(table_name) -%}
SELECT
    {{ sql_string(table_name) }} AS source_table,
    {%- if files %}
    _batch_id,
    COUNT(*) AS bronze_rows
FROM read_parquet({{ sql_file_list(files) }}, union_by_name = true, hive_partitioning = false)
GROUP BY _batch_id
    {%- else %}
    CAST(NULL AS VARCHAR) AS _batch_id,
    CAST(0 AS BIGINT) AS bronze_rows
WHERE false
    {%- endif %}
{%- endmacro -%}
