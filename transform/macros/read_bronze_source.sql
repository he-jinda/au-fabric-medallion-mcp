{# Macros for reading Bronze Parquet files without Hive directory columns,
   preserving exact per-file schemas for raw_payload_json and 1-based row numbers. #}

{% macro resolve_bronze_files(table_name) %}
    {% set raw_root = var('bronze_root', env_var('BRONZE_ROOT', '')) %}
    {% if not raw_root %}
        {{ exceptions.raise_compiler_error(
            "bronze_root is required. Pass --vars '{\"bronze_root\": \"...\"}' or set BRONZE_ROOT."
        ) }}
    {% endif %}

    {% set norm_root = raw_root | replace('\\', '/') %}
    {% if norm_root.endswith('/') %}
        {% set norm_root = norm_root[:-1] %}
    {% endif %}

    {% set files = [] %}
    {% if execute %}
        {% set pattern = norm_root ~ '/' ~ table_name ~ '/**/*.parquet' %}
        {% set pattern_sql = pattern | replace("'", "''") %}
        {% set glob_result = run_query("SELECT file FROM glob('" ~ pattern_sql ~ "') ORDER BY file") %}
        {% if glob_result is not none %}
            {% for row in glob_result.rows %}
                {% do files.append(row[0] | replace('\\', '/')) %}
            {% endfor %}
        {% endif %}

        {% if table_name == 'raw_open_meteo_hourly' %}
            {% set extra = var('extra_weather_parquet', '') %}
            {% if extra %}
                {% do files.append(extra | replace('\\', '/')) %}
            {% endif %}
        {% endif %}
    {% endif %}

    {{ return(files) }}
{% endmacro %}


{% macro read_bronze_source(table_name, schema_cols) %}
    {% set files = resolve_bronze_files(table_name) %}

    {% if not execute or (files | length == 0) %}
SELECT
    {% for col_name, col_type in schema_cols %}
    CAST(NULL AS {{ col_type }}) AS "{{ col_name }}",
    {% endfor %}
    CAST(NULL AS BIGINT) AS _bronze_row_number,
    CAST(NULL AS VARCHAR) AS _raw_payload_json,
    CAST(NULL AS VARCHAR) AS _source_file
WHERE 1 = 0
    {% else %}
        {% set file_literals = [] %}
        {% for f in files %}
            {% do file_literals.append("'" ~ (f | replace("'", "''")) ~ "'") %}
        {% endfor %}
        {% set schema_sql %}
            WITH raw_schema AS (
                SELECT
                    file_name,
                    name,
                    num_children,
                    row_number() OVER () AS col_ord
                FROM parquet_schema([{{ file_literals | join(', ') }}])
            )
            SELECT file_name, name
            FROM raw_schema
            WHERE num_children IS NULL
            ORDER BY file_name, col_ord
        {% endset %}
        {% set schema_result = run_query(schema_sql) %}

        {% set cols_by_file = {} %}
        {% for row in schema_result.rows %}
            {% set fname = row[0] | replace('\\', '/') %}
            {% set cname = row[1] %}
            {% if fname not in cols_by_file %}
                {% do cols_by_file.update({fname: []}) %}
            {% endif %}
            {% do cols_by_file[fname].append(cname) %}
        {% endfor %}

        {% set groups = {} %}
        {% for fname in files %}
            {% set fcols = cols_by_file.get(fname, []) %}
            {% set sig = fcols | join('\x1f') %}
            {% if sig not in groups %}
                {% do groups.update({sig: {'cols': fcols, 'files': []}}) %}
            {% endif %}
            {% do groups[sig]['files'].append(fname) %}
        {% endfor %}

SELECT
    {% for col_name, col_type in schema_cols %}
    CAST(NULL AS {{ col_type }}) AS "{{ col_name }}",
    {% endfor %}
    CAST(NULL AS BIGINT) AS _bronze_row_number,
    CAST(NULL AS VARCHAR) AS _raw_payload_json,
    CAST(NULL AS VARCHAR) AS _source_file
WHERE 1 = 0
        {% for sig, grp in groups.items() %}
UNION ALL BY NAME
SELECT
    * EXCLUDE (file_row_number, filename),
    CAST(file_row_number + 1 AS BIGINT) AS _bronze_row_number,
    CAST(
        to_json(
            struct_pack(
                {% for c in grp['cols'] %}
                "{{ c | replace('"', '""') }}" := "{{ c | replace('"', '""') }}"{% if not loop.last %},{% endif %}
                {% endfor %}
            )
        ) AS VARCHAR
    ) AS _raw_payload_json,
    CAST(filename AS VARCHAR) AS _source_file
FROM read_parquet(
    [{% for gf in grp['files'] %}'{{ gf | replace("'", "''") }}'{% if not loop.last %}, {% endif %}{% endfor %}],
    hive_partitioning = false,
    union_by_name = true,
    file_row_number = true,
    filename = true
)
        {% endfor %}
    {% endif %}
{% endmacro %}


{% macro count_bronze_rows_by_batch(table_name) %}
    {% set files = resolve_bronze_files(table_name) %}

    {% if not execute or (files | length == 0) %}
SELECT
    CAST(NULL AS VARCHAR) AS _batch_id,
    CAST(0 AS BIGINT) AS bronze_rows
WHERE 1 = 0
    {% else %}
SELECT
    CAST(_batch_id AS VARCHAR) AS _batch_id,
    CAST(COUNT(*) AS BIGINT) AS bronze_rows
FROM read_parquet(
    [{% for f in files %}'{{ f | replace("'", "''") }}'{% if not loop.last %}, {% endif %}{% endfor %}],
    hive_partitioning = false,
    union_by_name = true
)
GROUP BY CAST(_batch_id AS VARCHAR)
    {% endif %}
{% endmacro %}
