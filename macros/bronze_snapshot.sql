{% macro bronze_snapshot(source_name) %}
    {% set root = env_var('BRONZE_ROOT', 'data/bronze') %}
    {% set day = var('snapshot_date', '') | string %}
    {% if execute and not modules.re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', day) %}
        {{ exceptions.raise_compiler_error('Set snapshot_date to YYYY-MM-DD') }}
    {% endif %}
    select *
    from read_parquet(
        '{{ root | replace("'", "''") }}/{{ source_name }}/ingestion_date={{ day }}/{{ source_name }}.parquet',
        hive_partitioning = true
    )
{% endmacro %}
