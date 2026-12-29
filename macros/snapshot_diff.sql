{% macro get_incremental_snapshot_diff_sql(arg_dict) %}
    {% set target_table = arg_dict['target_relation'] %}
    {% set incoming = arg_dict['temp_relation'] %}
    {% set fields = [] %}
    {% for col in arg_dict['dest_columns'] if col.name | lower != 'ingestion_date' %}
        {% do fields.append(adapter.quote(col.name)) %}
    {% endfor %}
    {% set payload = fields | join(', ') %}

    -- Keep up to the requested number of identical copies, including nulls.
    delete from {{ target_table }} where rowid in (
        select rid from (
            select rid,
                   row_number() over (partition by {{ payload }} order by rid nulls last) as occurrence,
                   count(*) filter (where rid is null) over (partition by {{ payload }}) as wanted
            from (
                select rowid as rid, {{ payload }} from {{ target_table }}
                union all
                select null as rid, {{ payload }} from {{ incoming }}
            ) copies
        ) ranked where rid is not null and occurrence > wanted
    );

    -- Gold represents one complete day. Advance its date even for unchanged values.
    update {{ target_table }}
    set ingestion_date = (select distinct ingestion_date from {{ incoming }})
    where ingestion_date is distinct from (select distinct ingestion_date from {{ incoming }});

    insert into {{ target_table }} ({{ payload }}, ingestion_date)
    select {{ payload }}, ingestion_date from {{ incoming }}
    except all
    select {{ payload }}, ingestion_date from {{ target_table }}
{% endmacro %}
