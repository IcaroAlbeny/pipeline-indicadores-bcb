{% macro register_quality_result(test_name, table_name, status, column_name=none, message=none, rows_affected=none) %}
    {# Macro para registrar resultado de qualidade na tabela ops.data_quality_results #}
    {% set run_id = var('dbt_run_id', none) %}

    {% if run_id is not none %}
        {% set query %}
            select ops.fn_registra_qualidade(
                '{{ run_id }}'::uuid,
                '{{ test_name }}',
                '{{ table_name }}',
                {% if column_name is not none %}'{{ column_name }}'{% else %}null{% endif %}::varchar,
                '{{ status }}',
                {% if message is not none %}'{{ message | replace("'", "''") }}'{% else %}null{% endif %}::text,
                {% if rows_affected is not none %}{{ rows_affected }}{% else %}null{% endif %}::bigint
            );
        {% endset %}

        {% do run_query(query) %}
    {% endif %}
{% endmacro %}