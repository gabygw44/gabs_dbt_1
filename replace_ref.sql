{% macro ref(package_name, model_name=None) %}
    {% if model_name is none %}
        {% set actual_model_name = package_name %}
        {% set actual_package_name = None %}
    {% else %}
        {% set actual_model_name = model_name %}
        {% set actual_package_name = package_name %}
    {% endif %}

    {% if flags.WHICH == 'test' %}
        {% if actual_package_name %}
            {{ return(builtins.ref(actual_package_name, actual_model_name)) }}
        {% else %}
            {{ return(builtins.ref(actual_model_name)) }}
        {% endif %}
    {% elif target.name != 'common' %}
        {% set company_name = project_name.replace('dbt_', '') %}
        {% set common_schema = company_name ~ '_common' %}

        {% set common_relation = adapter.get_relation(
            database=target.database,
            schema=common_schema,
            identifier=actual_model_name
        ) %}
        
        {% if common_relation %}
            {{ return(common_relation) }}
        {% else %}
            {% if actual_package_name %}
                {{ return(builtins.ref(actual_package_name, actual_model_name)) }}
            {% else %}
                {{ return(builtins.ref(actual_model_name)) }}
            {% endif %}
        {% endif %}
    {% else %}
        {% if actual_package_name %}
            {{ return(builtins.ref(actual_package_name, actual_model_name)) }}
        {% else %}
            {{ return(builtins.ref(actual_model_name)) }}
        {% endif %}
    {% endif %}
{% endmacro %}
