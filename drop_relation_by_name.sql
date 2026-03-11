{% macro drop_relation_by_name(relation) %}
  {% if relation is none %}
    {% do log("drop_relation_by_name: relation no provisto, nada que hacer.", info=True) %}
    {% do return(None) %}
  {% endif %}

  {% set database = relation.get("database") %}
  {% set schema = relation.get("schema") %}
  {% set identifier = relation.get("identifier") %}

  {% if identifier is none %}
    {% do exceptions.raise_compiler_error("drop_relation_by_name requiere 'identifier'.") %}
  {% endif %}

  {% set existing = adapter.get_relation(
    database=database,
    schema=schema,
    identifier=identifier
  ) %}

  {% if existing is none %}
    {% do log(
      "drop_relation_by_name: la relación "
      ~ (database or '-') ~ "." ~ (schema or '-') ~ "." ~ identifier
      ~ " no existe.",
      info=True
    ) %}
    {% do return(None) %}
  {% endif %}

  {% do drop_relation(existing) %}
  {% do log("drop_relation_by_name: relación eliminada.", info=True) %}
{% endmacro %}

