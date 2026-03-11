{% macro delete_partition_range(relation, start_date, end_date, partition_column="partition_date") %}
  {% if relation is none %}
    {% do exceptions.raise_compiler_error("relation no definido en delete_partition_range") %}
  {% endif %}

  {% set target_relation = adapter.get_relation(
    database=relation.database,
    schema=relation.schema,
    identifier=relation.identifier
  ) %}

  {% if target_relation is none %}
    {% do log("La tabla no existe, no hay particiones que eliminar.", info=True) %}
    {% do return(None) %}
  {% endif %}

  {% call statement('delete_partition_range') %}
    delete from {{ target_relation }}
    where {{ partition_column }} between '{{ start_date }}' and '{{ end_date }}'
  {% endcall %}

  {% do log(
    "delete_partition_range ejecutado para "
    ~ target_relation ~ " entre "
    ~ start_date ~ " y " ~ end_date,
    info=True
  ) %}
{% endmacro %}

