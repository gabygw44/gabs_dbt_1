{% macro athena__create_schema(relation) %}
  {# no-op: la DB debe existir previamente en el catálogo central #}
  {% do return(none) %}
{% endmacro %}