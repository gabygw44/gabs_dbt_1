{% macro json_fields_from_paths(src, mapping) -%}
  {%- for alias, path in mapping.items() -%}
  JSON_VALUE({{ src }}, 'lax {{ path }}' RETURNING VARCHAR) AS {{ alias }}{% if not loop.last %},{% endif %}
  {%- endfor -%}
{%- endmacro %}