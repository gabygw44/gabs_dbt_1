{% macro from_max_partition_date(source_ref, max_date_limit=None) %}
  from {{ source_ref }}
  where partition_date = (
      select max(partition_date)
      from {{ source_ref }}
      {% if max_date_limit %}
      where partition_date <= '{{ max_date_limit }}'
      {% endif %}
  )
{% endmacro %}