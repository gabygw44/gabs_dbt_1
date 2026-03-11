{% test actual_partition_count_threshold(model, schema_table, min_threshold, max_threshold, exclude_days=none) %}
WITH current_partition AS (
    SELECT COUNT(*) AS current_count
    FROM "AwsDataCatalog".{{ schema_table }}
    WHERE partition_date = '{{ var("dbt_execution_date") }}'
)
SELECT *
FROM current_partition
-- error si la cantidad de registros no está dentro de un threshold
WHERE current_partition.current_count NOT BETWEEN {{ min_threshold }} AND {{ max_threshold }}
{% if exclude_days is not none %}
    AND day_of_week(DATE '{{ var("dbt_execution_date") }}') NOT IN ({{ exclude_days | map('int') | join(', ') }})
{% endif %}
{% endtest %}