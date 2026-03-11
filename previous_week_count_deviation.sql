{% test previous_week_count_deviation(model, schema_table, percentage) %}
WITH current_partition AS (
    SELECT COUNT(*) AS current_count
    FROM "AwsDataCatalog".{{ schema_table }}
    WHERE partition_date = '{{ var("dbt_execution_date") }}'
),
previous_week_partition AS (
    SELECT COUNT(*) AS previous_count
    FROM "AwsDataCatalog".{{ schema_table }}
    WHERE partition_date = (
        SELECT MAX(partition_date)
        -- particion de la semana anterior
        FROM "AwsDataCatalog".{{ schema_table }}
        WHERE date(partition_date) <= date('{{ var("dbt_execution_date") }}' - interval '1 week')
    )
)
SELECT *
FROM current_partition, previous_week_partition
-- error si la cantidad de registros ha variado más de X% respecto de la particion de la semana anterior
WHERE current_partition.current_count NOT BETWEEN
      previous_week_partition.previous_count * (1.00 - ({{ percentage }} / 100.00))
      AND previous_week_partition.previous_count * (1.00 + ({{ percentage }} / 100.00))
{% endtest %}