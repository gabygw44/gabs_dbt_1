{%- macro source_partitions(source_name, table_name) -%}
    {%- set modified_source = source(source_name, table_name) -%}
    {%- set source_str = modified_source | string -%}
    {%- set length = source_str | length -%}
     {%- if length > 0 -%}
        {%- set modified_source_without_last_char = source_str[:length - 1] -%}
    {%- else -%}
        {%- set modified_source_without_last_char = source_str -%}
    {%- endif -%}
     {{ modified_source_without_last_char }}$partitions"
{%- endmacro -%}
