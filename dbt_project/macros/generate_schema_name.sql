{% macro generate_schema_name(custom_schema_name, node) -%}

    {%- if custom_schema_name is none -%}

        {{ target.schema }}

    {%- elif target.name == 'offline'
          and target.schema | upper == 'STAGING'
          and custom_schema_name | trim | upper in ['INTEGRATION', 'CORE', 'MARTS'] -%}

        {{ custom_schema_name | trim | upper }}

    {%- else -%}

        {{ target.schema }}_{{ custom_schema_name | trim }}

    {%- endif -%}

{%- endmacro %}
