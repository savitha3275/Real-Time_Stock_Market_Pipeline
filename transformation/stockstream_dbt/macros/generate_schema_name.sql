-- ############################################################################
-- FILE: transformation/stockstream/macros/generate_schema_name.sql
--
-- PURPOSE:
--   Overrides dbt's default schema naming behavior.
--   By default dbt appends the custom schema to the target schema:
--     target_schema + custom_schema = STAGING_STAGING (wrong)
--   This macro makes dbt use the custom schema name directly:
--     custom_schema = STAGING (correct)
-- ############################################################################

{% macro generate_schema_name(custom_schema_name, node) -%}

    {%- set default_schema = target.schema -%}

    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}

{%- endmacro %}