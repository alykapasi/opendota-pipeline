-- dbt/models/marts/dim_heroes.sql

SELECT
    hero_id,
    name,
    localized_name,
    primary_attr,
    attack_type,
    roles,
    primary_role,
    ingested_at AS last_refreshed_at
FROM
    {{ ref('stg_heroes') }}