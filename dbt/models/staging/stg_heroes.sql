-- dbt/models/staging/stg_heroes.sql

WITH source AS (
    SELECT *
    FROM {{ source('raw', 'heroes') }}
),

deduped as (
    SELECT 
        *,
        row_number() OVER (PARTITION BY hero_id ORDER BY ingested_at DESC) as row_num
    FROM source
),

final AS (
    SELECT
        hero_id,
        name,
        localized_name,
        primary_attr,
        attack_type,
        roles,
        roles[1] AS primary_role,
        ingested_at
    FROM deduped
    WHERE row_num = 1
)

SELECT * FROM final
