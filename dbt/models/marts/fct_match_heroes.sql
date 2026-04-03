-- dbt/models/marts/fct_match_heroes.sql

SELECT
    mh.match_hero_id,
    mh.match_id,
    mh.hero_id,
    mh.team,
    mh.match_date,
    mh.patch,
    mh.avg_mmr,
    mh.duration_minutes,
    mh.is_winner,
    h.localized_name AS hero_name,
    h.primary_attr,
    h.primary_role,
    h.attack_type
FROM
    {{ ref('stg_match_heroes') }} mh
LEFT JOIN {{ ref('dim_heroes') }} h
    ON mh.hero_id = h.hero_id
