-- dbt/models/marts/fct_matches.sql

SELECT
    match_id,
    match_date,
    duration_minutes,
    is_radiant_win,
    game_mode,
    patch,
    avg_mmr,
    lobby_type,
    cardinality(radiant_team) + cardinality(dire_team) AS total_heroes_picked,
    ingested_at
FROM
    {{ ref('stg_matches') }}