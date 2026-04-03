-- dbt/models/staging/stg_match_heroes.sql

WITH matches AS (
    SELECT *
    FROM {{ ref('stg_matches') }}
),

radiant_heroes AS (
    SELECT
        match_id,
        match_date,
        patch,
        avg_mmr,
        duration_minutes,
        is_radiant_win,
        unnest(radiant_team) AS hero_id,
        'radiant' AS team
    FROM matches
    WHERE cardinality(radiant_team) > 0 -- ??
),

dire_heroes AS (
    SELECT
        match_id,
        match_date,
        patch,
        avg_mmr,
        duration_minutes,
        is_radiant_win,
        unnest(dire_team) AS hero_id,
        'dire' AS team
    FROM matches
    WHERE cardinality(dire_team) > 0
),

combined AS (
    SELECT * FROM radiant_heroes
    UNION ALL
    SELECT * FROM dire_heroes

),

final AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['match_id', 'hero_id', 'team']) }} AS match_hero_id,
        match_id,
        hero_id,
        team,
        match_date,
        patch,
        avg_mmr,
        duration_minutes,
        CASE
            WHEN team = 'radiant' AND is_radiant_win THEN true
            WHEN team = 'dire' AND NOT is_radiant_win THEN true
            ELSE false
        END AS is_winner
    FROM combined
    WHERE hero_id != 0 -- filter api placeholder values
)

SELECT * FROM final