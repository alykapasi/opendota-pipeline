-- dbt/models/staging/stg_matches.sql

WITH source AS (
    SELECT *
    FROM {{ source('raw', 'matches') }}
),

final AS (
    SELECT
        match_id,
        start_time,
        start_time::date AS match_date,
        ROUND(duration / 60.0, 1) AS duration_minutes,
        radiant_win AS is_radiant_win,
        game_mode,
        patch,
        avg_mmr,
        lobby_type,
        radiant_team,
        dire_team,
        ingested_at
    FROM source
    WHERE radiant_win IS NOT NULL -- filter incomplete matches (ongoing)
)

SELECT * FROM final