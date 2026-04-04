-- queries/analytical_queries.sql

-- OpenDota Pipeline —– Analytical Queries
-- Run against: localhost:5433 / opendota_db
-- Primary analytical tables: public_marts.fct_match_heroes
-- Connect: pqsl -U opendota -d opendota_db -h localhost -p 5433

-- 1. Hero winrate leaderboard (minimum 20 games for statistical significance)
SELECT
    hero_name,
    primary_attr,
    primary_role,
    COUNT(*) AS appearances,
    ROUND(AVG(is_winner::int) * 100, 1) AS winrate_pct
FROM public_marts.fct_match_heroes
GROUP BY hero_name, primary_attr, primary_role
    HAVING COUNT(*) >= 20
ORDER BY winrate_pct DESC
LIMIT 20;

-- 2. Hero winrate by patch - tracks meta shift over time\
SELECT
    patch,
    hero_name,
    COUNT(*) AS appearances,
    ROUND(AVG(is_winner::int) * 100, 1) AS winrate_pct
FROM public_marts.fct_match_heroes
GROUP BY patch, hero_name
HAVING COUNT(*) >= 15
ORDER BY patch DESC, winrate_pct DESC;

-- 3. heroes that dominate short games (< 30 minute games)
-- serves as a good indicator to strong early game heroes
SELECT
    hero_name,
    primary_role,
    COUNT(*) AS appearances,
    ROUND(AVG(is_winner::int) * 100, 1) AS winrate_pct,
    ROUND(AVG(duration_minutes), 1) AS avg_game_duration
FROM public_marts.fct_match_heroes
WHERE duration_minutes < 30
GROUP BY hero_name, primary_role
    HAVING COUNT(*) >= 10
ORDER BY winrate_pct DESC
LIMIT 15;

-- 4. Hero winrate by MMR bracket
SELECT
    hero_name
    CASE
        WHEN avg_mmr < 770 THEN '1 - HERALD'
        WHEN avg_mmr < 1540 THEN '2 - GUARDIAN'
        WHEN avg_mmr < 2310 THEN '3 - CRUSADER'
        WHEN avg_mmr < 3080 THEN '4 - ARCHON'
        WHEN avg_mmr < 3850 THEN '5 - LEGEND'
        WHEN avg_mmr < 4620 THEN '6 - ANCIENT'
        WHEN avg_mmr < 5420 THEN '7 - DIVINE'
        ELSE '8 - IMMORTAL'
    END AS mmr_bracket,
    COUNT(*) AS appearances,
    ROUND(AVG(is_winner::int) * 100, 1) AS winrate_pct
FROM public_marts.fct_match_heroes
WHERE avg_mmr IS NOT NULL
GROUP BY hero_name, mmr_bracket
    HAVING COUNT(*) >= 10
ORDER BY hero_name, mmr_bracket;

-- 5. Most picked heroes (pick rate)
-- HIGH pick rate + LOW winrate = overrated
-- HIGH pick rate + HIGH winrate = strong
SELECT
    hero_name,
    primary_attr,
    primary_role,
    COUNT(*) AS total_picks,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 3) AS pick_rate_pct,
    ROUND(AVG(is_winner::int) * 100, 1) AS winrate_pct
FROM public_marts.fct_match_heroes
GROUP BY hero_name, primary_attr, primary_role
ORDER BY total_picks DESC
LIMIT 20;

-- 6. Winrate by hero role
SELECT
    primary_role,
    COUNT(*) AS total_appearances,
    COUNT(DISTINCT hero_name) AS unique_heroes,
    ROUND(AVG(is_winner::int) * 100, 1) AS avg_winrate_pct
FROM public_marts.fct_match_heroes
GROUP BY primary_role
ORDER BY avg_winrate_pct DESC;

-- 7. Distribution of match durations
SELECT
    CASE
        WHEN duration_minutes < 20 THEN '< 20 min'
        WHEN duration_minutes < 30 THEN '20-30 min'
        WHEN duration_minutes < 40 THEN '30-40 min'
        WHEN duration_minutes < 50 THEN '40-50 min'
        ELSE '> 50 min'
    END AS duration_bucket,
    COUNT(*) AS match_count,
    ROUND(AVG(avg_mmr)) AS avg_mmr
FROM public_marts.fct_matches
GROUP BY duration_bucket
ORDER BY duration_bucket;

-- 8. Pipeline health check - data freshness and volume
-- Run this to verify if the pipeline is loading data correctly
SELECT
    'raw.matches' AS table_name,
    COUNT(*) AS row_count,
    MAX(ingested_at) AS last_ingested_at,
    NOW() - MAX(ingested_at) AS data_age
FROM raw.matches

UNION ALL

SELECT
    'raw.matches',
    COUNT(*)
    MAX(ingested_at),
    NOW() - MAX(ingested_at)
FROM raw.heroes

UNION ALL

SELECT
    'pipeline_state (watermark)',
    value,
    updated_at,
    NOW() - updated_at
FROM public.pipeline_state
WHERE key = 'last_match_id';