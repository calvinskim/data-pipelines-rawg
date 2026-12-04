-- Grain: 1 row per (genre_id, release_year)
-- Purpose: Aggregated reporting mart answering genre trends, ratings, and playtime by release year

WITH game_genre_facts AS (
    SELECT
        gen.genre_id,
        gen.genre_name,
        EXTRACT(YEAR FROM g.release_date) AS release_year,
        gg.game_id,
        gg.rating,
        gg.ratings_count,
        gg.metacritic_score,
        gg.avg_playtime_hours,
        gg.added_count
    FROM
        {{ ref('fct_game_metrics') }} AS gg
    INNER JOIN
        {{ ref('dim_games') }} as g
        ON gg.game_id = g.game_id
    INNER JOIN
        {{ ref('bridge_game_genres') }} as bgg
        ON bgg.game_id = gg.game_id
    INNER JOIN
        {{ ref('dim_genres') }} as gen
        ON bgg.genre_id = gen.genre_id
    WHERE
        g.release_date IS NOT NULL
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['genre_id', 'release_year']) }} AS genre_year_sk,
    genre_id,
    genre_name,
    CAST(release_year AS INT) AS release_year,
    COUNT(DISTINCT game_id) AS game_count,
    -- Ignore 0.0 ratings (RAWG uses 0.0 for unrated games)
    ROUND(AVG(IF(rating > 0, rating, NULL)), 2) AS avg_user_rating,
    ROUND(AVG(metacritic_score), 1) AS avg_metacritic_score,
    ROUND(AVG(IF(avg_playtime_hours > 0, avg_playtime_hours, NULL)), 2) AS avg_playtime_hours,
    SUM(ratings_count) AS total_ratings_count,
    SUM(added_count) AS total_added_count
FROM
    game_genre_facts
GROUP BY
    genre_id,
    genre_name,
    release_year