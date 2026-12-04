-- Grain: 1 row per game_id (quantitative metrics)

SELECT
    game_id,
    rating,
    rating_top,
    ratings_count,
    reviews_count,
    reviews_text_count,
    added_count,
    metacritic_score,
    avg_playtime_hours,
    suggestions_count,
    ingested_at
FROM
    {{ ref('stg_rawg__games') }}