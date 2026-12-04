-- Grain 1 row per (game_id, genre_id)

SELECT
    game_genre_sk,
    game_id,
    genre_id
FROM
    {{ ref('int_rawg__games_genres') }}