-- Grain: 1 row per genre_id

SELECT
    genre_id,
    genre_name,
    genre_slug
FROM
    {{ ref('int_rawg__games_genres') }}
QUALIFY
    ROW_NUMBER() OVER (
        PARTITION BY genre_id
        ORDER BY genre_name
    ) = 1