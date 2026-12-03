-- Grain: 1 row per (game_id, genre_id)

WITH games AS (
    SELECT
        game_id,
        genres
    FROM
        {{ ref('stg_rawg__games') }}
    WHERE
        genres IS NOT NULL
),

unnested AS (
    SELECT
        game_id,
        UNNEST(genres) AS genre
    FROM
        games
),

deduplicated AS (
    SELECT
        game_id,
        CAST(genre.id AS BIGINT) AS genre_id,
        genre.name AS genre_name,
        genre.slug AS genre_slug
    FROM
        unnested
    WHERE
        genre.id IS NOT NULL
    GROUP BY
        1, 2, 3, 4
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['game_id', 'genre_id']) }} AS game_genre_sk,
    game_id,
    genre_id,
    genre_name,
    genre_slug
FROM
    deduplicated