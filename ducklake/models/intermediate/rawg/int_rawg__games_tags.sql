-- Grain: 1 row per (game_id, tag_id)

WITH games AS (
    SELECT
        game_id,
        tags
    FROM
        {{ ref('stg_rawg__games') }}
    WHERE
        tags IS NOT NULL
),

unnested AS (
    SELECT
        game_id,
        UNNEST(tags) AS tag
    FROM
        games
),

deduplicated AS (
    SELECT
        game_id,
        CAST(tag.id AS BIGINT) AS tag_id,
        tag.name AS tag_name,
        tag.slug AS tag_slug,
        tag.language AS tag_language,
        tag.games_count AS tag_games_count,
        tag.image_background AS tag_image_background
    FROM
        unnested
    WHERE
        tag.id IS NOT NULL
    GROUP BY
        1, 2, 3, 4, 5, 6, 7
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['game_id', 'tag_id']) }} AS game_tag_sk,
    game_id,
    tag_id,
    tag_name,
    tag_slug,
    tag_language,
    tag_games_count,
    tag_image_background
FROM
    deduplicated