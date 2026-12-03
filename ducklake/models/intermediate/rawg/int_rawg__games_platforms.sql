-- Grain: 1 row per (game_id, platform_id)

WITH games AS (
    SELECT
        game_id,
        platforms
    FROM
        {{ ref('stg_rawg__games') }}
    WHERE
        platforms IS NOT NULL
),

unnested AS (
    SELECT
        game_id,
        UNNEST(platforms) AS platform_entry
    FROM
        games
),

deduplicated AS (
    SELECT
        game_id,
        CAST(platform_entry.platform.id AS BIGINT) AS platform_id,
        platform_entry.platform.name AS platform_name,
        platform_entry.platform.slug AS platform_slug
    FROM
        unnested
    WHERE
        platform_entry.platform.id IS NOT NULL
    GROUP BY
        1, 2, 3, 4
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['game_id', 'platform_id']) }} AS game_platform_sk,
    game_id,
    platform_id,
    platform_name,
    platform_slug
FROM
    deduplicated