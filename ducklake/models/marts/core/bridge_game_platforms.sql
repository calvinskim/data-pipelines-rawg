-- Grain: 1 row per (game_id, platform_id)

SELECT
    game_platform_sk,
    game_id,
    platform_id
FROM
    {{ ref('int_rawg__games_platforms') }}