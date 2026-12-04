-- Grain: 1 row per (game_id, tag_id)

SELECT
    game_tag_sk,
    game_id,
    tag_id
FROM
    {{ ref('int_rawg__games_tags') }}