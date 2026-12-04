-- Grain: 1 row per (game_id, store_id)

SELECT
    game_store_sk,
    game_id,
    store_id
FROM
    {{ ref('int_rawg__games_stores') }}