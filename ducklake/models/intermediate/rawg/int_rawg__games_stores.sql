-- Grain: 1 row per (game_id, store_id)

WITH games AS (
    SELECT
        game_id,
        stores
    FROM
        {{ ref('stg_rawg__games') }}
    WHERE
        stores IS NOT NULL
),

unnested AS (
    SELECT
        game_id,
        UNNEST(stores) AS store_entry
    FROM
        games
),

deduplicated AS (
    SELECT
        game_id,
        CAST(store_entry.store.id AS BIGINT) AS store_id,
        store_entry.store.name AS store_name,
        store_entry.store.slug AS store_slug
    FROM
        unnested
    WHERE
        store_entry.store.id IS NOT NULL
    GROUP BY
        1, 2, 3, 4
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['game_id', 'store_id']) }} AS game_store_sk,
    game_id,
    store_id,
    store_name,
    store_slug
FROM
    deduplicated