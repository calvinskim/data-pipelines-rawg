-- Grain: 1 row per store_id

SELECT
    store_id,
    store_name,
    store_slug
FROM
    {{ ref('int_rawg__games_stores') }}
QUALIFY
    ROW_NUMBER() OVER (
        PARTITION BY store_id
        ORDER BY store_name
    ) = 1