-- Grain: 1 row per platform_id

SELECT
    platform_id,
    platform_name,
    platform_slug
FROM
    {{ ref('int_rawg__games_platforms') }}
QUALIFY
    ROW_NUMBER() OVER (
        PARTITION BY platform_id
        ORDER BY platform_name
    ) = 1