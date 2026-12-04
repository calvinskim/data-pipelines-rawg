-- Grain: 1 row per tag_id

SELECT
    tag_id,
    tag_name,
    tag_slug,
    tag_language,
    tag_image_background
FROM
    {{ ref('int_rawg__games_tags') }}
QUALIFY
    ROW_NUMBER() OVER (
        PARTITION BY tag_id
        ORDER BY tag_name
    ) = 1