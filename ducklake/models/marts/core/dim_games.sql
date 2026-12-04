-- Grain: 1 row per game_id (descriptive attributes for slicing/filtering)

SELECT
    game_id,
    game_name,
    game_slug,
    release_date,
    is_tba,
    COALESCE(esrb_rating_name, 'Not Rated') as esrb_rating_name,
    background_image_url,
    source_updated_at,
    ingested_at
FROM
    {{ ref('stg_rawg__games') }}