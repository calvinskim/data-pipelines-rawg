-- Grain: 1 row per unique game (latest ingested versio from Bronze)

WITH source AS (
    SELECT *
    FROM
        {{ source('rawg', 'games') }}
),

deduplicated AS (
    SELECT *
    FROM
        source
    QUALIFY
        ROW_NUMBER() OVER (
            PARTITION BY id
            ORDER BY TRY_CAST(_ingested_at AS TIMESTAMPTZ) DESC
        ) = 1
),

renamed AS (
    SELECT
        -- Primary key
        CAST(id as bigint) AS game_id,

        --Descriptive attributes
        name AS game_name,
        slug AS game_slug,
        TRY_CAST(released AS DATE) AS release_date,
        COALESCE(CAST(tba AS BOOLEAN), FALSE) AS is_tba,
        esrb_rating.name AS esrb_rating_name,
        background_image AS background_image_url,

        -- Metrics
        TRY_CAST(rating AS double) AS rating,
        TRY_CAST(rating_top AS integer) AS rating_top,
        TRY_CAST(ratings_count AS integer) AS ratings_count,
        TRY_CAST(reviews_count AS integer) AS reviews_count,
        TRY_CAST(reviews_text_count AS integer) AS reviews_text_count,
        TRY_CAST(added AS INTEGER) AS added_count,
        TRY_CAST(metacritic AS INTEGER) AS metacritic_score,
        TRY_CAST(playtime AS INTEGER) AS avg_playtime_hours,
        TRY_CAST(suggestions_count AS INTEGER) AS suggestions_count,

        -- Nested arrays kept here so intermediate models can ref() this deduplicated view
        genres,
        platforms,
        stores,
        tags,
        TRY_CAST(updated AS TIMESTAMP) AS source_updated_at,
        TRY_CAST(_ingested_at AS TIMESTAMPTZ) AS ingested_at,
        ingestion_date,
        "window" AS ingestion_window
    FROM
        deduplicated
)

SELECT *
FROM
    renamed