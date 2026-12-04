# RAWG Video Games Data Pipeline (`data-pipelines-rawg`)

An end-to-end local **ELT data and analytics engineering pipeline** that ingests video game data from the [RAWG Video Games Database API](https://rawg.io/apidocs), lands raw Hive-partitioned Bronze data on disk, and transforms it using **DuckDB** and **dbt-core** into a **Medallion + Kimball dimensional model** (facts, conformed dimensions, bridge tables, reporting marts, and SCD Type 2 snapshots).

---

## Architecture

```mermaid
flowchart LR
    API["RAWG REST API (/api/games)"] -->|"Python (rawg_ingest)<br/>Retries, Backoff, Monthly Chunks"| Bronze["Bronze Layer<br/>data/bronze/games/<br/>Hive-Partitioned JSON"]
    Bronze -->|"dbt-duckdb<br/>read_json_auto"| Staging["Silver: Staging (Table)<br/>stg_rawg__games<br/>Typed & Deduplicated"]
    Staging -->|"DuckDB UNNEST()"| Inter["Silver: Intermediate (Views)<br/>genres, platforms, stores, tags<br/>Surrogate Keys & FK Tests"]
    Staging --> Core["Gold: Core Kimball (Tables)<br/>dim_games, fct_game_metrics<br/>dims & bridges"]
    Inter --> Core
    Core --> Report["Gold: Reporting Marts (Tables)<br/>rpt_genre_yearly_performance"]
    Core --> Snap["Snapshots (SCD Type 2)<br/>snapshots.snap_rawg__games"]
```

### Medallion + Kimball Layer Design
* **Bronze (`data/bronze/games/`):** Immutable raw JSON payloads from RAWG stamped with `_ingested_at` (UTC) and organized in Hive-style partitions (`ingestion_date=YYYY-MM-DD/window=.../page_XXXX.json`).
* **Silver (`ducklake/models/staging` & `intermediate`, schema `silver`):**
  * **Staging (`stg_rawg__games`, materialized as `table`):** Parses raw Bronze JSON files once via DuckDB's `read_json_auto` (`hive_partitioning=true`, `union_by_name=true`), casts types safely, flattens scalar structs (`esrb_rating`), and deduplicates to 1 row per `game_id`.
  * **Intermediate (`int_rawg__games_*`, materialized as `view`s):** Lightweight SQL views that unnest RAWG's nested arrays (`genres`, `platforms`, `stores`, `tags`) with `GROUP BY` deduplication and MD5 surrogate keys (`dbt_utils.generate_surrogate_key`).
* **Gold (`ducklake/models/marts`, schema `gold`):**
  * **Core Kimball Star Schema (`marts/core/`):** Conformed dimensions (`dim_games`, `dim_genres`, `dim_platforms`, `dim_stores`, `dim_tags`), many-to-many skinny bridge tables (`bridge_game_*`), and quantitative fact table (`fct_game_metrics`), materialized as tables.
  * **Reporting Layer (`marts/reporting/`):** Pre-aggregated analytical mart (`rpt_genre_yearly_performance`) built on top of the star schema.
* **Snapshots (`ducklake/snapshots`, schema `snapshots`):** YAML-configured dbt snapshot (`snap_rawg__games`) maintaining SCD Type 2 history (`dbt_valid_from`, `dbt_valid_to`) on `dim_games` via `source_updated_at`.

---

## Tech Stack

| Layer | Tool |
| :--- | :--- |
| **Extract & Load** | Python (`requests`, `urllib3`, `python-dotenv`) |
| **Local Lakehouse / Engine** | DuckDB (`duckdb`) |
| **Transformation & Testing** | dbt Core (`dbt-core`, `dbt-duckdb`, `dbt_utils`) |
| **Data Source** | [RAWG Video Games Database API](https://rawg.io/) |

---

## Project Structure

```text
data-pipelines-rawg/
├── data/                                # Git-ignored local Bronze storage (Hive-partitioned JSON)
│   └── bronze/games/
│       └── ingestion_date=YYYY-MM-DD/
│           └── window=<slice>/
│               ├── page_0001.json
│               └── _SUCCESS
├── ducklake/                            # dbt-core + dbt-duckdb project
│   ├── dbt_project.yml                  # Layer materialization & schema routing (silver / gold)
│   ├── packages.yml                     # dbt-labs/dbt_utils
│   ├── macros/
│   │   └── generate_schema_name.sql     # Custom schema naming override (clean silver/gold/snapshots)
│   ├── models/
│   │   ├── staging/rawg/
│   │   │   ├── _rawg__sources.yml       # External JSON source (read_json_auto + hive_partitioning)
│   │   │   ├── _rawg__models.yml        # Primary key & not_null tests
│   │   │   └── stg_rawg__games.sql      # Deduplicated 1-row-per-game Silver staging table
│   │   ├── intermediate/rawg/
│   │   │   ├── _int_rawg__models.yml    # Surrogate key uniqueness & FK relationship tests
│   │   │   ├── int_rawg__games_genres.sql
│   │   │   ├── int_rawg__games_platforms.sql
│   │   │   ├── int_rawg__games_stores.sql
│   │   │   └── int_rawg__games_tags.sql
│   │   └── marts/
│   │       ├── core/
│   │       │   ├── _core__models.yml    # Star-schema PK, not_null & FK integrity tests
│   │       │   ├── dim_games.sql
│   │       │   ├── dim_genres.sql
│   │       │   ├── dim_platforms.sql
│   │       │   ├── dim_stores.sql
│   │       │   ├── dim_tags.sql
│   │       │   ├── bridge_game_genres.sql
│   │       │   ├── bridge_game_platforms.sql
│   │       │   ├── bridge_game_stores.sql
│   │       │   ├── bridge_game_tags.sql
│   │       │   └── fct_game_metrics.sql
│   │       └── reporting/
│   │           ├── _reporting__models.yml
│   │           └── rpt_genre_yearly_performance.sql
│   ├── snapshots/
│   │   └── snap_rawg__games.yml         # SCD Type 2 snapshot tracked on source_updated_at
│   ├── seeds/
│   └── tests/
├── ingestion/
│   └── rawg_ingest/
│       ├── __init__.py                  # Package entrypoint exporting ingest_games
│       ├── client.py                    # Modular RAWG API client, retry/backoff, atomic Bronze writer
│       └── run.py                       # CLI supporting chunked backfill & incremental syncs
├── .env                                 # Local secrets (git-ignored)
├── .gitignore
├── pyproject.toml                       # Editable package & dependency definition
└── README.md
```

---

## Design Highlights

### Bronze Ingestion (`rawg_ingest`)
* **Resilient HTTP Session:** Uses `requests.Session` with `urllib3.Retry` exponential backoff for HTTP `429` (rate limit) and `5xx` responses, plus configurable polite pacing (`--delay`).
* **Half-Open Monthly Chunking (`[start, end)`):** Splits long release-date backfills into monthly windows automatically, handling leap years and staying well under API deep-pagination ceilings.
* **Two Sync Modes:**
  * `backfill`: Historical extraction filtered by release date (`dates=`).
  * `incremental`: Ongoing extraction filtered by last-modified timestamp (`updated=`) with a configurable lookback window (`--lookback-days`) to support downstream **SCD Type 2** tracking.
* **Atomic Writes & Checkpointing:** Writes to `.json.tmp` before atomic replacement (`.replace()`), skips already-downloaded pages on resume, and writes a `_SUCCESS` marker only when a window finishes completely.
* **Secret-Safe Error Handling:** Raises sanitized HTTP error messages so `RAWG_API_KEY` is never leaked into logs.

### Silver & Gold Modeling (`ducklake`)
* **External JSON Ingestion Boundary:** `stg_rawg__games` reads Hive-partitioned Bronze JSON via `dbt-duckdb`'s `external_location` (`union_by_name=true` for schema-drift safety) and materializes as a columnar DuckDB `table` so raw JSON parsing and `QUALIFY ROW_NUMBER()` deduplication happen once per build.
* **Single-Source Rule:** Only staging queries `{{ source('rawg', 'games') }}`; downstream models `{{ ref() }}` upstream views and tables to inherit deduplication cleanly.
* **Kimball Star Schema + SCD Type 2:** Separates descriptive attributes (`dim_*`), quantitative metrics (`fct_game_metrics`), skinny many-to-many bridges (`bridge_game_*`), reporting rollups (`rpt_*`), and historical attribute tracking (`snapshots.snap_rawg__games`).
* **Automated Data Quality:** **71 dbt data tests** verify primary/surrogate key uniqueness, non-null constraints, and full star-schema referential integrity (`relationships`) across Silver and Gold (`PASS=88` total nodes per `dbt build`).

---

## Getting Started

### 1. Prerequisites
* Python `>= 3.11`
* A free API key from [RAWG](https://rawg.io/apidocs)

### 2. Environment Setup (Windows PowerShell)

```powershell
# Create and activate virtual environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# Install package and dependencies in editable mode
pip install -e .
```

Create a `.env` file in the repository root:

```dotenv
RAWG_API_KEY=your_rawg_api_key_here
```

### 3. Configure dbt Profile
Ensure `~/.dbt/profiles.yml` contains a `ducklake` profile pointing to your local DuckDB database files (keep `dev` and `prod` pointed at separate files):

```yaml
ducklake:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: C:/path/to/data-pipelines-rawg/ducklake/rawg_dev.duckdb
      threads: 1
    prod:
      type: duckdb
      path: C:/path/to/data-pipelines-rawg/ducklake/rawg_prod.duckdb
      threads: 4
```

---

## Running the Pipeline

### Bronze Ingestion (`rawg_ingest`)

```powershell
# Historical backfill (half-open [start, end): pulls Jan & Feb 2024, capped at 2 pages/month)
python -m rawg_ingest.run --mode backfill --start 2024-01-01 --end 2024-03-01 --max-pages 2

# Full untruncated backfill for a window (pass --max-pages 0 for unlimited)
python -m rawg_ingest.run --mode backfill --start 2024-01-01 --end 2024-02-01 --max-pages 0

# Daily incremental sync (games updated in the last 2 days)
python -m rawg_ingest.run --mode incremental --lookback-days 2 --max-pages 5
```

### Silver, Gold & Snapshot Transformations (`dbt`)

```powershell
cd ducklake
dbt deps          # Install dbt_utils (one-time)
dbt debug         # Verify DuckDB connection
dbt build         # Build models, update SCD2 snapshots, and run all 71 data quality tests
dbt docs generate
dbt docs serve    # Explore interactive lineage DAG
```

---

## Project Roadmap

- [x] **Milestone 1:** Repo setup, `.gitignore`, secrets hygiene, and `dbt-duckdb` profile configuration
- [x] **Milestone 2:** Modular Bronze ingestion CLI (`rawg_ingest`) with retries, monthly chunking, checkpointing, and incremental mode
- [x] **Milestone 3:** Silver layer in dbt (`sources.yml`, `stg_rawg__games`, unnested intermediate models for genres/platforms/stores/tags)
- [x] **Milestone 4:** Gold Kimball star schema (`dim_*`, `fct_*`, `bridge_*`), reporting mart (`rpt_genre_yearly_performance`), SCD Type 2 `dbt snapshots`, and 71 automated data quality tests
- [ ] **Milestone 5:** Workflow orchestration (Dagster / Prefect) and CI checks

---

## Attribution

Game metadata is provided by [RAWG](https://rawg.io/).
