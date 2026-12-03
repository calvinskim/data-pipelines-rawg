# RAWG Video Games Data Pipeline (`data-pipelines-rawg`)

An end-to-end local **ELT data & analytics engineering pipeline** that ingests video game data from the [RAWG Video Games Database API](https://rawg.io/apidocs), lands raw Hive-partitioned Bronze data on disk, and transforms it using **DuckDB** and **dbt-core** into a **Medallion + Kimball dimensional model** (facts, dimensions, bridge tables, and SCD Type 2 snapshots).

---

## Architecture

```mermaid
flowchart LR
    API["RAWG REST API (/api/games)"] -->|"Python (rawg_ingest)<br/>Retries, Backoff, Monthly Chunks"| Bronze["Bronze Layer<br/>data/bronze/games/<br/>Hive-Partitioned JSON"]
    Bronze -->|"dbt-duckdb<br/>read_json_auto"| Staging["Silver: Staging (Table)<br/>stg_rawg__games<br/>Typed & Deduplicated"]
    Staging -->|"DuckDB UNNEST()"| Inter["Silver: Intermediate (Views)<br/>genres, platforms, stores, tags<br/>Surrogate Keys & FK Tests"]
    Inter -->|"dbt-core"| Gold["Gold Layer (Tables)<br/>Kimball Star Schema<br/>Facts, Dims, Bridges, SCD2"]
```

### Medallion + Kimball Layer Design
* **Bronze (`data/bronze/games/`):** Immutable raw JSON payloads from RAWG stamped with `_ingested_at` (UTC) and organized in Hive-style partitions (`ingestion_date=YYYY-MM-DD/window=.../page_XXXX.json`).
* **Silver (`ducklake/models/staging` & `intermediate`, schema `silver`):**
  * **Staging (`stg_rawg__games`, materialized as `table`):** Parses raw Bronze JSON files once via DuckDB's `read_json_auto` (`hive_partitioning=true`, `union_by_name=true`), casts types safely, flattens scalar structs (`esrb_rating`), and deduplicates to 1 row per `game_id`.
  * **Intermediate (`int_rawg__games_*`, materialized as `view`s):** Lightweight SQL views that unnest RAWG's nested arrays (`genres`, `platforms`, `stores`, `tags`) with `GROUP BY` deduplication and MD5 surrogate keys (`dbt_utils.generate_surrogate_key`).
* **Gold (`ducklake/models/marts` & `snapshots`, schema `gold`):** Kimball-style star schema (`dim_*`, `fct_*`, many-to-many `bridge_*` tables, and `dbt snapshots` for SCD Type 2 historical tracking) validated with automated dbt data quality tests.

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
│   │   └── generate_schema_name.sql     # Custom schema naming override (clean silver/gold schemas)
│   ├── models/
│   │   ├── staging/rawg/
│   │   │   ├── _rawg__sources.yml       # External JSON source (read_json_auto + hive_partitioning)
│   │   │   ├── _rawg__models.yml        # Primary key & not_null tests
│   │   │   └── stg_rawg__games.sql      # Deduplicated 1-row-per-game Silver staging table
│   │   └── intermediate/rawg/
│   │       ├── _int_rawg__models.yml    # Surrogate key uniqueness & FK relationship tests
│   │       ├── int_rawg__games_genres.sql
│   │       ├── int_rawg__games_platforms.sql
│   │       ├── int_rawg__games_stores.sql
│   │       └── int_rawg__games_tags.sql
│   ├── snapshots/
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
* **Half-Open Monthly Chunking (`[start, end)`):** Splits long release-date backfills into monthly windows automatically (handling leap years and staying well under API deep-pagination ceilings).
* **Two Sync Modes:**
  * `backfill` — Historical extraction filtered by release date (`dates=`).
  * `incremental` — Ongoing extraction filtered by last-modified timestamp (`updated=`) with a configurable lookback window (`--lookback-days`) to support downstream **SCD Type 2** tracking.
* **Atomic Writes & Checkpointing:** Writes to `.json.tmp` before atomic replacement (`.replace()`), skips already-downloaded pages on resume, and writes a `_SUCCESS` marker only when a window finishes completely.
* **Secret-Safe Error Handling:** Raises sanitized HTTP error messages so `RAWG_API_KEY` is never leaked into logs.

### Silver Transformations (`ducklake`)
* **External JSON Ingestion Boundary:** `stg_rawg__games` reads Hive-partitioned Bronze JSON via `dbt-duckdb`'s `external_location` (`union_by_name=true` for schema-drift safety) and materializes as a columnar DuckDB `table` so raw JSON parsing and `QUALIFY ROW_NUMBER()` deduplication happen once per build.
* **Single-Source Rule:** Only staging queries `{{ source('rawg', 'games') }}`; all intermediate unnesting views `{{ ref('stg_rawg__games') }}` so they automatically inherit upstream deduplication.
* **Tested Data Quality:** 25 automated dbt tests verify primary/surrogate key uniqueness, non-null constraints, and foreign-key referential integrity (`relationships`) across all Silver models.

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

### Silver & Gold Transformations (`dbt`)

```powershell
cd ducklake
dbt deps          # Install dbt_utils (one-time)
dbt debug         # Verify DuckDB connection
dbt build         # Build models and run all data quality tests
dbt docs generate
dbt docs serve    # Explore interactive lineage DAG
```

---

## Project Roadmap

- [x] **Milestone 1:** Repo setup, `.gitignore`, secrets hygiene, and `dbt-duckdb` profile configuration
- [x] **Milestone 2:** Modular Bronze ingestion CLI (`rawg_ingest`) with retries, monthly chunking, checkpointing, and incremental mode
- [x] **Milestone 3:** Silver layer in dbt (`sources.yml`, `stg_rawg__games`, unnested intermediate models for genres/platforms/stores/tags, 25 automated data tests)
- [ ] **Milestone 4:** Gold Kimball star schema (`dim_*`, `fct_*`, `bridge_*`), SCD Type 2 `dbt snapshots`, and analytical mart tests
- [ ] **Milestone 5:** Workflow orchestration (Dagster / Prefect) and CI checks

---

## Attribution

Game metadata is provided by [RAWG](https://rawg.io/).
