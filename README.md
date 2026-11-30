# RAWG Video Games Data Pipeline (`data-pipelines-rawg`)

An end-to-end local **ELT data & analytics engineering pipeline** that ingests video game data from the [RAWG Video Games Database API](https://rawg.io/apidocs), lands raw Hive-partitioned Bronze data on disk, and transforms it using **DuckDB** and **dbt-core** into a **Medallion + Kimball dimensional model** (facts, dimensions, bridge tables, and SCD Type 2 snapshots).

---

## Architecture

```mermaid
flowchart LR
    API["RAWG REST API (/api/games)"] -->|"Python (rawg_ingest)<br/>Retries, Backoff, Monthly Chunks"| Bronze["Bronze Layer<br/>data/bronze/games/<br/>Hive-Partitioned JSON"]
    Bronze -->|"dbt-duckdb<br/>read_json_auto"| Silver["Silver Layer (Views)<br/>Staging & Intermediate<br/>Typed, Deduplicated, Unnested"]
    Silver -->|"dbt-core"| Gold["Gold Layer (Tables)<br/>Kimball Star Schema<br/>Facts, Dims, Bridges, SCD2"]
```

### Medallion + Kimball Layer Design
* **Bronze (`data/bronze/games/`):** Immutable raw JSON payloads from RAWG stamped with `_ingested_at` (UTC) and organized in Hive-style partitions (`ingestion_date=YYYY-MM-DD/window=.../page_XXXX.json`).
* **Silver (`ducklake/models/staging` & `intermediate`):** Lightweight SQL views that cast types, rename columns, deduplicate overlapping loads, and unnest RAWG's nested arrays (`genres`, `platforms`, `stores`, `tags`).
* **Gold (`ducklake/models/marts` & `snapshots`):** Kimball-style star schema (`dim_*`, `fct_*`, many-to-many `bridge_*` tables, and `dbt snapshots` for SCD Type 2 historical tracking) validated with automated dbt data quality tests.

---

## Tech Stack

| Layer | Tool |
| :--- | :--- |
| **Extract & Load** | Python (`requests`, `urllib3`, `python-dotenv`) |
| **Local Lakehouse / Engine** | DuckDB (`duckdb`) |
| **Transformation & Testing** | dbt Core (`dbt-core`, `dbt-duckdb`) |
| **Data Source** | [RAWG Video Games Database API](https://rawg.io/) |

---

## Project Structure

```text
data-pipelines-rawg/
├── data/                        # Git-ignored local Bronze storage (Hive-partitioned JSON)
│   └── bronze/games/
│       └── ingestion_date=YYYY-MM-DD/
│           └── window=<slice>/
│               ├── page_0001.json
│               └── _SUCCESS
├── ducklake/                    # dbt-core + dbt-duckdb project
│   ├── dbt_project.yml
│   ├── models/
│   ├── snapshots/
│   ├── macros/
│   ├── seeds/
│   └── tests/
├── ingestion/
│   └── rawg_ingest/
│       ├── __init__.py          # Package entrypoint exporting ingest_games
│       ├── client.py            # Modular RAWG API client, retry/backoff, atomic Bronze writer
│       └── run.py               # CLI supporting chunked backfill & incremental syncs
├── .env                         # Local secrets (git-ignored)
├── .gitignore
├── pyproject.toml               # Editable package & dependency definition
└── README.md
```

---

## Ingestion Design Highlights

The Python ingestion package (`rawg_ingest`) is structured as an orchestrator-ready module following production data engineering practices:
* **Resilient HTTP Session:** Uses `requests.Session` with `urllib3.Retry` exponential backoff for HTTP `429` (rate limit) and `5xx` responses, plus configurable polite pacing (`--delay`).
* **Half-Open Monthly Chunking (`[start, end)`):** Splits long release-date backfills into monthly windows automatically (handling leap years and staying well under API deep-pagination ceilings).
* **Two Sync Modes:**
  * `backfill` — Historical extraction filtered by release date (`dates=`).
  * `incremental` — Ongoing extraction filtered by last-modified timestamp (`updated=`) with a configurable lookback window (`--lookback-days`) to support downstream **SCD Type 2** tracking.
* **Atomic Writes & Checkpointing:** Writes to `.json.tmp` before atomic replacement (`.replace()`), skips already-downloaded pages on resume, and writes a `_SUCCESS` marker only when a window finishes completely.
* **Secret-Safe Error Handling:** Raises sanitized HTTP error messages so `RAWG_API_KEY` is never leaked into logs.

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
dbt debug
dbt build
dbt docs generate
dbt docs serve
```

---

## Project Roadmap

- [x] **Milestone 1:** Repo setup, `.gitignore`, secrets hygiene, and `dbt-duckdb` profile configuration
- [x] **Milestone 2:** Modular Bronze ingestion CLI (`rawg_ingest`) with retries, monthly chunking, checkpointing, and incremental mode
- [ ] **Milestone 3:** Silver layer in dbt (`sources.yml`, `stg_rawg__games`, unnested intermediate models for genres/platforms/stores/tags)
- [ ] **Milestone 4:** Gold Kimball star schema (`dim_*`, `fct_*`, `bridge_*`), SCD Type 2 `dbt snapshots`, and automated data quality tests
- [ ] **Milestone 5:** Workflow orchestration (Dagster / Prefect) and CI checks

---

## Attribution

Game metadata is provided by [RAWG](https://rawg.io/).
