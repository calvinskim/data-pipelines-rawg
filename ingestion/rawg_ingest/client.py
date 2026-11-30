import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

BASE_URL = "https://api.rawg.io/api/games"

def get_api_key() -> str:
    """Load RAWG API key from .env or environment variables."""
    load_dotenv()
    api_key = os.getenv("RAWG_API_KEY")
    if not api_key:
        raise ValueError("RAWG_API_KEY not found. Check your .env file!")
    return api_key

def create_session() -> requests.Session:
    """Create a reusable HTTP session with automatic retries & exponential backoff."""
    retry_strategy = Retry(
        total=5,
        backoff_factor=2, # Waits 2s,4s, 8s, 32s on retries
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session = requests.Session()
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session

def build_window_label(
    released_range: str | None,
    updated_range: str | None,
)-> str:
    """Build a clean, filesystem-safe parition label for the query window."""
    parts = []
    if released_range:
        parts.append(f"released_{released_range.replace(',', '_to_')}")
    if updated_range:
        parts.append(f"updated_{updated_range.replace(',', '_to_')}")
    return "__".join(parts) if parts else "all"

def fetch_games_page(
    session: requests.Session,
    api_key: str,
    page: int,
    page_size:int,
    released_range: str | None = None, # e.g. "2024-01-01,2024-01-31"
    updated_range: str | None = None, # e.g. "2026-11-29,2026-11-30"
    ordering: str = "-updated",
) -> dict:
    """Fetch a page of games from the RAWG /games endpoint."""
    params = {
        "key": api_key,
        "page": page,
        "page_size": page_size,
        "ordering": ordering,
    }
    if released_range:
        params["dates"] = released_range
    if updated_range:
        params["updated"] = updated_range

    response = session.get(BASE_URL, params=params, timeout=15)
    if not response.ok:
        raise RuntimeError(
            f"RAWG API error: {response.status_code} on page {page}: {response.text[:200]}"
        )
    return response.json()

def save_bronze_page(games: list[dict], output_file: Path) -> None:
    """Stamp ingestion metadata and write raw records to JSON."""
    ingested_at = datetime.now(timezone.utc).isoformat()
    for game in games:
        game["_ingested_at"] = ingested_at

    output_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_file = output_file.with_suffix(".json.tmp")
    with tmp_file.open("w", encoding="utf-8") as f:
        json.dump(games, f, indent=2)
    tmp_file.replace(output_file) # Only appears as .json once 100% written

def ingest_games(
    released_range: str | None = None,
    updated_range: str | None = None,
    ordering: str = "-updated",
    max_pages: int | None= 5,
    page_size: int = 40,
    delay_seconds: float = 0.5,
    bronze_root: Path = Path("data/bronze/games"),
) -> list[Path]:
    """
    Orchestrator-ready entrypoint.
    Loops until RAWG has no more pages or max_pages is reached.
    """
    api_key = get_api_key()
    run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    window_label = build_window_label(released_range, updated_range)
    partition_dir = bronze_root / f"ingestion_date={run_date}" / f"window={window_label}"

    # 1. if this entire window already completed, skip immediately (0 API calls)
    success_marker = partition_dir / "_SUCCESS"
    if success_marker.exists():
        logger.info("Window %s already completed (_SUCCESS found). Skipping.", window_label)
        return sorted(partition_dir.glob("page_*.json"))

    saved_files: list[Path] = []

    with create_session() as session:
        page = 1
        while True:
            if max_pages is not None and page > max_pages:
                logger.warning(
                    "Reached max_pages=%d before final page for window=%s (truncated).",
                    max_pages,
                    window_label,
                )
                break

            output_file = partition_dir / f"page_{page:04d}.json"
        
            # Page-level checkpoint
            if output_file.exists():
                logger.info("Skipping page %d (already exists at %s)", page, output_file)
                saved_files.append(output_file)
                page += 1
                continue

            logger.info("Fetching page %d (released_range=%s, updated_range=%s)...", page, released_range, updated_range)
            payload = fetch_games_page(
                session=session,
                api_key=api_key,
                page=page,
                page_size=page_size,
                released_range=released_range,
                updated_range=updated_range,
                ordering=ordering,
            )

            # On page 1, log total games so you can spot huge windows early
            if page == 1:
                total_count = payload.get("count", 0)
                logger.info("Window %s reports %d total games.", window_label, total_count)
                if total_count > 9500:
                    logger.warning("Window %s has %d games (>9500); consider splitting into smaller date chunks!",
                                   window_label,
                                   total_count,
                                    )

            games = payload.get("results", [])
            if not games:
                logger.info("No results at page %d. Marking window complete.", page)
                partition_dir.mkdir(parents=True, exist_ok=True)
                success_marker.touch()
                break

            save_bronze_page(games, output_file)
            saved_files.append(output_file)
            logger.info("Saved %d games to %s", len(games), output_file)

            # Reached the true final page -> write _SUCCESS marker
            if not payload.get("next"):
                logger.info("Reached final page (%d) for window=%s.", page, window_label)
                success_marker.touch()
                break

            page += 1
            time.sleep(delay_seconds)

    return saved_files


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    # Safe dev default: 5
    ingest_games(released_range="2024-01-01,2024-12-31", max_pages=5, delay_seconds=0.5)