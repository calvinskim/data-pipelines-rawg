import argparse
import logging
from datetime import date, datetime, timedelta, timezone

from rawg_ingest import ingest_games

def iter_month_windows(start_str: str, end_str: str) -> list[tuple[str, str]]:
    """Split a half-open [start, end) range into inclusive (api_start, api_end)
    monthly pairs for RAWG's `dates=` parameter.
    Example: ("2024-01-01, "2024-03-01") -> [("2024-01-01", "2024-01-31), ("2024-02-01", "2024-02-29")]
    """
    start = date.fromisoformat(start_str)
    end = date.fromisoformat(end_str)
    if start >= end:
        raise ValueError(f"--start {start_str}) must be before exclusive --end ({end_str}).")

    windows: list[tuple[str, str]] = []
    current = start
    while current < end:
        next_month = date(current.year + (current.month // 12), (current.month % 12) + 1, 1)
        chunk_end_exclusive = min(next_month, end)
        api_end_inclusive = chunk_end_exclusive - timedelta(days=1)
        
        windows.append((current.isoformat(), api_end_inclusive.isoformat()))
        current = chunk_end_exclusive
    return windows

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run RAWG Bronze ingestion.")
    parser.add_argument(
        "--mode",
        choices=["backfill", "incremental"],
        required=True,
        help="Run a release-date backfill or updated-date incremental sync.",
    )
    parser.add_argument(
        "--start",
        help="Start date (YYYY-MM-DD). Required for backfill mode.",
    )
    parser.add_argument(
        "--end",
        help="End date (YYYY-MM-DD). Required for backfill mode.",
    )
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=2,
        help="Number of days to look back in incremental mode (default: 2).",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=5,
        help="Max pages per window (default: 5; pass 0 for unlimited).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.5,
        help="Seconds to wait between API requests (default: 0.5).",
    )
    args = parser.parse_args()

    if args.mode == "backfill" and (not args.start or not args.end):
        parser.error("--mode backfill requires both --start and --end (YYYY-MM-DD).")

    return args

def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )
    args = parse_args()
    max_pages = None if args.max_pages == 0 else args.max_pages

    if args.mode == "backfill":
        for win_start, win_end in iter_month_windows(args.start, args.end):
            ingest_games(
                released_range=f"{win_start},{win_end}",
                ordering="released",
                max_pages=max_pages,
                delay_seconds=args.delay,
            )
    else:
        today = datetime.now(timezone.utc).date()
        start_date = today - timedelta(days=args.lookback_days)
        updated_range = f"{start_date.isoformat()},{today.isoformat()}"
        ingest_games(
            updated_range=updated_range,
            ordering="-updated",
            max_pages=max_pages,
            delay_seconds=args.delay,
        )


if __name__ == "__main__":
    main()