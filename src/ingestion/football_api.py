"""
football-data.org ingestion module.

Pulls two things per run:
  1. Teams in a competition (used later for SCD Type 2 tracking via dbt snapshots)
  2. Matches in a competition (used for incremental fact loading)

Both land as raw, timestamped JSON — same "immutable landing zone" pattern
as the gaming-analytics-pipeline project, for the same reasons: replayability
and auditability if a downstream transform has a bug.

API docs: https://www.football-data.org/documentation/quickstart
Free tier: 10 requests/minute, a handful of competitions available.

Usage:
    python football_api.py

Environment variables:
    FOOTBALL_DATA_API_KEY  - required, get one free at football-data.org
    COMPETITION_CODE        - defaults to PL (Premier League)
    RAW_DATA_DIR             - where to land JSON (defaults to ../../data/raw)
"""

import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("football_ingestion")

API_KEY = os.environ.get("FOOTBALL_DATA_API_KEY", "")
COMPETITION_CODE = os.environ.get("COMPETITION_CODE", "PL")  # PL = Premier League
RAW_DATA_DIR = Path(os.environ.get("RAW_DATA_DIR", Path(__file__).parents[2] / "data" / "raw"))

BASE_URL = "https://api.football-data.org/v4"

MAX_RETRIES = 3
RETRY_BACKOFF_SECONDS = 10  # free tier rate limit is tight (10/min), so back off generously


def _get(endpoint: str) -> dict:
    """GET a football-data.org endpoint with retry on rate-limit/failure."""
    if not API_KEY:
        raise RuntimeError("FOOTBALL_DATA_API_KEY not set. Get a free key at football-data.org")

    url = f"{BASE_URL}{endpoint}"
    headers = {"X-Auth-Token": API_KEY}
    last_error = None

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = requests.get(url, headers=headers, timeout=15)
            if response.status_code == 429:
                # Rate limited — this is expected on the free tier if called too fast
                logger.warning("Rate limited (429) on attempt %d/%d, backing off", attempt, MAX_RETRIES)
                time.sleep(RETRY_BACKOFF_SECONDS * attempt)
                continue
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            last_error = exc
            logger.warning("Attempt %d/%d failed for %s: %s", attempt, MAX_RETRIES, endpoint, exc)
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_BACKOFF_SECONDS)

    raise RuntimeError(f"All retries exhausted for {endpoint}: {last_error}")


def fetch_teams() -> list:
    """Fetch all teams in the tracked competition."""
    data = _get(f"/competitions/{COMPETITION_CODE}/teams")
    teams = data.get("teams", [])
    logger.info("Fetched %d teams for competition %s", len(teams), COMPETITION_CODE)
    return teams


def fetch_matches() -> list:
    """Fetch all matches (played + scheduled) in the tracked competition's current season."""
    data = _get(f"/competitions/{COMPETITION_CODE}/matches")
    matches = data.get("matches", [])
    logger.info("Fetched %d matches for competition %s", len(matches), COMPETITION_CODE)
    return matches


def run_ingestion() -> dict:
    """Pull teams and matches, land each as a separate timestamped raw JSON file."""
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
    run_timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    teams = fetch_teams()
    # Respect free-tier rate limit before the second call
    time.sleep(6)
    matches = fetch_matches()

    if not teams:
        raise RuntimeError("No teams returned — failing loudly so Airflow marks this run failed.")
    if not matches:
        raise RuntimeError("No matches returned — failing loudly so Airflow marks this run failed.")

    teams_path = RAW_DATA_DIR / f"teams_{run_timestamp}.json"
    matches_path = RAW_DATA_DIR / f"matches_{run_timestamp}.json"

    with open(teams_path, "w") as f:
        json.dump({"fetched_at": datetime.now(timezone.utc).isoformat(), "teams": teams}, f, indent=2)

    with open(matches_path, "w") as f:
        json.dump({"fetched_at": datetime.now(timezone.utc).isoformat(), "matches": matches}, f, indent=2)

    logger.info("Wrote %d teams to %s", len(teams), teams_path)
    logger.info("Wrote %d matches to %s", len(matches), matches_path)

    return {"teams_path": str(teams_path), "matches_path": str(matches_path)}


if __name__ == "__main__":
    run_ingestion()
