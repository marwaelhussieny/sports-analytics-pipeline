"""
Loads the latest raw teams/matches JSON files into Snowflake as VARIANT rows.

Two target tables, mirroring the two ingestion outputs:
  - RAW.TEAMS   (one row per fetch run, each containing the full team list)
  - RAW.MATCHES (one row per fetch run, each containing the full match list)

Kept "dumb" on purpose — this loader doesn't flatten anything, it just lands
the payload. dbt is responsible for flattening, and for the SCD Type 2 /
incremental logic that makes this project different from a simple refresh.
"""

import json
import logging
import os
from pathlib import Path

import snowflake.connector

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("snowflake_loader")

RAW_DATA_DIR = Path(os.environ.get("RAW_DATA_DIR", Path(__file__).parents[2] / "data" / "raw"))
DATABASE = os.environ.get("SNOWFLAKE_DATABASE", "SPORTS_ANALYTICS")
SCHEMA = "RAW"


def get_connection():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        role=os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
    )


def ensure_schema(cur):
    cur.execute(f"CREATE DATABASE IF NOT EXISTS {DATABASE}")
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {DATABASE}.{SCHEMA}")
    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {DATABASE}.{SCHEMA}.TEAMS (
            raw_payload VARIANT,
            _loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
        )
        """
    )
    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {DATABASE}.{SCHEMA}.MATCHES (
            raw_payload VARIANT,
            _loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
        )
        """
    )


def latest_file(prefix: str) -> Path:
    files = sorted(RAW_DATA_DIR.glob(f"{prefix}_*.json"))
    if not files:
        raise FileNotFoundError(f"No {prefix} files found in {RAW_DATA_DIR}. Run football_api.py first.")
    return files[-1]


def load_teams(cur):
    file_path = latest_file("teams")
    with open(file_path) as f:
        payload = json.load(f)

    teams = payload.get("teams", [])
    fetched_at = payload.get("fetched_at")

    for team in teams:
        record = {"fetched_at": fetched_at, **team}
        cur.execute(
            f"INSERT INTO {DATABASE}.{SCHEMA}.TEAMS (raw_payload) SELECT PARSE_JSON(%s)",
            (json.dumps(record),),
        )
    logger.info("Loaded %d team records from %s", len(teams), file_path)


def load_matches(cur):
    file_path = latest_file("matches")
    with open(file_path) as f:
        payload = json.load(f)

    matches = payload.get("matches", [])
    fetched_at = payload.get("fetched_at")

    for match in matches:
        record = {"fetched_at": fetched_at, **match}
        cur.execute(
            f"INSERT INTO {DATABASE}.{SCHEMA}.MATCHES (raw_payload) SELECT PARSE_JSON(%s)",
            (json.dumps(record),),
        )
    logger.info("Loaded %d match records from %s", len(matches), file_path)


def run_load():
    conn = get_connection()
    try:
        cur = conn.cursor()
        ensure_schema(cur)
        load_teams(cur)
        load_matches(cur)
        conn.commit()
    finally:
        conn.close()


if __name__ == "__main__":
    run_load()
