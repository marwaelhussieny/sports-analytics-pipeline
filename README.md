# Sports Analytics Pipeline

A daily pipeline tracking football match results and team data, built to demonstrate **SCD Type 2 history tracking** and **incremental loading** — the two things a simple one-off dimensional load (like a typical grad-project data warehouse) doesn't cover.

## Why this project exists

A companion to [gaming-analytics-pipeline](../gaming-analytics-pipeline), which covers layered dbt modeling and orchestration basics. This project goes a level deeper:

- **SCD Type 2** via dbt snapshots — team attribute changes (name, venue, colors) are tracked with full history, not overwritten
- **Incremental models** — match data is only reprocessed for new/changed rows, not a full rebuild every run
- **Sensor pattern** in Airflow — a dedicated wait step before ingestion, structured the way a real "is upstream data ready" check would be

## Architecture

```mermaid
flowchart LR
    A[football-data.org API] -->|teams + matches| B[Raw JSON landing zone]
    B --> C{Validate}
    C -->|pass| D[Snowflake RAW]
    D -->|dbt staging| E[stg_teams / stg_matches]
    E -->|dbt snapshot: SCD Type 2| F[teams_snapshot]
    E -->|dbt incremental| G[int_matches_latest]
    F --> H[match_results mart]
    G --> H
```

## What makes each piece real, not a toy

**SCD Type 2 (`snapshots/teams_snapshot.sql`)** — uses dbt's `check` strategy against `team_name`, `venue`, `club_colors`. If any of those change between runs, the old row gets `dbt_valid_to` set and a new row is inserted with `dbt_valid_from = now()`. Query the snapshot table directly to answer "what did this team look like as of a given date" — that's the actual point of SCD2, not just "have a dimension table."

**Incremental matches (`models/intermediate/int_matches_latest.sql`)** — filters to `fetched_at > max(fetched_at already in the table)` so re-running doesn't reprocess the whole match history every time. Deduplicates to the latest known state per match (since a match's status changes across fetches: `SCHEDULED → IN_PLAY → FINISHED`).

**Sensor (`dags/sports_analytics_dag.py`)** — structured as a `PythonSensor` with `mode="reschedule"` (frees the Airflow worker slot while waiting, instead of blocking it). Implemented as a time-window check rather than polling a true external signal, since football-data.org's free tier doesn't expose a "new data available" flag — the code is honest about this simplification in its docstring.

## Stack

Python · Apache Airflow (sensors) · Snowflake · dbt (snapshots + incremental models) · GitHub Actions

## Project structure

```
sports-analytics-pipeline/
├── src/ingestion/football_api.py       # teams + matches ingestion, retry/rate-limit handling
├── src/ingestion/load_to_snowflake.py  # lands raw JSON into Snowflake
├── dags/sports_analytics_dag.py        # sensor → ingest → validate → load → snapshot → run → test
├── dbt/sports_analytics/
│   ├── snapshots/teams_snapshot.sql    # SCD Type 2
│   ├── models/staging/                 # typed, 1:1 with raw
│   ├── models/intermediate/            # incremental match dedup
│   └── models/marts/                   # dashboard-ready
├── tests/                              # unit tests, mocked (no live API calls)
└── .github/workflows/dbt_ci.yml
```

## Running it locally

1. Get a free API key at https://www.football-data.org/client/register
2. `pip install -r requirements.txt`
3. Copy `.env.example` to `.env`, fill in `FOOTBALL_DATA_API_KEY` and Snowflake credentials
4. `python src/ingestion/football_api.py` — lands raw teams/matches JSON
5. `python src/ingestion/load_to_snowflake.py` — loads into Snowflake
6. `cp dbt/sports_analytics/profiles_example.yml ~/.dbt/profiles.yml` (or merge with an existing profiles.yml if you already have one from another project)
7. `cd dbt/sports_analytics && dbt deps && dbt snapshot && dbt run && dbt test`

**Airflow (Docker):** same pattern as the gaming pipeline project. Note this project's docker-compose maps the webserver to **port 8081** (not 8080), so both projects' Airflow instances can run side by side without a port clash.
```bash
docker compose build
docker compose up airflow-init
docker compose up -d
# open http://localhost:8081
```

## Status / next steps

- [ ] Run daily for a few weeks to build up real snapshot history (SCD2 only proves itself once something actually changes)
- [ ] Add a second competition for cross-league comparison
- [ ] Dashboard on top of `match_results`

## Author

Marwa Elhussieny — Data Engineer
[LinkedIn](https://linkedin.com/in/marwa-elhussieny) · [GitHub](https://github.com/marwaelhussieny)
