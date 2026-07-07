{#
    Incremental model: only processes new/changed rows since the last run,
    instead of rebuilding the whole table every time. This matters once
    you have seasons of match history — reprocessing everything on every
    run gets slow and expensive fast, which is exactly the problem
    incremental models solve.

    Grain going in: one row per match per fetch (a match can appear many
    times as its status changes: SCHEDULED -> IN_PLAY -> FINISHED).
    Grain coming out: one row per match, reflecting its most recent
    known state.
#}

{{
    config(
        materialized='incremental',
        unique_key='match_id',
        on_schema_change='sync_all_columns',
    )
}}

with matches as (

    select * from {{ ref('stg_matches') }}

    {% if is_incremental() %}
    -- Only look at rows newer than what's already in the table.
    -- This is the actual incremental logic — without this filter,
    -- "incremental" materialization would still scan everything.
    where fetched_at > (select max(fetched_at) from {{ this }})
    {% endif %}

),

latest_per_match as (

    select
        *,
        row_number() over (
            partition by match_id order by fetched_at desc
        ) as rn
    from matches

)

select
    match_id,
    season_id,
    matchday,
    match_utc_date,
    status,
    home_team_id,
    home_team_name,
    away_team_id,
    away_team_name,
    home_score,
    away_score,
    winner,
    fetched_at
from latest_per_match
where rn = 1
