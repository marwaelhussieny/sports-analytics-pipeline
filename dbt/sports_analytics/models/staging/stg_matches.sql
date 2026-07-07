-- Staging: flatten raw match JSON into typed columns.
-- Grain: one row per match_id per fetch. The intermediate layer dedupes
-- this down to "latest known state per match" for incremental loading,
-- since a match's status/score changes across multiple fetches
-- (SCHEDULED -> IN_PLAY -> FINISHED).

with source as (

    select raw_payload
    from {{ source('raw', 'matches') }}

),

flattened as (

    select
        raw_payload:id::int                            as match_id,
        raw_payload:season:id::int                      as season_id,
        raw_payload:matchday::int                       as matchday,
        raw_payload:utcDate::timestamp                  as match_utc_date,
        raw_payload:status::string                      as status,
        raw_payload:homeTeam:id::int                     as home_team_id,
        raw_payload:homeTeam:name::string                as home_team_name,
        raw_payload:awayTeam:id::int                     as away_team_id,
        raw_payload:awayTeam:name::string                as away_team_name,
        raw_payload:score:fullTime:home::int             as home_score,
        raw_payload:score:fullTime:away::int             as away_score,
        raw_payload:score:winner::string                 as winner,
        raw_payload:fetched_at::timestamp               as fetched_at
    from source

)

select * from flattened
where match_id is not null
