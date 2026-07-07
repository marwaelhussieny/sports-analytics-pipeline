-- Staging: flatten raw team JSON into typed columns.
-- One row per (team_id, fetch run) — this feeds the SCD Type 2 snapshot,
-- so grain here matters: we want every fetch's view of each team, not a
-- deduplicated "latest only" view.

with source as (

    select raw_payload
    from {{ source('raw', 'teams') }}

),

flattened as (

    select
        raw_payload:id::int                as team_id,
        raw_payload:name::string           as team_name,
        raw_payload:shortName::string      as short_name,
        raw_payload:tla::string            as team_code,
        raw_payload:venue::string          as venue,
        raw_payload:founded::int           as founded_year,
        raw_payload:clubColors::string     as club_colors,
        raw_payload:fetched_at::timestamp  as fetched_at
    from source

)

select * from flattened
where team_id is not null
