-- Mart: match results enriched with current team attributes.
-- Uses only the CURRENT snapshot state (dbt_valid_to is null) since this
-- table answers "what do today's standings look like," not historical
-- point-in-time team attributes — that's what the snapshot table itself
-- is for, if someone needs to query team history directly.

with matches as (

    select * from {{ ref('int_matches_latest') }}

),

current_teams as (

    select
        team_id,
        team_name,
        short_name,
        venue,
        club_colors
    from {{ ref('teams_snapshot') }}
    where dbt_valid_to is null

),

enriched as (

    select
        m.match_id,
        m.season_id,
        m.matchday,
        m.match_utc_date,
        m.status,
        m.home_team_id,
        ht.venue as home_venue,
        m.home_team_name,
        m.away_team_id,
        m.away_team_name,
        m.home_score,
        m.away_score,
        m.winner,
        case
            when m.status != 'FINISHED' then null
            when m.winner = 'HOME_TEAM' then m.home_team_name
            when m.winner = 'AWAY_TEAM' then m.away_team_name
            when m.winner = 'DRAW' then 'Draw'
        end as result_summary
    from matches m
    left join current_teams ht on m.home_team_id = ht.team_id

)

select * from enriched
order by match_utc_date desc
