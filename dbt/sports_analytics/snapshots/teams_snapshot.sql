{% snapshot teams_snapshot %}
{#
    SCD Type 2 snapshot for teams.

    This is the real difference from a one-time dimension load: every time
    this snapshot runs, dbt compares the current state of stg_teams against
    what it already has, and if a tracked column changed (e.g. a team
    changed its venue, or was rebranded), it closes out the old row
    (sets dbt_valid_to) and inserts a new row (dbt_valid_from = now),
    rather than overwriting history.

    Why this matters for a portfolio: most one-off ETL projects load
    dimensions fresh each time and lose history. This snapshot means you
    can answer "what did this team's data look like as of March 2026?" —
    which is the actual point of SCD Type 2.
#}
{{
    config(
        target_schema='snapshots',
        unique_key='team_id',
        strategy='check',
        check_cols=['team_name', 'short_name', 'venue', 'club_colors'],
    )
}}

select * from {{ ref('stg_teams') }}

{% endsnapshot %}
