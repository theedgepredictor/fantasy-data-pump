# fantasy-data-pump

Pulls weekly NFL player fantasy projections and actual stats from ESPN and keeps them as a history by season and week.

## Data

Source: ESPN's fantasy football API, through the `espn-api` package (player rows) and `espn-api-orm` (season calendar). No login is used.

| Path | Contents | Seasons |
|---|---|---|
| `raw/football/nfl/projections/SEASON/WEEK/players.json` | latest fetch of each week | 2019-2026 |
| `processed/football/nfl/projections/SEASON.parquet` | one row per season, week and player | 2019-2026 |
| `processed/football/nfl/watson/SEASON.parquet` | archived ESPN Watson projections; no longer updated | 2019-2025 |

Weeks are 1-17 up to 2020 and 1-18 from 2021. The current season also holds projections for weeks not yet played.

### Projection columns
- Keys: `season`, `week`, `player_id`
- Player: `name`, `position`, `team`
- Week: `points`, `projected_points`, `avg_points_week`, `actual_*`, `projected_*` (stat breakdown)
- Player-level values as of the fetch, not as of that week: `percent_owned`, `percent_started`, `total_points`, `projected_total_points`, `avg_points`, `projected_avg_points`, `PPR_draft_rank`, `STANDARD_draft_rank`, `draft_auction_value`, `community_ADP`. Do not use them as pre-game features for past weeks.
- `last_updated`: when the row was fetched

`points` and `projected_points` are adjusted from half to full PPR by adding half a point per reception. Missing draft ranks and ADP are stored as 3000, a missing auction value as -1.

### Watson columns
Includes `player_id`, `full_name`, `position`, `season`, `week`, `actual_points`, `projection_score`, `projection_low_score`, `projection_high_score`, `projection_score_distribution`, `breakout_likelihood`, `bust_likelihood`, `injury_status_date`.

## Running

Python 3.12:

```bash
pip install -r requirements.txt
python fantasy_runner_projections.py
python -m unittest
```

No environment variables are needed.

The runner starts from the newest season folder under `raw/` (2019 if none). Past seasons are refetched in full. For the current season it refetches from one week before the earlier of the current week and the first unfinished week, through week 18. Fetched rows update the saved ones; rows ESPN no longer returns are kept.

While the season is active, the run fails if the current week's rows are missing or more than 2 days old, or an earlier week is unfinished. A week counts as finished once at least 200 rows have nonzero `points`.

## Schedule

`fantasy_data_trigger.yaml` runs daily at 09:00 UTC (or manually): it runs the pipeline and commits any changes. A failed run commits nothing.
