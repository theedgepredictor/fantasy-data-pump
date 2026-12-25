# AGENTS.md

Pulls weekly NFL player fantasy projections and actual stats from ESPN and stores them by season.

## Where things live
- `fantasy_runner_projections.py`: the pipeline entry point
- `src/fantasy_utils.py`: ESPN fetch and row flattening
- `src/utils.py`: season and week logic, file I/O, merge and freshness checks
- `src/consts.py`: first season and season start month per league
- `raw/`, `processed/`: data
- `tests/`: unit tests
- `.github/workflows/fantasy_data_trigger.yaml`: daily job

## Run and test
Python 3.12, from the repo root:

    pip install -r requirements.txt
    python fantasy_runner_projections.py
    python -m unittest

## Data rules
- `raw/` and `processed/*/*/projections/` are written by the runner. Do not hand edit them; the daily job rewrites and commits them.
- The runner calls the live ESPN API and writes into both.
- `processed/football/nfl/watson/` is archived data: nothing here regenerates it, so do not delete or rewrite it.
- Saved parquet rows that ESPN no longer returns must be kept (`merge_weeks`, keyed on season, week, player_id).
- A stale current season makes the runner exit non-zero, which stops the daily job before it commits.

## Conventions
- Paths follow `<sport>/<league>`, such as `football/nfl`. Only NFL is enabled.
- Column names are snake_case, with `actual_` and `projected_` prefixes for stat breakdowns.
- `points` and `projected_points` are shifted from half to full PPR when receptions are present.
- Deliberate limits are marked with a `shortcut:` comment.

## Domain docs
Single-context. Read GLOSSARY.md before naming things and use its words; read docs/adr/ if present.
