# Website Requirements and Build Plan

## Functional requirements
- User can enter any public GitHub repository in `owner/repo` format.
- System ingests repository activity from GitHub:
  - commits
  - pull requests
  - pull request review comments
  - pull request reviews
- Ingestion data is persisted in a local Postgres database.
- Contributor analytics are computed per repository.
- User can view:
  - repository metadata (stars, forks, issues, default branch)
  - contributor leaderboard with score, tier, ranks, and activity counts
- System exposes both:
  - web UI pages
  - JSON API for repository stats

## Non-functional requirements
- Ingestion should be parallelized to reduce end-to-end latency.
- Pipeline should be idempotent (safe to rerun for same repo).
- Should work with GitHub token or unauthenticated mode (public data).
- Website should be responsive for desktop and mobile widths.
- Keep existing local DB workflow; no cloud DB dependency.

## Local infrastructure requirements
- Python 3.10+
- Local PostgreSQL instance
- `.env` values:
  - `DB_HOST`
  - `DB_PORT`
  - `DB_NAME`
  - `DB_USER`
  - `DB_PASSWORD`
  - `GITHUB_TOKEN` (recommended for higher rate limits)
  - optional: `INGESTION_WORKERS`, `PORT`, `FLASK_DEBUG`

## Implemented architecture
- `src/web/app.py`: Flask app (search, analyze, results, API).
- `src/web/pipeline.py`: GitHub ingestion + DB upserts + analytics build.
- `src/web/schema.sql`: dedicated website tables (`repo_*`) to avoid conflicts with legacy pipeline tables.
- `src/web/templates/*`: HTML pages.
- `src/web/static/style.css`: UI styling.

## Parallelization strategy
- Parallel endpoint ingestion:
  - commits, pulls, and PR comments fetched concurrently.
- Parallel review ingestion:
  - reviews fetched concurrently per PR number using `ThreadPoolExecutor`.
- Worker count configurable with `INGESTION_WORKERS` (default `8`).

## Added advanced ("paid-style") analytics
- Engineering health score (composite signal)
- Review coverage and unreviewed PR ratio
- Median first-review response time
- Average PR cycle time with benchmark comparison
- Contributor concentration and bus-factor proxy
- Risk flags for delivery/team health
- 10-week commit velocity trend

## Run instructions
1. Install dependencies:
   - `pip install -r requirements.txt`
2. Start website:
   - `python -m src.web.app`
3. Open:
   - `http://localhost:5000`
