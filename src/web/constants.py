WINDOW_MAP = {"7": 7, "30": 30, "90": 90, "all": None}

BRAND_NAME = "GitScope"

PIPELINE_INFO = {
    "name": "GitScope Contributor Intelligence Pipeline",
    "summary": (
        "Ingests repository activity, stores raw data locally, "
        "transforms contributor analytics, and serves dashboard insights."
    ),
    "steps": [
        "Validate repo input (owner/repo) and selected analysis window.",
        "Fetch repository metadata from GitHub REST API.",
        "Parallel ingestion of commits, pull requests, and pull request comments.",
        "Parallel fan-out ingestion of pull request reviews by PR number.",
        "Upsert all raw events into local PostgreSQL tables.",
        "Build scored contributor analytics table (score, tier, percentile, rankings).",
        "Generate dashboard metrics (health score, review coverage, cycle time, velocity trend).",
        "Store user analysis history and expose UI/API output.",
    ],
    "sources": [
        "/repos/{owner}/{repo}",
        "/repos/{owner}/{repo}/commits",
        "/repos/{owner}/{repo}/pulls",
        "/repos/{owner}/{repo}/pulls/comments",
        "/repos/{owner}/{repo}/pulls/{pull_number}/reviews",
    ],
    "scoring_formula": "score = min((commits*5) + (prs*10) + (comments*2) + (reviews*3), 100)",
}
