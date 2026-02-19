import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import psycopg2
import requests
from dotenv import load_dotenv
from psycopg2.extras import Json, execute_values

load_dotenv()

BASE_URL = "https://api.github.com"
REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


def env_required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


def db_conn():
    return psycopg2.connect(
        host=env_required("DB_HOST"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=env_required("DB_NAME"),
        user=env_required("DB_USER"),
        password=env_required("DB_PASSWORD"),
    )


def gh_headers(github_token: Optional[str] = None) -> Dict[str, str]:
    token = (github_token or os.getenv("GITHUB_TOKEN", "")).strip()
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "github-contributor-website/1.0",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def parse_repo_input(repo_input: str) -> Tuple[str, str]:
    repo_input = repo_input.strip().replace("https://github.com/", "").strip("/")
    if not REPO_RE.match(repo_input):
        raise ValueError("Repository must look like owner/repo")
    owner, repo = repo_input.split("/", 1)
    return owner, repo


def request_with_retry(
    url: str,
    params: Optional[Dict[str, Any]] = None,
    github_token: Optional[str] = None,
) -> requests.Response:
    params = params or {}
    max_tries = 6
    backoff = 1.0

    for attempt in range(1, max_tries + 1):
        resp = requests.get(url, headers=gh_headers(github_token), params=params, timeout=(10, 90))

        if resp.status_code == 403 and "rate limit" in resp.text.lower():
            reset = resp.headers.get("X-RateLimit-Reset")
            if reset and reset.isdigit():
                sleep_s = max(1, int(reset) - int(time.time()) + 2)
                time.sleep(sleep_s)
                continue

        if resp.status_code in (500, 502, 503, 504):
            time.sleep(backoff)
            backoff *= 1.8
            continue

        if resp.status_code >= 400:
            raise RuntimeError(
                f"GitHub API error {resp.status_code} for {url} with params={params}: "
                f"{resp.text[:400]}"
            )

        return resp

    raise RuntimeError(f"Failed after retries: {url}")


def fetch_all_pages(
    path: str,
    params: Optional[Dict[str, Any]] = None,
    max_pages: Optional[int] = None,
    stop_condition: Optional[Callable[[List[Dict[str, Any]]], bool]] = None,
    github_token: Optional[str] = None,
) -> List[Dict[str, Any]]:
    params = dict(params or {})
    params.setdefault("per_page", 100)
    url = f"{BASE_URL}{path}"
    out: List[Dict[str, Any]] = []

    page_count = 0
    while True:
        resp = request_with_retry(url, params=params, github_token=github_token)
        payload = resp.json()
        if not isinstance(payload, list):
            raise RuntimeError(f"Expected list payload from {url}")
        out.extend(payload)
        page_count += 1
        if max_pages is not None and page_count >= max_pages:
            break
        if stop_condition and stop_condition(payload):
            break
        next_url = resp.links.get("next", {}).get("url")
        if not next_url:
            break
        url = next_url
        params = {}

    return out


def parse_ts(raw: Optional[str]) -> Optional[datetime]:
    if not raw:
        return None
    return datetime.fromisoformat(raw.replace("Z", "+00:00"))


def to_utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def ensure_schema() -> None:
    schema_path = Path(__file__).with_name("schema.sql")
    sql = schema_path.read_text(encoding="utf-8")
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()


def upsert_repo_metadata(owner: str, repo: str, github_token: Optional[str] = None) -> int:
    resp = request_with_retry(f"{BASE_URL}/repos/{owner}/{repo}", github_token=github_token)
    info = resp.json()

    now_utc = datetime.now(timezone.utc)
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO repositories
                  (full_name, owner, name, html_url, description, stargazers_count,
                   forks_count, open_issues_count, default_branch, pushed_at, last_ingested_at)
                VALUES
                  (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (full_name) DO UPDATE SET
                  owner = EXCLUDED.owner,
                  name = EXCLUDED.name,
                  html_url = EXCLUDED.html_url,
                  description = EXCLUDED.description,
                  stargazers_count = EXCLUDED.stargazers_count,
                  forks_count = EXCLUDED.forks_count,
                  open_issues_count = EXCLUDED.open_issues_count,
                  default_branch = EXCLUDED.default_branch,
                  pushed_at = EXCLUDED.pushed_at,
                  last_ingested_at = EXCLUDED.last_ingested_at
                RETURNING id;
                """,
                (
                    info["full_name"],
                    info["owner"]["login"],
                    info["name"],
                    info.get("html_url"),
                    info.get("description"),
                    info.get("stargazers_count"),
                    info.get("forks_count"),
                    info.get("open_issues_count"),
                    info.get("default_branch"),
                    parse_ts(info.get("pushed_at")),
                    now_utc,
                ),
            )
            repo_id = cur.fetchone()[0]
        conn.commit()
    return int(repo_id)


def upsert_commits(repo_id: int, commits: List[Dict[str, Any]]) -> int:
    rows = []
    for c in commits:
        sha = c.get("sha")
        if not sha:
            continue
        rows.append(
            (
                repo_id,
                sha,
                (c.get("author") or {}).get("login"),
                parse_ts(((c.get("commit") or {}).get("author") or {}).get("date")),
                Json(c),
            )
        )

    if not rows:
        return 0

    with db_conn() as conn:
        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO repo_commits_raw (repo_id, sha, author_login, commit_date, raw)
                VALUES %s
                ON CONFLICT (repo_id, sha) DO UPDATE SET
                  author_login = EXCLUDED.author_login,
                  commit_date = EXCLUDED.commit_date,
                  raw = EXCLUDED.raw;
                """,
                rows,
                page_size=1000,
            )
        conn.commit()
    return len(rows)


def upsert_pulls(repo_id: int, pulls: List[Dict[str, Any]]) -> Tuple[int, List[int]]:
    dedup: Dict[int, Tuple[Any, ...]] = {}
    pr_numbers: List[int] = []

    for p in pulls:
        pid = p.get("id")
        number = p.get("number")
        if not pid or not number:
            continue
        row = (
            repo_id,
            int(pid),
            int(number),
            (p.get("user") or {}).get("login"),
            parse_ts(p.get("created_at")),
            Json(p),
        )
        dedup[int(pid)] = row
        pr_numbers.append(int(number))

    rows = list(dedup.values())
    pr_numbers = sorted(set(pr_numbers))
    if not rows:
        return 0, pr_numbers

    with db_conn() as conn:
        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO repo_pulls_raw (repo_id, id, number, author_login, created_at, raw)
                VALUES %s
                ON CONFLICT (repo_id, id) DO UPDATE SET
                  number = EXCLUDED.number,
                  author_login = EXCLUDED.author_login,
                  created_at = EXCLUDED.created_at,
                  raw = EXCLUDED.raw;
                """,
                rows,
                page_size=1000,
            )
        conn.commit()
    return len(rows), pr_numbers


def upsert_comments(repo_id: int, comments: List[Dict[str, Any]]) -> int:
    rows = []
    for c in comments:
        cid = c.get("id")
        if not cid:
            continue
        rows.append(
            (
                repo_id,
                int(cid),
                (c.get("user") or {}).get("login"),
                parse_ts(c.get("created_at")),
                Json(c),
            )
        )
    if not rows:
        return 0

    with db_conn() as conn:
        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO repo_comments_raw (repo_id, id, author_login, created_at, raw)
                VALUES %s
                ON CONFLICT (repo_id, id) DO UPDATE SET
                  author_login = EXCLUDED.author_login,
                  created_at = EXCLUDED.created_at,
                  raw = EXCLUDED.raw;
                """,
                rows,
                page_size=1000,
            )
        conn.commit()
    return len(rows)


def fetch_reviews_for_pr(
    owner: str,
    repo: str,
    pr_number: int,
    github_token: Optional[str] = None,
) -> List[Tuple[Any, ...]]:
    reviews = fetch_all_pages(
        f"/repos/{owner}/{repo}/pulls/{pr_number}/reviews",
        params={"per_page": 100},
        github_token=github_token,
    )
    out: List[Tuple[Any, ...]] = []
    for r in reviews:
        rid = r.get("id")
        if not rid:
            continue
        out.append(
            (
                int(rid),
                int(pr_number),
                (r.get("user") or {}).get("login"),
                parse_ts(r.get("submitted_at")),
                Json(r),
            )
        )
    return out


def upsert_reviews(repo_id: int, review_rows: List[Tuple[Any, ...]]) -> int:
    if not review_rows:
        return 0
    rows = [(repo_id, rid, prn, reviewer, submitted, raw) for (rid, prn, reviewer, submitted, raw) in review_rows]
    with db_conn() as conn:
        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO repo_reviews_raw (repo_id, id, pull_number, reviewer_login, submitted_at, raw)
                VALUES %s
                ON CONFLICT (repo_id, id) DO UPDATE SET
                  pull_number = EXCLUDED.pull_number,
                  reviewer_login = EXCLUDED.reviewer_login,
                  submitted_at = EXCLUDED.submitted_at,
                  raw = EXCLUDED.raw;
                """,
                rows,
                page_size=1000,
            )
        conn.commit()
    return len(rows)


def build_contributor_analytics(repo_id: int) -> int:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM repo_contributor_analytics WHERE repo_id = %s;", (repo_id,))
            cur.execute(
                """
                INSERT INTO repo_contributor_analytics
                  (repo_id, author, commits, prs, comments, reviews, score, tier, overall_rank, tier_rank, percentile)
                WITH
                commit_counts AS (
                  SELECT author_login AS author, COUNT(*)::int AS commits
                  FROM repo_commits_raw
                  WHERE repo_id = %(repo_id)s AND author_login IS NOT NULL
                  GROUP BY author_login
                ),
                pr_counts AS (
                  SELECT author_login AS author, COUNT(*)::int AS prs
                  FROM repo_pulls_raw
                  WHERE repo_id = %(repo_id)s AND author_login IS NOT NULL
                  GROUP BY author_login
                ),
                comment_counts AS (
                  SELECT author_login AS author, COUNT(*)::int AS comments
                  FROM repo_comments_raw
                  WHERE repo_id = %(repo_id)s AND author_login IS NOT NULL
                  GROUP BY author_login
                ),
                review_counts AS (
                  SELECT reviewer_login AS author, COUNT(*)::int AS reviews
                  FROM repo_reviews_raw
                  WHERE repo_id = %(repo_id)s AND reviewer_login IS NOT NULL
                  GROUP BY reviewer_login
                ),
                all_authors AS (
                  SELECT author FROM commit_counts
                  UNION
                  SELECT author FROM pr_counts
                  UNION
                  SELECT author FROM comment_counts
                  UNION
                  SELECT author FROM review_counts
                ),
                base AS (
                  SELECT
                    a.author,
                    COALESCE(c.commits, 0) AS commits,
                    COALESCE(p.prs, 0) AS prs,
                    COALESCE(pc.comments, 0) AS comments,
                    COALESCE(r.reviews, 0) AS reviews
                  FROM all_authors a
                  LEFT JOIN commit_counts c ON c.author = a.author
                  LEFT JOIN pr_counts p ON p.author = a.author
                  LEFT JOIN comment_counts pc ON pc.author = a.author
                  LEFT JOIN review_counts r ON r.author = a.author
                ),
                scored AS (
                  SELECT *, LEAST((commits * 5) + (prs * 10) + (comments * 2) + (reviews * 3), 100)::int AS score
                  FROM base
                ),
                tiered AS (
                  SELECT
                    *,
                    CASE
                      WHEN (commits + prs) >= 20 THEN 'core'
                      WHEN (commits + prs) >= 5 THEN 'active'
                      WHEN (commits + prs) >= 1 THEN 'contributor'
                      ELSE 'observer'
                    END AS tier
                  FROM scored
                ),
                ranked AS (
                  SELECT
                    *,
                    DENSE_RANK() OVER (ORDER BY score DESC, author ASC) AS overall_rank,
                    DENSE_RANK() OVER (PARTITION BY tier ORDER BY score DESC, author ASC) AS tier_rank,
                    ROUND(((1 - PERCENT_RANK() OVER (ORDER BY score ASC)) * 100)::numeric, 2) AS percentile
                  FROM tiered
                )
                SELECT
                  %(repo_id)s AS repo_id, author, commits, prs, comments, reviews, score, tier, overall_rank, tier_rank, percentile
                FROM ranked;
                """,
                {"repo_id": repo_id},
            )
            inserted = cur.rowcount
        conn.commit()
    return inserted


def ingest_repository(
    repo_input: str,
    max_workers: Optional[int] = None,
    window_days: Optional[int] = None,
    github_token: Optional[str] = None,
    progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> Dict[str, Any]:
    owner, repo = parse_repo_input(repo_input)
    workers = max_workers or int(os.getenv("INGESTION_WORKERS", "8"))
    quick_review_pr_limit = int(os.getenv("QUICK_REVIEW_PR_LIMIT", "300"))
    quick_pulls_max_pages = int(os.getenv("QUICK_PULLS_MAX_PAGES", "12"))
    cutoff_dt = None
    cutoff_iso = None
    if window_days is not None:
        cutoff_dt = datetime.now(timezone.utc) - timedelta(days=int(window_days))
        cutoff_iso = to_utc_iso(cutoff_dt)
    started_at = time.time()

    def emit(percent: int, message: str, extra: Optional[Dict[str, Any]] = None) -> None:
        if not progress_callback:
            return
        elapsed = max(1.0, time.time() - started_at)
        eta_seconds: Optional[int] = None
        if 0 < percent < 100:
            eta_seconds = max(0, int((elapsed / float(percent)) * (100 - percent)))
        payload: Dict[str, Any] = {
            "percent": max(0, min(100, int(percent))),
            "message": message,
            "eta_seconds": eta_seconds,
        }
        if extra:
            payload.update(extra)
        progress_callback(payload)

    emit(2, "Preparing local schema")
    ensure_schema()
    emit(8, "Reading repository metadata")
    repo_id = upsert_repo_metadata(owner, repo, github_token=github_token)
    mode_label = f"Last {window_days} days" if window_days is not None else "All-time"
    emit(12, f"Starting parallel ingestion ({mode_label})")

    def should_stop_pull_paging(items: List[Dict[str, Any]]) -> bool:
        if cutoff_dt is None:
            return False
        if not items:
            return True
        oldest = None
        for pr in items:
            updated = parse_ts(pr.get("updated_at"))
            if updated is None:
                continue
            if oldest is None or updated < oldest:
                oldest = updated
        return oldest is not None and oldest < cutoff_dt

    with ThreadPoolExecutor(max_workers=3) as pool:
        commits_params = {"per_page": 100}
        if cutoff_iso:
            commits_params["since"] = cutoff_iso
        commits_future = pool.submit(fetch_all_pages, f"/repos/{owner}/{repo}/commits", commits_params, None, None, github_token)
        pulls_future = pool.submit(
            fetch_all_pages,
            f"/repos/{owner}/{repo}/pulls",
            {"state": "all", "sort": "updated", "direction": "desc", "per_page": 100},
            quick_pulls_max_pages if window_days is not None else None,
            should_stop_pull_paging if window_days is not None else None,
            github_token,
        )
        comment_params = {"per_page": 100}
        if cutoff_iso:
            comment_params["since"] = cutoff_iso
        comments_future = pool.submit(fetch_all_pages, f"/repos/{owner}/{repo}/pulls/comments", comment_params, None, None, github_token)
        commits_payload = commits_future.result()
        emit(24, f"Fetched commits ({len(commits_payload)})")
        pulls_payload = pulls_future.result()
        if cutoff_dt is not None:
            filtered_pulls = []
            for p in pulls_payload:
                updated_at = parse_ts(p.get("updated_at"))
                created_at = parse_ts(p.get("created_at"))
                if (updated_at and updated_at >= cutoff_dt) or (created_at and created_at >= cutoff_dt):
                    filtered_pulls.append(p)
            pulls_payload = filtered_pulls
        emit(36, f"Fetched pull requests ({len(pulls_payload)})")
        comments_payload = comments_future.result()
        emit(48, f"Fetched pull request comments ({len(comments_payload)})")

    emit(52, "Writing commits to local database")
    commits_count = upsert_commits(repo_id, commits_payload)
    emit(57, "Writing pull requests to local database")
    pulls_count, pr_numbers = upsert_pulls(repo_id, pulls_payload)
    emit(62, "Writing pull request comments to local database")
    comments_count = upsert_comments(repo_id, comments_payload)

    reviews_count = 0
    pending_review_rows: List[Tuple[Any, ...]] = []
    if window_days is not None:
        pr_numbers = sorted(pr_numbers, reverse=True)[:quick_review_pr_limit]
    review_total = len(pr_numbers)
    review_done = 0
    review_started_at = time.time()
    if review_total == 0:
        emit(88, "No pull request reviews found")
    else:
        emit(64, f"Fetching pull request reviews (0/{review_total})")

    with ThreadPoolExecutor(max_workers=max(2, workers)) as pool:
        futures = [pool.submit(fetch_reviews_for_pr, owner, repo, prn, github_token) for prn in pr_numbers]
        for future in as_completed(futures):
            rows = future.result()
            review_done += 1
            if rows:
                pending_review_rows.extend(rows)
            if len(pending_review_rows) >= 4000:
                reviews_count += upsert_reviews(repo_id, pending_review_rows)
                pending_review_rows = []
            review_pct = 64 + int((review_done / max(1, review_total)) * 24)
            review_elapsed = max(1.0, time.time() - review_started_at)
            review_eta = int((review_elapsed / review_done) * (review_total - review_done)) if review_done else None
            emit(
                review_pct,
                f"Fetching pull request reviews ({review_done}/{review_total})",
                {"phase": "reviews", "eta_seconds": review_eta},
            )

    if pending_review_rows:
        reviews_count += upsert_reviews(repo_id, pending_review_rows)

    emit(92, "Building contributor analytics")
    contributors_count = build_contributor_analytics(repo_id)

    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE repositories
                SET last_ingested_at = NOW()
                WHERE id = %s;
                """,
                (repo_id,),
            )
        conn.commit()
    emit(100, "Completed")

    return {
        "repo_id": repo_id,
        "repo_full_name": f"{owner}/{repo}",
        "ingested": {
            "commits_raw": commits_count,
            "pulls_raw": pulls_count,
            "comments_raw": comments_count,
            "reviews_raw": reviews_count,
        },
        "contributors": contributors_count,
        "workers": max(2, workers),
        "window_days": window_days,
        "review_pr_limit": quick_review_pr_limit if window_days is not None else None,
    }


def get_repo_by_full_name(repo_input: str) -> Optional[Dict[str, Any]]:
    owner, repo = parse_repo_input(repo_input)
    full_name = f"{owner}/{repo}"
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, full_name, html_url, description, stargazers_count, forks_count,
                       open_issues_count, default_branch, pushed_at, last_ingested_at
                FROM repositories
                WHERE full_name = %s;
                """,
                (full_name,),
            )
            row = cur.fetchone()
    if not row:
        return None
    return {
        "id": row[0],
        "full_name": row[1],
        "html_url": row[2],
        "description": row[3],
        "stargazers_count": row[4],
        "forks_count": row[5],
        "open_issues_count": row[6],
        "default_branch": row[7],
        "pushed_at": row[8],
        "last_ingested_at": row[9],
    }


def get_contributor_leaderboard(repo_id: int, limit: int = 100) -> List[Dict[str, Any]]:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT author, commits, prs, comments, reviews, score, tier, overall_rank, tier_rank, percentile
                FROM repo_contributor_analytics
                WHERE repo_id = %s
                ORDER BY score DESC, author ASC
                LIMIT %s;
                """,
                (repo_id, limit),
            )
            rows = cur.fetchall()
    return [
        {
            "author": r[0],
            "commits": r[1],
            "prs": r[2],
            "comments": r[3],
            "reviews": r[4],
            "score": r[5],
            "tier": r[6],
            "overall_rank": r[7],
            "tier_rank": r[8],
            "percentile": float(r[9]),
        }
        for r in rows
    ]


def get_velocity_trend(repo_id: int, weeks: int = 8) -> List[Dict[str, Any]]:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH weekly AS (
                  SELECT
                    date_trunc('week', commit_date)::date AS week_start,
                    COUNT(*)::int AS commits
                  FROM repo_commits_raw
                  WHERE repo_id = %s
                    AND commit_date IS NOT NULL
                    AND commit_date >= NOW() - (%s::text || ' weeks')::interval
                  GROUP BY 1
                )
                SELECT week_start, commits
                FROM weekly
                ORDER BY week_start ASC;
                """,
                (repo_id, weeks),
            )
            rows = cur.fetchall()
    return [{"week_start": r[0].isoformat(), "commits": r[1]} for r in rows]


def _bus_factor_proxy(leaderboard: List[Dict[str, Any]]) -> int:
    total_score = sum(max(0, int(r["score"])) for r in leaderboard)
    if total_score <= 0:
        return 0
    running = 0
    for idx, row in enumerate(leaderboard, start=1):
        running += max(0, int(row["score"]))
        if running >= (total_score * 0.5):
            return idx
    return len(leaderboard)


def get_pro_insights(repo_id: int, leaderboard: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    leaderboard = leaderboard if leaderboard is not None else get_contributor_leaderboard(repo_id, limit=1000)
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM repo_pulls_raw WHERE repo_id = %s;", (repo_id,))
            total_prs = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT COUNT(*) FROM (
                  SELECT DISTINCT pull_number
                  FROM repo_reviews_raw
                  WHERE repo_id = %s
                ) x;
                """,
                (repo_id,),
            )
            reviewed_prs = int(cur.fetchone()[0])

            cur.execute(
                """
                WITH first_review AS (
                  SELECT
                    p.number,
                    p.created_at,
                    MIN(r.submitted_at) AS first_review_at
                  FROM repo_pulls_raw p
                  LEFT JOIN repo_reviews_raw r
                    ON r.repo_id = p.repo_id
                   AND r.pull_number = p.number
                  WHERE p.repo_id = %s
                  GROUP BY p.number, p.created_at
                )
                SELECT
                  PERCENTILE_CONT(0.5) WITHIN GROUP (
                    ORDER BY EXTRACT(EPOCH FROM (first_review_at - created_at)) / 3600.0
                  )
                FROM first_review
                WHERE first_review_at IS NOT NULL AND created_at IS NOT NULL;
                """,
                (repo_id,),
            )
            median_first_review_hours_raw = cur.fetchone()[0]

            cur.execute(
                """
                SELECT
                  AVG(
                    EXTRACT(
                      EPOCH FROM (
                        COALESCE((raw->>'merged_at')::timestamptz, (raw->>'closed_at')::timestamptz) - created_at
                      )
                    ) / 3600.0
                  )
                FROM repo_pulls_raw
                WHERE repo_id = %s
                  AND created_at IS NOT NULL
                  AND ((raw->>'merged_at') IS NOT NULL OR (raw->>'closed_at') IS NOT NULL);
                """,
                (repo_id,),
            )
            avg_pr_cycle_hours_raw = cur.fetchone()[0]

    review_coverage_pct = (reviewed_prs / total_prs * 100.0) if total_prs > 0 else 0.0
    unreviewed_pr_pct = 100.0 - review_coverage_pct if total_prs > 0 else 0.0
    median_first_review_hours = float(median_first_review_hours_raw) if median_first_review_hours_raw is not None else None
    avg_pr_cycle_hours = float(avg_pr_cycle_hours_raw) if avg_pr_cycle_hours_raw is not None else None

    top3_score = sum(max(0, int(row["score"])) for row in leaderboard[:3]) if leaderboard else 0
    total_score = sum(max(0, int(row["score"])) for row in leaderboard) if leaderboard else 0
    top3_concentration_pct = (top3_score / total_score * 100.0) if total_score > 0 else 0.0
    bus_factor = _bus_factor_proxy(leaderboard)

    first_review_component = 50.0
    if median_first_review_hours is not None:
        first_review_component = max(0.0, min(100.0, 100.0 - (median_first_review_hours * 2.5)))
    concentration_component = max(0.0, 100.0 - top3_concentration_pct)
    health_score = round((review_coverage_pct * 0.45) + (first_review_component * 0.30) + (concentration_component * 0.25), 1)

    risk_flags: List[str] = []
    if unreviewed_pr_pct >= 40:
        risk_flags.append("High unreviewed PR ratio")
    if median_first_review_hours is not None and median_first_review_hours > 72:
        risk_flags.append("Slow first-review response time")
    if top3_concentration_pct >= 65:
        risk_flags.append("Contributor concentration risk")
    if avg_pr_cycle_hours is not None and avg_pr_cycle_hours > 168:
        risk_flags.append("Slow PR cycle time")
    if not risk_flags:
        risk_flags.append("No major risks detected")

    cycle_time_benchmark_hours = 83.0
    cycle_time_delta = None
    if avg_pr_cycle_hours is not None:
        cycle_time_delta = round(avg_pr_cycle_hours - cycle_time_benchmark_hours, 1)

    return {
        "engineering_health_score": health_score,
        "review_coverage_pct": round(review_coverage_pct, 1),
        "unreviewed_pr_pct": round(unreviewed_pr_pct, 1),
        "median_first_review_hours": round(median_first_review_hours, 1) if median_first_review_hours is not None else None,
        "avg_pr_cycle_hours": round(avg_pr_cycle_hours, 1) if avg_pr_cycle_hours is not None else None,
        "cycle_time_benchmark_hours": cycle_time_benchmark_hours,
        "cycle_time_delta_hours": cycle_time_delta,
        "top3_concentration_pct": round(top3_concentration_pct, 1),
        "bus_factor_proxy": bus_factor,
        "risk_flags": risk_flags,
    }


def list_recent_repositories(limit: int = 10) -> List[Dict[str, Any]]:
    ensure_schema()
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT full_name, description, stargazers_count, forks_count, last_ingested_at
                FROM repositories
                ORDER BY last_ingested_at DESC NULLS LAST
                LIMIT %s;
                """,
                (limit,),
            )
            rows = cur.fetchall()
    return [
        {
            "full_name": r[0],
            "description": r[1],
            "stargazers_count": r[2],
            "forks_count": r[3],
            "last_ingested_at": r[4],
        }
        for r in rows
    ]
