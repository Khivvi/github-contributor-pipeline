import os
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import requests
import psycopg2
from psycopg2.extras import execute_values, Json
from dotenv import load_dotenv

load_dotenv()

BASE_URL = "https://api.github.com"


def env_required(name: str) -> str:
    v = os.getenv(name)
    if not v:
        raise RuntimeError(f"Missing required env var: {name}")
    return v


def db_conn():
    return psycopg2.connect(
        host=env_required("DB_HOST"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=env_required("DB_NAME"),
        user=env_required("DB_USER"),
        password=env_required("DB_PASSWORD"),
    )


def gh_headers() -> Dict[str, str]:
    token = env_required("GITHUB_TOKEN")
    return {
        "Authorization": f"token {token}",
        "Accept": "application/vnd.github+json",
        "User-Agent": "github-contributor-pipeline/1.0",
    }


def request_with_retry(url: str, params: Dict[str, Any]) -> requests.Response:
    """
    - Retries on transient errors and GitHub rate limit (secondary safety)
    - If rate limited, sleeps until reset when possible
    """
    headers = gh_headers()
    max_tries = 6
    backoff = 1.0

    for attempt in range(1, max_tries + 1):
        resp = requests.get(url, headers=headers, params=params, timeout=(10, 60))

        # Rate limit handling
        if resp.status_code == 403 and "rate limit" in resp.text.lower():
            reset = resp.headers.get("X-RateLimit-Reset")
            if reset:
                reset_ts = int(reset)
                sleep_s = max(1, reset_ts - int(time.time()) + 2)
                print(f"[rate-limit] Sleeping {sleep_s}s until reset...")
                time.sleep(sleep_s)
                continue

        # Retry transient
        if resp.status_code in (500, 502, 503, 504):
            print(f"[retry] {resp.status_code} on {url}, attempt {attempt}/{max_tries}")
            time.sleep(backoff)
            backoff *= 1.7
            continue

        # Other non-200 errors: raise with details
        if resp.status_code >= 400:
            raise RuntimeError(
                f"GitHub API error {resp.status_code} for {url} params={params}. "
                f"Response: {resp.text[:500]}"
            )

        return resp

    raise RuntimeError(f"Failed after retries for {url}")


def fetch_all_pages(path: str, params: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """
    Fetches all pages from GitHub REST API using Link headers.
    """
    if params is None:
        params = {}
    params = dict(params)
    params.setdefault("per_page", 100)

    url = f"{BASE_URL}{path}"
    out: List[Dict[str, Any]] = []

    while True:
        resp = request_with_retry(url, params=params)
        data = resp.json()
        if not isinstance(data, list):
            raise RuntimeError(f"Expected list response for {url}, got {type(data)}")

        out.extend(data)

        # GitHub pagination via Link header
        next_url = resp.links.get("next", {}).get("url")
        if not next_url:
            break

        url = next_url
        params = {}  # next_url already includes query params

        time.sleep(0.15)  # gentle pacing

    return out


def parse_ts(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    # GitHub timestamps are ISO 8601 like '2024-01-01T12:34:56Z'
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def upsert_commits(cur, rows: List[Tuple[str, Optional[str], Optional[datetime], Dict[str, Any]]]):
    sql = """
    INSERT INTO commits_raw (sha, author_login, commit_date, raw)
    VALUES %s
    ON CONFLICT (sha) DO UPDATE SET
      author_login = EXCLUDED.author_login,
      commit_date = EXCLUDED.commit_date,
      raw = EXCLUDED.raw
    """
    execute_values(
        cur, sql,
        [(sha, author, dt, Json(raw)) for (sha, author, dt, raw) in rows],
        page_size=1000
    )


def upsert_pulls(cur, rows: List[Tuple[int, int, Optional[str], Optional[datetime], Dict[str, Any]]]):
    sql = """
    INSERT INTO pulls_raw (id, number, author_login, created_at, raw)
    VALUES %s
    ON CONFLICT (id) DO UPDATE SET
      number = EXCLUDED.number,
      author_login = EXCLUDED.author_login,
      created_at = EXCLUDED.created_at,
      raw = EXCLUDED.raw
    """
    execute_values(
        cur, sql,
        [(pid, num, author, dt, Json(raw)) for (pid, num, author, dt, raw) in rows],
        page_size=1000
    )


def upsert_comments(cur, rows: List[Tuple[int, Optional[str], Optional[datetime], Dict[str, Any]]]):
    sql = """
    INSERT INTO comments_raw (id, author_login, created_at, raw)
    VALUES %s
    ON CONFLICT (id) DO UPDATE SET
      author_login = EXCLUDED.author_login,
      created_at = EXCLUDED.created_at,
      raw = EXCLUDED.raw
    """
    execute_values(
        cur, sql,
        [(cid, author, dt, Json(raw)) for (cid, author, dt, raw) in rows],
        page_size=1000
    )


def upsert_reviews(cur, rows: List[Tuple[int, int, Optional[str], Optional[datetime], Dict[str, Any]]]):
    sql = """
    INSERT INTO reviews_raw (id, pull_number, reviewer_login, submitted_at, raw)
    VALUES %s
    ON CONFLICT (id) DO UPDATE SET
      pull_number = EXCLUDED.pull_number,
      reviewer_login = EXCLUDED.reviewer_login,
      submitted_at = EXCLUDED.submitted_at,
      raw = EXCLUDED.raw
    """
    execute_values(
        cur, sql,
        [(rid, pnum, reviewer, dt, Json(raw)) for (rid, pnum, reviewer, dt, raw) in rows],
        page_size=1000
    )


def ingest_commits(owner: str, repo: str) -> int:
    print("Ingesting commits...")
    commits = fetch_all_pages(f"/repos/{owner}/{repo}/commits", params={"per_page": 100})

    rows = []
    for c in commits:
        sha = c.get("sha")
        author_login = (c.get("author") or {}).get("login")
        commit_date = parse_ts(((c.get("commit") or {}).get("author") or {}).get("date"))
        if sha:
            rows.append((sha, author_login, commit_date, c))

    with db_conn() as conn:
        with conn.cursor() as cur:
            upsert_commits(cur, rows)
        conn.commit()

    print(f"commits_raw upserted: {len(rows)}")
    return len(rows)


def ingest_pulls(owner: str, repo: str) -> int:
    print("Ingesting pulls (state=all)...")
    pulls = fetch_all_pages(
        f"/repos/{owner}/{repo}/pulls",
        params={"state": "all", "per_page": 100}
    )

    # Deduplicate by PR id to avoid:
    # psycopg2.errors.CardinalityViolation: ON CONFLICT DO UPDATE command cannot affect row a second time
    # This can happen if GitHub pagination returns overlapping items across pages.
    unique_by_id = {}

    for p in pulls:
        pid = p.get("id")
        num = p.get("number")

        if not pid or not num:
            continue

        author_login = (p.get("user") or {}).get("login")
        created_at = parse_ts(p.get("created_at"))

        unique_by_id[int(pid)] = (int(pid), int(num), author_login, created_at, p)

    rows = list(unique_by_id.values())

    with db_conn() as conn:
        with conn.cursor() as cur:
            upsert_pulls(cur, rows)
        conn.commit()

    print(f"pulls_raw upserted (deduped): {len(rows)}")
    return len(rows)



def ingest_pull_comments(owner: str, repo: str) -> int:
    print("Ingesting pull request review comments...")
    # NOTE: This endpoint is PR review comments (code comments), not issue comments
    comments = fetch_all_pages(f"/repos/{owner}/{repo}/pulls/comments", params={"per_page": 100})

    rows = []
    for c in comments:
        cid = c.get("id")
        author_login = (c.get("user") or {}).get("login")
        created_at = parse_ts(c.get("created_at"))
        if cid:
            rows.append((int(cid), author_login, created_at, c))

    with db_conn() as conn:
        with conn.cursor() as cur:
            upsert_comments(cur, rows)
        conn.commit()

    print(f"comments_raw upserted: {len(rows)}")
    return len(rows)


def ingest_reviews_for_all_prs(owner: str, repo: str) -> int:
    """
    Fetch reviews by PR number using:
    /repos/{owner}/{repo}/pulls/{pull_number}/reviews
    """
    print("Ingesting reviews per PR...")

    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT number FROM pulls_raw;")
            pr_numbers = [r[0] for r in cur.fetchall()]

    total = 0
    all_rows: List[Tuple[int, int, Optional[str], Optional[datetime], Dict[str, Any]]] = []

    for i, pr_num in enumerate(pr_numbers, start=1):
        path = f"/repos/{owner}/{repo}/pulls/{pr_num}/reviews"
        reviews = fetch_all_pages(path, params={"per_page": 100})
        for r in reviews:
            rid = r.get("id")
            reviewer_login = (r.get("user") or {}).get("login")
            submitted_at = parse_ts(r.get("submitted_at"))
            if rid:
                all_rows.append((int(rid), int(pr_num), reviewer_login, submitted_at, r))
        total += len(reviews)

        # batch insert every N PRs to reduce transaction size
        if i % 200 == 0 and all_rows:
            with db_conn() as conn:
                with conn.cursor() as cur:
                    upsert_reviews(cur, all_rows)
                conn.commit()
            print(f"  inserted reviews batch at PR {i}/{len(pr_numbers)}")
            all_rows = []

        if i % 200 == 0:
            time.sleep(0.5)

    # final flush
    if all_rows:
        with db_conn() as conn:
            with conn.cursor() as cur:
                upsert_reviews(cur, all_rows)
            conn.commit()

    print(f"reviews_raw upserted (approx): {total}")
    return total


def print_row_counts():
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM commits_raw;")
            commits_ct = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM pulls_raw;")
            pulls_ct = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM comments_raw;")
            comments_ct = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM reviews_raw;")
            reviews_ct = cur.fetchone()[0]

    print("\nRow counts after ingestion:")
    print(f"commits_raw:  {commits_ct}")
    print(f"pulls_raw:    {pulls_ct}")
    print(f"comments_raw: {comments_ct}")
    print(f"reviews_raw:  {reviews_ct}\n")


def run_ingestion():
    owner = env_required("GH_OWNER")
    repo = env_required("GH_REPO")

    ingest_commits(owner, repo)
    ingest_pulls(owner, repo)
    ingest_pull_comments(owner, repo)
    ingest_reviews_for_all_prs(owner, repo)

    print_row_counts()


if __name__ == "__main__":
    run_ingestion()
