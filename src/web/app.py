import os
import json
import threading
import time
import uuid
from datetime import datetime, timezone
from functools import wraps
from io import BytesIO
from typing import Any, Dict, List, Optional

import pandas as pd
import requests
from cryptography.fernet import Fernet
from dotenv import load_dotenv
from flask import (
    Flask,
    Response,
    jsonify,
    redirect,
    render_template,
    request,
    send_file,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

from src.web.pipeline import (
    BASE_URL,
    db_conn,
    ensure_schema,
    get_contributor_leaderboard,
    get_pro_insights,
    get_repo_by_full_name,
    get_velocity_trend,
    ingest_repository,
    parse_repo_input,
)

load_dotenv()

app = Flask(__name__, template_folder="templates", static_folder="static")
app.secret_key = os.getenv("FLASK_SECRET_KEY", "change-me-in-production")
ensure_schema()

jobs: Dict[str, Dict[str, Any]] = {}
jobs_lock = threading.Lock()
WINDOW_MAP = {"7": 7, "30": 30, "90": 90, "all": None}


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _cleanup_old_jobs() -> None:
    ttl_seconds = int(os.getenv("JOB_TTL_SECONDS", "86400"))
    now = time.time()
    with jobs_lock:
        for job_id in list(jobs.keys()):
            created = jobs[job_id].get("created_epoch", now)
            if now - created > ttl_seconds:
                del jobs[job_id]


def _current_user_id() -> Optional[int]:
    user_id = session.get("user_id")
    if user_id is None:
        return None
    return int(user_id)


def _token_cipher() -> Fernet:
    key = os.getenv("GITHUB_TOKEN_ENCRYPTION_KEY", "").strip()
    if not key:
        raise RuntimeError("Missing GITHUB_TOKEN_ENCRYPTION_KEY in environment.")
    return Fernet(key.encode("utf-8"))


def _encrypt_token(raw_token: str) -> str:
    return _token_cipher().encrypt(raw_token.encode("utf-8")).decode("utf-8")


def _decrypt_token(token_encrypted: str) -> str:
    return _token_cipher().decrypt(token_encrypted.encode("utf-8")).decode("utf-8")


def _get_user_by_id(user_id: int) -> Optional[Dict[str, Any]]:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, username, created_at FROM web_users WHERE id = %s;", (user_id,))
            row = cur.fetchone()
    if not row:
        return None
    return {"id": int(row[0]), "username": row[1], "created_at": row[2]}


def _get_user_by_username(username: str) -> Optional[Dict[str, Any]]:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, username, password_hash, created_at FROM web_users WHERE username = %s;",
                (username,),
            )
            row = cur.fetchone()
    if not row:
        return None
    return {"id": int(row[0]), "username": row[1], "password_hash": row[2], "created_at": row[3]}


def _create_user(username: str, password: str) -> int:
    password_hash = generate_password_hash(password)
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO web_users (username, password_hash)
                VALUES (%s, %s)
                RETURNING id;
                """,
                (username, password_hash),
            )
            user_id = cur.fetchone()[0]
        conn.commit()
    return int(user_id)


def _record_user_analysis(user_id: int, repo_id: int, analysis_window: str, ingested: Dict[str, Any]) -> None:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO user_analysis_runs (user_id, repo_id, analysis_window, ingested)
                VALUES (%s, %s, %s, %s::jsonb);
                """,
                (user_id, repo_id, analysis_window, json.dumps(ingested)),
            )
        conn.commit()


def _user_can_access_repo(user_id: int, repo_id: int) -> bool:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                FROM user_analysis_runs
                WHERE user_id = %s AND repo_id = %s
                LIMIT 1;
                """,
                (user_id, repo_id),
            )
            row = cur.fetchone()
    return row is not None


def _list_user_analyses(user_id: int, limit: int = 15) -> List[Dict[str, Any]]:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                  r.full_name,
                  r.description,
                  r.stargazers_count,
                  r.forks_count,
                  ar.analysis_window,
                  ar.created_at
                FROM user_analysis_runs ar
                JOIN repositories r ON r.id = ar.repo_id
                WHERE ar.user_id = %s
                ORDER BY ar.created_at DESC
                LIMIT %s;
                """,
                (user_id, limit),
            )
            rows = cur.fetchall()
    return [
        {
            "full_name": r[0],
            "description": r[1],
            "stargazers_count": r[2],
            "forks_count": r[3],
            "analysis_window": r[4],
            "created_at": r[5],
        }
        for r in rows
    ]


def _get_github_connection(user_id: int) -> Optional[Dict[str, Any]]:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT github_login, token_encrypted, connected_at
                FROM user_github_connections
                WHERE user_id = %s;
                """,
                (user_id,),
            )
            row = cur.fetchone()
    if not row:
        return None
    return {"github_login": row[0], "token_encrypted": row[1], "connected_at": row[2]}


def _upsert_github_connection(user_id: int, github_login: str, access_token: str) -> None:
    token_encrypted = _encrypt_token(access_token)
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO user_github_connections (user_id, github_login, token_encrypted)
                VALUES (%s, %s, %s)
                ON CONFLICT (user_id) DO UPDATE SET
                  github_login = EXCLUDED.github_login,
                  token_encrypted = EXCLUDED.token_encrypted,
                  connected_at = NOW();
                """,
                (user_id, github_login, token_encrypted),
            )
        conn.commit()


def _delete_github_connection(user_id: int) -> None:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM user_github_connections WHERE user_id = %s;", (user_id,))
        conn.commit()


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if _current_user_id() is None:
            return redirect(url_for("login", next=request.path))
        return fn(*args, **kwargs)

    return wrapper


@app.context_processor
def inject_user_context():
    user = None
    github_connection = None
    user_id = _current_user_id()
    if user_id is not None:
        user = _get_user_by_id(user_id)
        github_connection = _get_github_connection(user_id)
    return {"current_user": user, "github_connection": github_connection}


def _start_analysis_job(
    user_id: int,
    repo_input: str,
    analysis_window: str = "30",
    github_token: Optional[str] = None,
) -> str:
    owner, repo = parse_repo_input(repo_input)
    normalized = f"{owner}/{repo}"
    if analysis_window not in WINDOW_MAP:
        analysis_window = "30"
    window_days = WINDOW_MAP[analysis_window]
    job_id = str(uuid.uuid4())

    with jobs_lock:
        jobs[job_id] = {
            "job_id": job_id,
            "repo": normalized,
            "user_id": user_id,
            "status": "running",
            "percent": 1,
            "message": "Queued",
            "eta_seconds": None,
            "result": None,
            "error": None,
            "created_at": _utc_now(),
            "updated_at": _utc_now(),
            "created_epoch": time.time(),
            "analysis_window": analysis_window,
            "window_days": window_days,
        }

    def progress_update(payload: Dict[str, Any]) -> None:
        with jobs_lock:
            if job_id not in jobs:
                return
            jobs[job_id]["percent"] = int(payload.get("percent", jobs[job_id]["percent"]))
            jobs[job_id]["message"] = payload.get("message", jobs[job_id]["message"])
            jobs[job_id]["eta_seconds"] = payload.get("eta_seconds")
            jobs[job_id]["updated_at"] = _utc_now()

    def worker() -> None:
        try:
            result = ingest_repository(
                repo_input=normalized,
                window_days=window_days,
                github_token=github_token,
                progress_callback=progress_update,
            )
            _record_user_analysis(
                user_id=user_id,
                repo_id=int(result["repo_id"]),
                analysis_window=analysis_window,
                ingested=result.get("ingested", {}),
            )
            with jobs_lock:
                jobs[job_id]["status"] = "completed"
                jobs[job_id]["percent"] = 100
                jobs[job_id]["message"] = "Completed"
                jobs[job_id]["eta_seconds"] = 0
                jobs[job_id]["result"] = result
                jobs[job_id]["redirect_url"] = f"/repo/{owner}/{repo}"
                jobs[job_id]["updated_at"] = _utc_now()
        except Exception as exc:
            with jobs_lock:
                jobs[job_id]["status"] = "failed"
                jobs[job_id]["message"] = "Failed"
                jobs[job_id]["error"] = str(exc)
                jobs[job_id]["updated_at"] = _utc_now()

    threading.Thread(target=worker, daemon=True).start()
    return job_id


@app.get("/signup")
def signup():
    if _current_user_id() is not None:
        return redirect(url_for("index"))
    return render_template("signup.html", error=None)


@app.post("/signup")
def signup_post():
    if _current_user_id() is not None:
        return redirect(url_for("index"))

    username = request.form.get("username", "").strip().lower()
    password = request.form.get("password", "")
    confirm_password = request.form.get("confirm_password", "")
    if not username or not password:
        return render_template("signup.html", error="Username and password are required.")
    if len(password) < 8:
        return render_template("signup.html", error="Password must be at least 8 characters.")
    if password != confirm_password:
        return render_template("signup.html", error="Password confirmation does not match.")
    if _get_user_by_username(username):
        return render_template("signup.html", error="Username already exists.")

    user_id = _create_user(username, password)
    session["user_id"] = user_id
    return redirect(url_for("index"))


@app.get("/login")
def login():
    if _current_user_id() is not None:
        return redirect(url_for("index"))
    return render_template("login.html", error=None, next_url=request.args.get("next", ""))


@app.post("/login")
def login_post():
    if _current_user_id() is not None:
        return redirect(url_for("index"))

    username = request.form.get("username", "").strip().lower()
    password = request.form.get("password", "")
    user = _get_user_by_username(username)
    if not user or not check_password_hash(user["password_hash"], password):
        return render_template(
            "login.html",
            error="Invalid username or password.",
            next_url=request.form.get("next_url", ""),
        )
    session["user_id"] = int(user["id"])
    next_url = request.form.get("next_url", "")
    if next_url and not next_url.startswith("/"):
        next_url = ""
    return redirect(next_url or url_for("index"))


@app.post("/logout")
def logout():
    session.clear()
    return redirect(url_for("login"))


@app.get("/connect/github")
@login_required
def github_connect():
    client_id = os.getenv("GITHUB_OAUTH_CLIENT_ID", "").strip()
    if not client_id:
        return render_template("login.html", error="Missing GITHUB_OAUTH_CLIENT_ID.", next_url="")
    state = uuid.uuid4().hex
    session["github_oauth_state"] = state
    callback_url = os.getenv("GITHUB_OAUTH_REDIRECT_URI", "").strip() or url_for("github_callback", _external=True)
    authorize_url = (
        "https://github.com/login/oauth/authorize"
        f"?client_id={client_id}"
        f"&redirect_uri={callback_url}"
        "&scope=repo%20read:user"
        f"&state={state}"
    )
    return redirect(authorize_url)


@app.get("/auth/github/callback")
@login_required
def github_callback():
    user_id = _current_user_id()
    assert user_id is not None

    expected_state = session.get("github_oauth_state")
    state = request.args.get("state", "")
    code = request.args.get("code", "")
    if not expected_state or state != expected_state:
        return render_template(
            "index.html",
            default_repo="",
            recent_repos=_list_user_analyses(user_id=user_id, limit=20),
            default_window="30",
            error="Invalid OAuth state. Please reconnect GitHub.",
        )
    session.pop("github_oauth_state", None)

    client_id = os.getenv("GITHUB_OAUTH_CLIENT_ID", "").strip()
    client_secret = os.getenv("GITHUB_OAUTH_CLIENT_SECRET", "").strip()
    callback_url = os.getenv("GITHUB_OAUTH_REDIRECT_URI", "").strip() or url_for("github_callback", _external=True)
    if not client_id or not client_secret:
        return render_template(
            "index.html",
            default_repo="",
            recent_repos=_list_user_analyses(user_id=user_id, limit=20),
            default_window="30",
            error="Missing GitHub OAuth client configuration.",
        )

    token_resp = requests.post(
        "https://github.com/login/oauth/access_token",
        headers={"Accept": "application/json"},
        data={
            "client_id": client_id,
            "client_secret": client_secret,
            "code": code,
            "redirect_uri": callback_url,
            "state": state,
        },
        timeout=30,
    )
    if token_resp.status_code >= 400:
        return render_template(
            "index.html",
            default_repo="",
            recent_repos=_list_user_analyses(user_id=user_id, limit=20),
            default_window="30",
            error=f"GitHub token exchange failed: {token_resp.text[:200]}",
        )
    token_payload = token_resp.json()
    access_token = token_payload.get("access_token")
    if not access_token:
        return render_template(
            "index.html",
            default_repo="",
            recent_repos=_list_user_analyses(user_id=user_id, limit=20),
            default_window="30",
            error="GitHub token was not returned.",
        )

    user_resp = requests.get(
        f"{BASE_URL}/user",
        headers={
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/vnd.github+json",
            "User-Agent": "github-contributor-website/1.0",
        },
        timeout=30,
    )
    if user_resp.status_code >= 400:
        return render_template(
            "index.html",
            default_repo="",
            recent_repos=_list_user_analyses(user_id=user_id, limit=20),
            default_window="30",
            error=f"GitHub user lookup failed: {user_resp.text[:200]}",
        )
    gh_user = user_resp.json()
    gh_login = gh_user.get("login")
    if not gh_login:
        return render_template(
            "index.html",
            default_repo="",
            recent_repos=_list_user_analyses(user_id=user_id, limit=20),
            default_window="30",
            error="Could not resolve GitHub username from OAuth response.",
        )

    try:
        _upsert_github_connection(user_id=user_id, github_login=gh_login, access_token=access_token)
    except Exception as exc:
        return render_template(
            "index.html",
            default_repo="",
            recent_repos=_list_user_analyses(user_id=user_id, limit=20),
            default_window="30",
            error=str(exc),
        )

    return redirect(url_for("index"))


@app.post("/disconnect/github")
@login_required
def github_disconnect():
    user_id = _current_user_id()
    assert user_id is not None
    _delete_github_connection(user_id)
    return redirect(url_for("index"))


@app.get("/")
@login_required
def index():
    ensure_schema()
    _cleanup_old_jobs()
    user_id = _current_user_id()
    assert user_id is not None
    return render_template(
        "index.html",
        default_repo="",
        recent_repos=_list_user_analyses(user_id=user_id, limit=20),
        default_window="30",
        error=None,
    )


@app.post("/analyze")
@login_required
def analyze_repo():
    user_id = _current_user_id()
    assert user_id is not None
    github_connection = _get_github_connection(user_id)
    github_token = None
    if github_connection:
        try:
            github_token = _decrypt_token(github_connection["token_encrypted"])
        except Exception:
            github_token = None

    repo_input = request.form.get("repo", "").strip()
    analysis_window = request.form.get("analysis_window", "30").strip()
    if not repo_input:
        return render_template(
            "index.html",
            default_repo="",
            recent_repos=_list_user_analyses(user_id=user_id, limit=20),
            default_window=analysis_window,
            error="Repository is required. Use owner/repo format.",
        )

    try:
        job_id = _start_analysis_job(
            user_id=user_id,
            repo_input=repo_input,
            analysis_window=analysis_window,
            github_token=github_token,
        )
    except Exception as exc:
        return render_template(
            "index.html",
            default_repo=repo_input,
            recent_repos=_list_user_analyses(user_id=user_id, limit=20),
            default_window=analysis_window,
            error=str(exc),
        )

    return redirect(url_for("analyze_progress", job_id=job_id))


@app.get("/analyze/<job_id>")
@login_required
def analyze_progress(job_id: str):
    with jobs_lock:
        job = jobs.get(job_id)
    if not job:
        return redirect(url_for("index"))
    if int(job.get("user_id", -1)) != int(_current_user_id() or -1):
        return Response("Forbidden", status=403)
    return render_template(
        "analyze.html",
        job_id=job_id,
        repo_name=job["repo"],
        analysis_window=job.get("analysis_window", "30"),
    )


@app.get("/api/jobs/<job_id>")
@login_required
def job_status(job_id: str):
    with jobs_lock:
        job = jobs.get(job_id)
    if not job:
        return jsonify({"error": "Job not found"}), 404
    if int(job.get("user_id", -1)) != int(_current_user_id() or -1):
        return jsonify({"error": "Forbidden"}), 403
    return jsonify(job)


@app.get("/repo/<owner>/<repo>")
@login_required
def repo_view(owner: str, repo: str):
    user_id = _current_user_id()
    assert user_id is not None

    full_name = f"{owner}/{repo}"
    repo_row = get_repo_by_full_name(full_name)
    if not repo_row:
        return render_template(
            "index.html",
            default_repo=full_name,
            recent_repos=_list_user_analyses(user_id=user_id, limit=20),
            default_window="30",
            error=f"No local data for {full_name}. Run Analyze first.",
        )
    if not _user_can_access_repo(user_id=user_id, repo_id=int(repo_row["id"])):
        return render_template(
            "index.html",
            default_repo="",
            recent_repos=_list_user_analyses(user_id=user_id, limit=20),
            default_window="30",
            error="You do not have access to this repository analysis from your account.",
        )

    leaderboard = get_contributor_leaderboard(repo_id=repo_row["id"], limit=100)
    pro_insights = get_pro_insights(repo_id=repo_row["id"], leaderboard=leaderboard)
    velocity_trend = get_velocity_trend(repo_id=repo_row["id"], weeks=10)
    return render_template(
        "repo.html",
        repo=repo_row,
        leaderboard=leaderboard,
        pro_insights=pro_insights,
        velocity_trend=velocity_trend,
    )


@app.get("/repo/<owner>/<repo>/leaderboard.xlsx")
@login_required
def download_leaderboard(owner: str, repo: str):
    user_id = _current_user_id()
    assert user_id is not None

    full_name = f"{owner}/{repo}"
    repo_row = get_repo_by_full_name(full_name)
    if not repo_row:
        return Response("Repository not found.", status=404)
    if not _user_can_access_repo(user_id=user_id, repo_id=int(repo_row["id"])):
        return Response("Forbidden", status=403)

    leaderboard = get_contributor_leaderboard(repo_id=repo_row["id"], limit=10000)
    df = pd.DataFrame(leaderboard)
    out = BytesIO()
    with pd.ExcelWriter(out, engine="openpyxl") as writer:
        df.to_excel(writer, index=False, sheet_name="ContributorLeaderboard")
    out.seek(0)
    filename = f"{owner}_{repo}_contributor_leaderboard.xlsx"
    return send_file(
        out,
        as_attachment=True,
        download_name=filename,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )


@app.get("/api/repo/<owner>/<repo>")
@login_required
def repo_api(owner: str, repo: str):
    user_id = _current_user_id()
    assert user_id is not None
    full_name = f"{owner}/{repo}"
    repo_row = get_repo_by_full_name(full_name)
    if not repo_row:
        return jsonify({"error": "Repository not ingested locally yet."}), 404
    if not _user_can_access_repo(user_id=user_id, repo_id=int(repo_row["id"])):
        return jsonify({"error": "Forbidden"}), 403
    leaderboard = get_contributor_leaderboard(repo_id=repo_row["id"], limit=100)
    pro_insights = get_pro_insights(repo_id=repo_row["id"], leaderboard=leaderboard)
    velocity_trend = get_velocity_trend(repo_id=repo_row["id"], weeks=10)
    return jsonify(
        {
            "repository": repo_row,
            "leaderboard": leaderboard,
            "pro_insights": pro_insights,
            "velocity_trend": velocity_trend,
        }
    )


if __name__ == "__main__":
    ensure_schema()
    port: int = int(os.getenv("PORT", "5000"))
    debug: bool = os.getenv("FLASK_DEBUG", "0") == "1"
    app.run(host="0.0.0.0", port=port, debug=debug)
