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
from dotenv import load_dotenv
from flask import (
    Flask,
    Response,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    send_file,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    from src.common.db import db_conn
except ModuleNotFoundError:
    from common.db import db_conn

try:
    from src.web.constants import BRAND_NAME, PIPELINE_INFO, WINDOW_MAP
except ModuleNotFoundError:
    from web.constants import BRAND_NAME, PIPELINE_INFO, WINDOW_MAP
from src.web.pipeline import (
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
                WITH latest_per_repo AS (
                  SELECT
                    repo_id,
                    MAX(created_at) AS latest_created_at,
                    COUNT(*)::int AS run_count
                  FROM user_analysis_runs
                  WHERE user_id = %s
                  GROUP BY repo_id
                )
                SELECT
                  r.id AS repo_id,
                  r.full_name,
                  r.description,
                  r.stargazers_count,
                  r.forks_count,
                  ar.analysis_window,
                  ar.created_at,
                  l.run_count
                FROM latest_per_repo l
                JOIN user_analysis_runs ar
                  ON ar.user_id = %s
                 AND ar.repo_id = l.repo_id
                 AND ar.created_at = l.latest_created_at
                JOIN repositories r ON r.id = ar.repo_id
                ORDER BY ar.created_at DESC
                LIMIT %s;
                """,
                (user_id, user_id, limit),
            )
            rows = cur.fetchall()
    return [
        {
            "repo_id": int(r[0]),
            "full_name": r[1],
            "description": r[2],
            "stargazers_count": r[3],
            "forks_count": r[4],
            "analysis_window": r[5],
            "created_at": r[6],
            "run_count": r[7],
        }
        for r in rows
    ]


def _delete_local_repo_for_user(user_id: int, repo_id: int) -> bool:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM user_analysis_runs WHERE user_id = %s AND repo_id = %s LIMIT 1;",
                (user_id, repo_id),
            )
            if cur.fetchone() is None:
                return False

            cur.execute(
                "DELETE FROM user_analysis_runs WHERE user_id = %s AND repo_id = %s;",
                (user_id, repo_id),
            )
            cur.execute(
                "SELECT COUNT(*) FROM user_analysis_runs WHERE repo_id = %s;",
                (repo_id,),
            )
            remaining_refs = int(cur.fetchone()[0])
            if remaining_refs == 0:
                cur.execute("DELETE FROM repositories WHERE id = %s;", (repo_id,))
        conn.commit()
    return True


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
    user_id = _current_user_id()
    if user_id is not None:
        user = _get_user_by_id(user_id)
    return {"current_user": user, "brand_name": BRAND_NAME}


def _start_analysis_job(
    user_id: int,
    repo_input: str,
    analysis_window: str = "30",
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


@app.get("/pipeline-info")
@login_required
def pipeline_info():
    return render_template("pipeline_info.html", pipeline_info=PIPELINE_INFO)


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


@app.post("/repo/<owner>/<repo>/delete-local")
@login_required
def delete_local_repo(owner: str, repo: str):
    user_id = _current_user_id()
    assert user_id is not None
    full_name = f"{owner}/{repo}"
    repo_row = get_repo_by_full_name(full_name)
    if not repo_row:
        flash("Repository not found in local storage.", "error")
        return redirect(url_for("index"))
    ok = _delete_local_repo_for_user(user_id=user_id, repo_id=int(repo_row["id"]))
    if not ok:
        flash("You do not have local records for this repository.", "error")
    else:
        flash(f"Deleted local data for {full_name}.", "success")
    return redirect(url_for("index"))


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
