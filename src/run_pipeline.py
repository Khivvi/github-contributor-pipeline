import os
import psycopg2
from dotenv import load_dotenv

from ingestion.ingest_github import run_ingestion
from export.export_to_sheets import run_export

load_dotenv()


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


def run_sql_file(path: str):
    with open(path, "r", encoding="utf-8") as f:
        sql = f.read()

    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()


def print_required_outputs():
    with db_conn() as conn:
        with conn.cursor() as cur:
            print("\n1) Top 10 contributors (by score)")
            cur.execute("""
                SELECT author, commits, prs, comments, reviews, score, tier
                FROM contributor_analytics
                ORDER BY score DESC, author ASC
                LIMIT 10;
            """)
            for row in cur.fetchall():
                print(row)

            print("\n2) Tier distribution (contributor count per tier)")
            cur.execute("""
                SELECT tier, COUNT(*) AS contributor_count
                FROM contributor_analytics
                GROUP BY tier
                ORDER BY
                  CASE tier
                    WHEN 'core' THEN 1
                    WHEN 'active' THEN 2
                    WHEN 'contributor' THEN 3
                    WHEN 'observer' THEN 4
                  END;
            """)
            for row in cur.fetchall():
                print(row)

            print("\n3) Summary: total contributors, min/max score, count achieving max score")
            cur.execute("""
                WITH stats AS (
                  SELECT
                    COUNT(*) AS total_contributors,
                    MIN(score) AS min_score,
                    MAX(score) AS max_score
                  FROM contributor_analytics
                )
                SELECT
                  s.total_contributors,
                  s.min_score,
                  s.max_score,
                  (SELECT COUNT(*) FROM contributor_analytics WHERE score = s.max_score) AS count_achieving_max_score
                FROM stats s;
            """)
            print(cur.fetchone())
            print()


def main():
    print("=== Task 1: Ingestion ===")
    run_ingestion()

    print("=== Task 2: Transformation ===")
    run_sql_file("src/transform/transform.sql")

    print("=== Required Output (print to notebook output) ===")
    print_required_outputs()

    print("=== Task 3: Export to Google Sheets ===")
    run_export()

    print("Pipeline complete.")


if __name__ == "__main__":
    main()
