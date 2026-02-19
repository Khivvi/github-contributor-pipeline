import os

import psycopg2


def env_required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


def db_conn():
    database_url = os.getenv("DATABASE_URL", "").strip()
    if database_url:
        return psycopg2.connect(database_url)
    return psycopg2.connect(
        host=env_required("DB_HOST"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=env_required("DB_NAME"),
        user=env_required("DB_USER"),
        password=env_required("DB_PASSWORD"),
        sslmode=os.getenv("DB_SSLMODE", "prefer"),
    )
