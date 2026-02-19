# Database Setup (Deployment-Ready)

## 1) Local SQL database with Docker
Run PostgreSQL locally:

```bash
docker compose up -d
```

This starts Postgres on `localhost:5432`.

## 2) Configure environment
Copy `.env.example` to `.env` and set either:

1. `DATABASE_URL` (recommended), or
2. `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`.

Example:

```env
DATABASE_URL=postgresql://postgres:postgres@localhost:5432/github_pipeline
```

## 3) Run app

```bash
python -m src.web.app
```

The web app auto-runs schema setup via `ensure_schema()`.

## 4) Deploy later (managed SQL)
For cloud deployment, point only `DATABASE_URL` to your managed PostgreSQL instance:

```env
DATABASE_URL=postgresql://<user>:<pass>@<host>:5432/<db>?sslmode=require
```

No code changes are required.
