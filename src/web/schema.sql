CREATE TABLE IF NOT EXISTS repositories (
  id BIGSERIAL PRIMARY KEY,
  full_name TEXT NOT NULL UNIQUE,
  owner TEXT NOT NULL,
  name TEXT NOT NULL,
  html_url TEXT,
  description TEXT,
  stargazers_count INTEGER,
  forks_count INTEGER,
  open_issues_count INTEGER,
  default_branch TEXT,
  pushed_at TIMESTAMPTZ,
  last_ingested_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS repo_commits_raw (
  repo_id BIGINT NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
  sha TEXT NOT NULL,
  author_login TEXT,
  commit_date TIMESTAMPTZ,
  raw JSONB NOT NULL,
  PRIMARY KEY (repo_id, sha)
);

CREATE INDEX IF NOT EXISTS idx_repo_commits_raw_repo_author
  ON repo_commits_raw (repo_id, author_login);

CREATE TABLE IF NOT EXISTS repo_pulls_raw (
  repo_id BIGINT NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
  id BIGINT NOT NULL,
  number INTEGER NOT NULL,
  author_login TEXT,
  created_at TIMESTAMPTZ,
  raw JSONB NOT NULL,
  PRIMARY KEY (repo_id, id),
  UNIQUE (repo_id, number)
);

CREATE INDEX IF NOT EXISTS idx_repo_pulls_raw_repo_author
  ON repo_pulls_raw (repo_id, author_login);

CREATE TABLE IF NOT EXISTS repo_comments_raw (
  repo_id BIGINT NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
  id BIGINT NOT NULL,
  author_login TEXT,
  created_at TIMESTAMPTZ,
  raw JSONB NOT NULL,
  PRIMARY KEY (repo_id, id)
);

CREATE INDEX IF NOT EXISTS idx_repo_comments_raw_repo_author
  ON repo_comments_raw (repo_id, author_login);

CREATE TABLE IF NOT EXISTS repo_reviews_raw (
  repo_id BIGINT NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
  id BIGINT NOT NULL,
  pull_number INTEGER NOT NULL,
  reviewer_login TEXT,
  submitted_at TIMESTAMPTZ,
  raw JSONB NOT NULL,
  PRIMARY KEY (repo_id, id)
);

CREATE INDEX IF NOT EXISTS idx_repo_reviews_raw_repo_reviewer
  ON repo_reviews_raw (repo_id, reviewer_login);

CREATE TABLE IF NOT EXISTS repo_contributor_analytics (
  repo_id BIGINT NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
  author TEXT NOT NULL,
  commits INTEGER NOT NULL,
  prs INTEGER NOT NULL,
  comments INTEGER NOT NULL,
  reviews INTEGER NOT NULL,
  score INTEGER NOT NULL,
  tier TEXT NOT NULL,
  overall_rank INTEGER NOT NULL,
  tier_rank INTEGER NOT NULL,
  percentile NUMERIC(5, 2) NOT NULL,
  PRIMARY KEY (repo_id, author)
);

CREATE INDEX IF NOT EXISTS idx_repo_contributor_analytics_repo_score
  ON repo_contributor_analytics (repo_id, score DESC, author ASC);

CREATE TABLE IF NOT EXISTS web_users (
  id BIGSERIAL PRIMARY KEY,
  username TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS user_analysis_runs (
  id BIGSERIAL PRIMARY KEY,
  user_id BIGINT NOT NULL REFERENCES web_users(id) ON DELETE CASCADE,
  repo_id BIGINT NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
  analysis_window TEXT NOT NULL,
  ingested JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_user_analysis_runs_user_created
  ON user_analysis_runs (user_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_user_analysis_runs_user_repo
  ON user_analysis_runs (user_id, repo_id);

CREATE TABLE IF NOT EXISTS user_github_connections (
  user_id BIGINT PRIMARY KEY REFERENCES web_users(id) ON DELETE CASCADE,
  github_login TEXT NOT NULL,
  token_encrypted TEXT NOT NULL,
  connected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
