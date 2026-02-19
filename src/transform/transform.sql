DROP TABLE IF EXISTS contributor_analytics;

CREATE TABLE contributor_analytics AS
WITH
commit_counts AS (
  SELECT author_login AS author, COUNT(*)::int AS commits
  FROM commits_raw
  WHERE author_login IS NOT NULL
  GROUP BY author_login
),
pr_counts AS (
  SELECT author_login AS author, COUNT(*)::int AS prs
  FROM pulls_raw
  WHERE author_login IS NOT NULL
  GROUP BY author_login
),
comment_counts AS (
  SELECT author_login AS author, COUNT(*)::int AS comments
  FROM comments_raw
  WHERE author_login IS NOT NULL
  GROUP BY author_login
),
review_counts AS (
  SELECT reviewer_login AS author, COUNT(*)::int AS reviews
  FROM reviews_raw
  WHERE reviewer_login IS NOT NULL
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
  SELECT
    *,
    LEAST((commits * 5) + (prs * 10) + (comments * 2) + (reviews * 3), 100)::int AS score
  FROM base
),
tiered AS (
  SELECT
    *,
    CASE
      WHEN (commits + prs) >= 20 THEN 'core'
      WHEN (commits + prs) >= 5  THEN 'active'
      WHEN (commits + prs) >= 1  THEN 'contributor'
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
  author, commits, prs, comments, reviews, score, tier, overall_rank, tier_rank, percentile
FROM ranked;
