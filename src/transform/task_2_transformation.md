# Task 2 - Transformation

## Task summary
This task builds the final contributor analytics dataset by joining ingested data.

Final table: `contributor_analytics`

Columns:
- `author`
- `commits`
- `prs`
- `comments`
- `reviews`
- `score`
- `tier`
- `overall_rank`
- `tier_rank`
- `percentile`

Scoring:
- `raw_score = (commits * 5) + (prs * 10) + (comments * 2) + (reviews * 3)`
- `score = min(raw_score, 100)`

## Reasoning
- CTE-based SQL keeps the logic clear step by step.
- `UNION` across sources ensures no contributor is missed.
- `COALESCE` avoids null problems in scoring.
- Window functions give consistent rank and percentile output.
- One SQL file is easy to rerun and verify.
