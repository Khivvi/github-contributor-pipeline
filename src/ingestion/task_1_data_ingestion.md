# Task 1 - Data Ingestion

## Task summary
This task ingests contributor activity data from GitHub API for `apache/airflow`.

Endpoints used:
- `/repos/apache/airflow/commits`
- `/repos/apache/airflow/pulls`
- `/repos/apache/airflow/pulls/comments`
- `/repos/apache/airflow/pulls/{pull_number}/reviews`

Each endpoint is stored in a separate raw table:
- `commits_raw`
- `pulls_raw`
- `comments_raw`
- `reviews_raw`

After ingestion, row counts are printed for each table.

## Reasoning
- Separate raw tables keep ingestion clean and easy to validate.
- Pagination is needed to fetch full data, not just first page.
- Retry and rate-limit handling make the pipeline more stable.
- Upsert makes reruns safe and avoids duplicate issues.
- Keeping raw JSON helps for debugging and future metrics.
