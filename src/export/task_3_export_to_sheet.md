# Task 3 - Export to Sheet

## Task summary
This task exports `contributor_analytics` to Google Sheets.

Flow:
- Read final table from Postgres into a DataFrame.
- Authenticate with Google service account.
- Open sheet and worksheet.
- Create worksheet if missing.
- Clear old data and write latest data.

