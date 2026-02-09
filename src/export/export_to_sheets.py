import os
import pandas as pd
import psycopg2
from dotenv import load_dotenv

import gspread
from google.oauth2.service_account import Credentials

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


def read_analytics_df() -> pd.DataFrame:
    sql = """
    SELECT author, commits, prs, comments, reviews, score, tier, overall_rank, tier_rank, percentile
    FROM contributor_analytics
    ORDER BY score DESC, author ASC;
    """
    with db_conn() as conn:
        df = pd.read_sql(sql, conn)
    return df


def export_df_to_google_sheet(df: pd.DataFrame):
    sheet_id = env_required("GOOGLE_SHEET_ID")
    worksheet_name = os.getenv("GOOGLE_WORKSHEET_NAME", "contributor_analytics")
    sa_path = env_required("GOOGLE_SERVICE_ACCOUNT_JSON")

    scopes = [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ]
    creds = Credentials.from_service_account_file(sa_path, scopes=scopes)
    gc = gspread.authorize(creds)

    sh = gc.open_by_key(sheet_id)

    try:
        ws = sh.worksheet(worksheet_name)
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(title=worksheet_name, rows="1000", cols="20")

    ws.clear()

    values = [df.columns.tolist()] + df.astype(object).where(pd.notnull(df), "").values.tolist()
    ws.update(values)

    print(f"Exported {len(df)} rows to Google Sheet tab: {worksheet_name}")


def run_export():
    df = read_analytics_df()
    export_df_to_google_sheet(df)


if __name__ == "__main__":
    run_export()
