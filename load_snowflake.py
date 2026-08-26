"""Load stage: push the final turnover-vs-winrate table into Snowflake.

Reads the processed CSV that the Databricks notebook wrote to S3, loads it
into the Snowflake data warehouse, and runs a couple of verification queries
so you can see the data landed.

This is the "L" in ETL and the final destination of the pipeline. It's a
standalone script (not a notebook) so Airflow can run it as a task later.

Setup:  pip install snowflake-connector-python pandas boto3 python-dotenv
Run:    python load_snowflake.py
"""

import io
import os

import boto3
import pandas as pd
from dotenv import load_dotenv

import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

load_dotenv()

# --- Where the processed data lives in S3 (written by the Databricks export) ---
S3_BUCKET = os.environ["NBA_S3_BUCKET"]
PROCESSED_KEY = "processed/turnover_vs_winrate.csv"

TABLE_NAME = "TURNOVER_VS_WINRATE"


def read_from_s3() -> pd.DataFrame:
    """Download the processed CSV from S3 into a pandas DataFrame."""
    s3 = boto3.client("s3", region_name=os.environ.get("AWS_DEFAULT_REGION"))
    body = s3.get_object(Bucket=S3_BUCKET, Key=PROCESSED_KEY)["Body"].read()
    df = pd.read_csv(io.BytesIO(body))
    # Snowflake unquoted identifiers are UPPERCASE — uppercase the columns so
    # queries can use clean names (SELECT WIN_RATE ...) without double quotes.
    df.columns = [c.upper() for c in df.columns]
    print(f"Read {len(df)} rows from s3://{S3_BUCKET}/{PROCESSED_KEY}")
    return df


def connect():
    """Open a Snowflake connection from .env settings."""
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
        role=os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
    )


def main():
    df = read_from_s3()

    conn = connect()
    try:
        # Load the DataFrame. auto_create_table builds the table from the
        # DataFrame's columns/types; overwrite replaces it on re-runs so the
        # script is idempotent (safe to run again without duplicating rows).
        success, n_chunks, n_rows, _ = write_pandas(
            conn,
            df,
            table_name=TABLE_NAME,
            auto_create_table=True,
            overwrite=True,
        )
        print(f"Loaded {n_rows} rows into {TABLE_NAME} (success={success})")

        # --- Verification queries (this is the SQL exercising the warehouse) ---
        cur = conn.cursor()

        cur.execute(f"SELECT COUNT(*) FROM {TABLE_NAME}")
        print("\nRow count in Snowflake:", cur.fetchone()[0])

        print("\nHighest-turnover team-seasons:")
        cur.execute(f"""
            SELECT SEASON, TEAM, TURNOVER_RATE, WIN_RATE
            FROM {TABLE_NAME}
            ORDER BY TURNOVER_RATE DESC
            LIMIT 5
        """)
        for row in cur.fetchall():
            print(f"  {row[0]} {row[1]}: turnover={row[2]}, win_rate={row[3]}")

        print("\nAverage win rate for high- vs low-turnover team-seasons:")
        cur.execute(f"""
            SELECT
              CASE WHEN TURNOVER_RATE >= 0.5 THEN 'high turnover (>=0.5)'
                   ELSE 'low turnover (<0.5)' END AS bucket,
              ROUND(AVG(WIN_RATE), 3) AS avg_win_rate,
              COUNT(*) AS team_seasons
            FROM {TABLE_NAME}
            GROUP BY 1
            ORDER BY 1
        """)
        for row in cur.fetchall():
            print(f"  {row[0]}: avg_win_rate={row[1]} across {row[2]} team-seasons")

        cur.close()
    finally:
        conn.close()
    print("\nDone. Your final table lives in Snowflake as "
          f"{os.environ['SNOWFLAKE_DATABASE']}.{os.environ['SNOWFLAKE_SCHEMA']}.{TABLE_NAME}")


if __name__ == "__main__":
    main()
