# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Transform Stage — Win Rate per Team per Season
# MAGIC
# MAGIC Reads the raw games data from the S3 data lake, and uses Spark to compute
# MAGIC each team's regular-season win rate for every season.
# MAGIC
# MAGIC This is the first half of the Transform stage. The second half (roster
# MAGIC turnover) is added once the player-stats data is extracted, then joined
# MAGIC to this table.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration
# MAGIC
# MAGIC ⚠️ Paste your AWS keys below to run. These are the same keys from your `.env`.
# MAGIC **If you ever export or share this notebook, delete the two key values first** —
# MAGIC they should not travel with the file. (A later hardening step replaces this
# MAGIC with Databricks secrets so keys never sit in a cell.)

# COMMAND ----------

AWS_ACCESS_KEY_ID = "PASTE_YOUR_ACCESS_KEY_HERE"       # starts with AKIA...
AWS_SECRET_ACCESS_KEY = "PASTE_YOUR_SECRET_KEY_HERE"
AWS_REGION = "us-east-2"
S3_BUCKET = "nba-roster-turnover-pweter1-518040092479-us-east-2-an"
GAMES_PREFIX = "raw/games/"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Pull the raw games from S3 (boto3)
# MAGIC
# MAGIC List every `games.json` under `raw/games/`, download it, and flatten each
# MAGIC game into a flat row. Only completed ("Final") games are counted.

# COMMAND ----------

import json
import boto3

s3 = boto3.client(
    "s3",
    aws_access_key_id=AWS_ACCESS_KEY_ID,
    aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    region_name=AWS_REGION,
)

# Find all games.json files under the prefix (one per season)
paginator = s3.get_paginator("list_objects_v2")
keys = []
for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=GAMES_PREFIX):
    for obj in page.get("Contents", []):
        if obj["Key"].endswith("games.json"):
            keys.append(obj["Key"])

print(f"Found {len(keys)} season files:")
for k in sorted(keys):
    print("  ", k)

# Download + flatten every game into (season, home..., visitor...) tuples
def flatten_games(games):
    rows = []
    for g in games:
        if g.get("status") != "Final":
            continue
        rows.append((
            int(g["season"]),
            int(g["home_team"]["id"]), g["home_team"]["abbreviation"], int(g["home_team_score"]),
            int(g["visitor_team"]["id"]), g["visitor_team"]["abbreviation"], int(g["visitor_team_score"]),
        ))
    return rows

all_rows = []
for key in keys:
    body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    games = json.loads(body)
    all_rows.extend(flatten_games(games))

print(f"\nTotal completed games loaded: {len(all_rows)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Build a Spark DataFrame
# MAGIC
# MAGIC An explicit schema keeps types predictable (no guessing from the data).

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, LongType, IntegerType, StringType

schema = StructType([
    StructField("season", IntegerType()),
    StructField("home_team_id", LongType()),
    StructField("home_team_abbr", StringType()),
    StructField("home_team_score", IntegerType()),
    StructField("visitor_team_id", LongType()),
    StructField("visitor_team_abbr", StringType()),
    StructField("visitor_team_score", IntegerType()),
])

games_df = spark.createDataFrame(all_rows, schema)
print(f"Rows in games_df: {games_df.count()}")
display(games_df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Compute win rate per team per season
# MAGIC
# MAGIC Each game is split into two team-perspective rows (home and visitor), so a
# MAGIC team gets credit for every game it played. Then group by team + season and
# MAGIC divide wins by games played.

# COMMAND ----------

from pyspark.sql import functions as F

home = games_df.select(
    F.col("season"),
    F.col("home_team_id").alias("team_id"),
    F.col("home_team_abbr").alias("team"),
    (F.col("home_team_score") > F.col("visitor_team_score")).cast("int").alias("won"),
)
away = games_df.select(
    F.col("season"),
    F.col("visitor_team_id").alias("team_id"),
    F.col("visitor_team_abbr").alias("team"),
    (F.col("visitor_team_score") > F.col("home_team_score")).cast("int").alias("won"),
)
team_games = home.unionByName(away)

win_rates = (
    team_games.groupBy("season", "team_id", "team")
    .agg(
        F.count("*").alias("games_played"),
        F.sum("won").alias("wins"),
    )
    .withColumn("win_rate", F.round(F.col("wins") / F.col("games_played"), 3))
    .orderBy("season", F.col("win_rate").desc())
)

display(win_rates)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Save the result as a table
# MAGIC
# MAGIC Persists `win_rates` so the roster-turnover stage can join to it later.
# MAGIC Find it afterward under **Catalog** in the left sidebar.

# COMMAND ----------

win_rates.write.mode("overwrite").saveAsTable("nba_win_rates")
print("Saved table: nba_win_rates")
print("Row count:", spark.table("nba_win_rates").count())