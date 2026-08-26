# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Transform Stage — Roster Turnover vs. Win Rate
# MAGIC
# MAGIC The heart of the project. Reads the raw player game logs from S3, derives
# MAGIC each team's roster per season, measures how much each roster changed year
# MAGIC over year, and joins that against win rate — producing the final table that
# MAGIC answers: **do teams that churn their rosters more actually win more?**
# MAGIC
# MAGIC Run `transform_win_rates` first — this notebook joins to the `nba_win_rates`
# MAGIC table it produces.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration
# MAGIC
# MAGIC ⚠️ Paste your AWS keys below to run (same keys as the other notebook).
# MAGIC **Delete both values before exporting or sharing this notebook.**

# COMMAND ----------

AWS_ACCESS_KEY_ID = "PASTE_YOUR_ACCESS_KEY_HERE"       # starts with AKIA...
AWS_SECRET_ACCESS_KEY = "PASTE_YOUR_SECRET_KEY_HERE"
AWS_REGION = "us-east-2"
S3_BUCKET = "nba-roster-turnover-pweter1-518040092479-us-east-2-an"
STATS_PREFIX = "raw/player_stats/"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Derive rosters from the raw stat lines (boto3)
# MAGIC
# MAGIC The stats files are large (~466 MB total), but the only thing we need from
# MAGIC them is the **distinct** set of (season, team, player). So we stream each
# MAGIC file line by line and collect distinct triples into a set — memory stays
# MAGIC tiny no matter how big the raw data is.
# MAGIC
# MAGIC Key detail: a player's team for a given game is `team.id` on the stat line,
# MAGIC **not** `player.team_id` (which is their *current* team and would misplace
# MAGIC every traded player). Season comes from `game.season`.

# COMMAND ----------

import json
import boto3

s3 = boto3.client(
    "s3",
    aws_access_key_id=AWS_ACCESS_KEY_ID,
    aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    region_name=AWS_REGION,
)

paginator = s3.get_paginator("list_objects_v2")
keys = []
for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=STATS_PREFIX):
    for obj in page.get("Contents", []):
        if obj["Key"].endswith(".jsonl"):
            keys.append(obj["Key"])
print(f"Found {len(keys)} stats files")

roster_triples = set()   # (season, team_id, player_id)
bad_lines = 0
for key in sorted(keys):
    body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"]
    count = 0
    for raw in body.iter_lines():
        if not raw:
            continue
        try:
            obj = json.loads(raw)
            game = obj.get("game") or {}
            team = obj.get("team") or {}
            player = obj.get("player") or {}
            season, team_id, player_id = game.get("season"), team.get("id"), player.get("id")
            if season is None or team_id is None or player_id is None:
                bad_lines += 1
                continue
            roster_triples.add((int(season), int(team_id), int(player_id)))
            count += 1
        except json.JSONDecodeError:
            bad_lines += 1
    print(f"  {key}: {count} stat lines")

print(f"\nDistinct (season, team, player) roster spots: {len(roster_triples)}")
print(f"Skipped malformed lines: {bad_lines}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Compute roster turnover per team per season (Spark)
# MAGIC
# MAGIC Turnover for a team in a season = the fraction of that season's roster that
# MAGIC was **not** on the same team the previous season. The earliest season has no
# MAGIC prior year, so it's dropped as a baseline (expected, not a bug).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, LongType

schema = StructType([
    StructField("season", IntegerType()),
    StructField("team_id", LongType()),
    StructField("player_id", LongType()),
])
roster = spark.createDataFrame(list(roster_triples), schema).distinct()

# Previous-season roster: shift each season forward by 1 so it lines up with "this" season
prev = roster.select(
    (F.col("season") + 1).alias("season"),
    F.col("team_id"),
    F.col("player_id").alias("prev_player_id"),
)

# Mark each current-roster player as retained (1) if they were on the same team last season
retained = (
    roster.alias("r")
    .join(
        prev.alias("p"),
        (F.col("r.season") == F.col("p.season"))
        & (F.col("r.team_id") == F.col("p.team_id"))
        & (F.col("r.player_id") == F.col("p.prev_player_id")),
        "left",
    )
    .select(
        F.col("r.season"), F.col("r.team_id"),
        F.when(F.col("p.prev_player_id").isNotNull(), 1).otherwise(0).alias("retained"),
    )
)

# Only keep team-seasons that actually have a prior season to compare against
prev_seasons = prev.select("season", "team_id").distinct()

turnover = (
    retained.groupBy("season", "team_id")
    .agg(
        F.count("*").alias("roster_size"),
        F.sum("retained").alias("retained_count"),
    )
    .join(prev_seasons, ["season", "team_id"], "inner")
    .withColumn(
        "turnover_rate",
        F.round(1 - F.col("retained_count") / F.col("roster_size"), 3),
    )
)
print("Team-seasons with a turnover figure:", turnover.count())
display(turnover.orderBy(F.col("turnover_rate").desc()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Join turnover to win rate — the final table
# MAGIC
# MAGIC One row per team per season, with its roster-turnover rate and its win rate
# MAGIC side by side. This is the table the whole pipeline exists to produce.

# COMMAND ----------

win_rates = spark.table("nba_win_rates")

final = (
    turnover.join(win_rates, ["season", "team_id"], "inner")
    .select(
        "season",
        "team",           # abbreviation, from win_rates
        "team_id",
        "roster_size",
        "turnover_rate",
        "games_played",
        "wins",
        "win_rate",
    )
    .orderBy("season", F.col("turnover_rate").desc())
)

display(final)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Save the final table + a first look at the answer

# COMMAND ----------

final.write.mode("overwrite").saveAsTable("nba_turnover_vs_winrate")
print("Saved table: nba_turnover_vs_winrate")
print("Rows:", spark.table("nba_turnover_vs_winrate").count())

# A quick correlation across all team-seasons: does more turnover track with more winning?
corr = final.stat.corr("turnover_rate", "win_rate")
print(f"\nCorrelation (turnover_rate vs win_rate): {corr:.3f}")
print("Near 0 = little relationship. Negative = more churn tends to mean fewer wins.")

# COMMAND ----------

# ============================================================================
# EXPORT CELL — add this as a NEW cell at the BOTTOM of your transform_turnover
# notebook, then run just this cell. It writes the final 270-row table to S3
# as a single CSV, where load_snowflake.py will pick it up.
# (Uses the same AWS keys already in this notebook's Configuration cell.)
# ============================================================================

import io
import boto3

# Pull the final table back as pandas (270 rows — tiny)
final_pdf = spark.table("nba_turnover_vs_winrate").toPandas()

# Write it to a CSV in memory
buffer = io.StringIO()
final_pdf.to_csv(buffer, index=False)

# Upload to S3 under a "processed/" prefix (separate from raw/)
s3_out = boto3.client(
    "s3",
    aws_access_key_id="PASTE_YOUR_ACCESS_KEY_HERE",
    aws_secret_access_key="PASTE_YOUR_SECRET_KEY_HERE",
    region_name="us-east-2",
)
OUT_KEY = "processed/turnover_vs_winrate.csv"
s3_out.put_object(Bucket="nba-roster-turnover-pweter1-518040092479-us-east-2-an", Key=OUT_KEY, Body=buffer.getvalue().encode("utf-8"))

print(f"Exported {len(final_pdf)} rows to s3://{"nba-roster-turnover-pweter1-518040092479-us-east-2-an"}/{OUT_KEY}")