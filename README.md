# Do NBA teams that trade more players win more games?

The short answer from the data: no, not really. Actually, it makes it a tiny bit worse.

Commentators and fans are always talking about the "blow it up and rebuild" strat. So I wanted to check it with actual data instead of vibes. I built a pipeline that pulls ten seasons of NBA data and calculate how much each team's roster changed from one year to the next. Then, I would see if that lines that up against how many games they won.

## What I found

Across the 2015–2024 seasons, roster turnover and win rate have a moderate negative correlation, about -0.31. Put more simply:

- Teams that kept most of their roster (turnover under 50%) won about 55% of their games on average.
- Teams that churned half their roster or more won about 47%.

So stability edges out teardown. The big caveat, and I think this is the actual story, is that it's probably backwards from how it sounds: bad teams lose and then rebuild, so losing likely drives turnover more than turnover drives losing. There are exceptions too. The 2017 Celtics turned over 80% of their roster and still won 67% of their games, so it's a tendency, not a rule.

## Stack

- **Python** for the extraction and load scripts
- **AWS S3** as the raw data lake
- **Databricks + Apache Spark** for the transformations
- **Snowflake** as the final warehouse
- **SQL** for the analysis queries

Data comes from [balldontlie.io](https://www.balldontlie.io/), a public NBA API. One thing to know if you're reproducing this: the free tier covers teams and games, but pulling player game logs needs their ALL-STAR plan ($10/mo), and those logs are how I reconstructed rosters. There's no historical roster endpoint, so I defined a team's roster for a season as everyone who logged minutes for them that year. That comes from the game logs, using the team on each individual stat line rather than the player's current team (which would misplace anyone who'd been traded).

## How it works

Raw data goes to S3, gets transformed by Spark on Databricks, and lands in Snowflake.

**Extract** (`extract_games.py`, `extract_stats.py`) pulls teams, game results, and every player's game log across ten seasons, writing them to local JSON partitioned by season. `s3_upload.py` mirrors that up to an S3 bucket.

**Transform** (the two notebooks in `notebooks/`) runs on Databricks. One notebook reads the games back out of S3 and computes each team's win rate per season. The other derives rosters from the player logs, measures year-over-year turnover, and joins it against the win rates. The result is one row per team per season with its turnover rate and win rate side by side.

**Load** (`load_snowflake.py`) reads that final table from S3 and loads it into Snowflake, then runs a few queries to check it landed.

## Running it

You'll need accounts for balldontlie (API key), AWS, Databricks (free edition), and Snowflake (free trial), with the credentials in a `.env` file. See `.env.example` for the full list of variables.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python extract_games.py     # teams + game results
python extract_stats.py     # player game logs (needs the ALL-STAR plan)
python s3_upload.py         # push raw data to S3

# then run the two notebooks in notebooks/ on Databricks

python load_snowflake.py    # load the final table into Snowflake
```

## A note on orchestration

The original plan had an Apache Airflow stage to schedule all of this. I left it out on purpose. This pipeline really only needs to run once a season, which makes it a weak showcase for what Airflow is actually good at, so I'd rather build orchestration properly in a separate project where a real schedule and cross-service dependencies matter. This repo is the ETL; orchestration gets its own home.

## Things Id add next

- Weight turnover by minutes played, so losing a starter counts more than losing a bench player.
- Measure turnover of production (the points, rebonds, and asists that left the team) instead of just headcount.
- Lag the comparison to see whether this season's churn predicts next season's record, which would help untangle the cause-and-effect problem above.
