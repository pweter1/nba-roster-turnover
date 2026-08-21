# Do NBA Teams That Trade More Players Win More Games?

An ETL pipeline that pulls historical NBA roster and game data, calculates how much each team's roster changes year to year, and compares that against how many games they win — to see whether shaking up a roster actually pays off.

## Why This Project

"Blow it up and rebuild" vs. "stay the course" is a constant debate in sports. This project uses real historical data to check: do teams that trade and swap players more often actually win more, or does roster stability matter more than fans think?

## Architecture

```
balldontlie.io API (teams, games, player game logs)
        │
        ▼
   AWS S3 (raw data lake)
        │
        ▼
  Databricks + Apache Spark (calculate turnover, join with wins)
        │
        ▼
     Snowflake (data warehouse)
        │
        ▼
  Roster Turnover vs. Win Rate Analysis
```

## Pipeline Stages

**1. Extract** — Pull every team, every game result, and every player's game-by-game stat line for each season from the balldontlie NBA API, and land it as raw files in an AWS S3 data lake. The API has no historical roster list, so a season's roster is reconstructed from which players actually logged minutes for each team.

**2. Transform** — Using Databricks and Apache Spark, work out how much each team's roster changed from one season to the next, then join that against each team's win/loss record for the same season.

**3. Load** — Push the finished table — one row per team per season, with its roster-change rate and its win rate side by side — into a Snowflake data warehouse, where it can be queried with plain SQL.

**4. Orchestrate** — Use Apache Airflow to run the whole pipeline on a schedule, so that when a new season finishes, its data flows through extract, transform, and load without anyone touching it by hand.

## Running This Project

```bash
# 1. Clone and enter the repo
git clone https://github.com/pweter1/nba-roster-turnover.git
cd nba-roster-turnover

# 2. Create and activate a virtual environment
python3 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Add your balldontlie API key
cp .env.example .env
# then open .env and paste in your key

# 5. Run the extract stage
python extract_games.py          # teams + game results
python extract_stats.py          # player game logs (used to derive rosters)
python s3_upload.py              # push raw data to S3
```

A free balldontlie account gives you an API key. Pulling the full player game logs uses their paid ALL-STAR tier, which is a low monthly cost and can be cancelled once the data is downloaded.

## Project Status

🚧 In progress

- ✅ **Extract** — pulling teams, games, and player logs into S3 — built and running
- ⬜ **Transform** — Spark job for roster turnover + win-rate join — not yet built
- ⬜ **Load** — Snowflake warehouse — not yet built
- ⬜ **Orchestrate** — Airflow scheduling — not yet built

## Future Improvements

- Break down turnover by player role (starters vs. bench) to see if it matters more
- Add a simple interactive chart to explore results by team
- Compare turnover trends before and after major trade deadlines
