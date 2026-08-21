"""Extract stage (part 1): teams + season-by-season game results.

Uses only FREE-tier endpoints (/teams, /games). Writes raw JSON to
data/raw/, partitioned by season — the same layout we'll mirror in S3:

    data/raw/teams/teams.json
    data/raw/games/season=2018/games.json
    ...

Roster extraction lives in extract_stats.py (needs ALL-STAR tier).

Run:  BDL_SECONDS_BETWEEN_REQUESTS=13 python extract_games.py
"""

from dotenv import load_dotenv
load_dotenv()

import json
from pathlib import Path

from bdl_client import BDLClient

# NBA seasons to pull. balldontlie labels a season by its start year,
# so 2018 = the 2018-19 season. Adjust the range as you like — note the
# free tier's 5 req/min limit means ~3 min per season of games.
SEASONS = list(range(2015, 2025))

RAW_DIR = Path("data/raw")


def save_json(records: list | dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(records, indent=2))
    print(f"  wrote {path}")


def extract_teams(client: BDLClient) -> None:
    print("Extracting teams...")
    payload = client.get("teams")
    save_json(payload["data"], RAW_DIR / "teams" / "teams.json")


def extract_games(client: BDLClient) -> None:
    for season in SEASONS:
        out_path = RAW_DIR / "games" / f"season={season}" / "games.json"
        if out_path.exists():
            print(f"Season {season}: already extracted, skipping")
            continue
        print(f"Extracting games for season {season}...")
        games = client.get_paginated(
            "games",
            params={"seasons[]": season, "postseason": "false"},
        )
        save_json(games, out_path)


if __name__ == "__main__":
    client = BDLClient()
    extract_teams(client)
    extract_games(client)
    print("Done. Raw data in", RAW_DIR.resolve())
