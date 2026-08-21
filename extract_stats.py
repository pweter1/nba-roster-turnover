"""Extract stage (part 2): player game stats per season (ALL-STAR tier).

Why stats? The API has no historical roster endpoint. We define a
season roster as "every player who logged a stat line for that team
that season" — derived downstream in Spark from these raw stat lines.

Writes raw JSONL (one stat line per row — Spark reads this natively),
partitioned by season, with a cursor checkpoint per season so an
interrupted pull resumes where it left off:

    data/raw/player_stats/season=2018/stats.jsonl
    data/raw/player_stats/season=2018/_checkpoint.json

Run:  python extract_stats.py
"""

from dotenv import load_dotenv
load_dotenv()

import json
from pathlib import Path

from bdl_client import BDLClient

SEASONS = list(range(2015, 2025))  # keep in sync with extract_games.py

RAW_DIR = Path("data/raw")
CHECKPOINT_EVERY_PAGES = 10


def load_checkpoint(path: Path) -> dict:
    if path.exists():
        return json.loads(path.read_text())
    return {"cursor": None, "done": False}


def save_checkpoint(path: Path, cursor, done: bool) -> None:
    path.write_text(json.dumps({"cursor": cursor, "done": done}))


def extract_season_stats(client: BDLClient, season: int) -> None:
    season_dir = RAW_DIR / "player_stats" / f"season={season}"
    season_dir.mkdir(parents=True, exist_ok=True)
    data_path = season_dir / "stats.jsonl"
    ckpt_path = season_dir / "_checkpoint.json"

    ckpt = load_checkpoint(ckpt_path)
    if ckpt["done"]:
        print(f"Season {season}: already extracted, skipping")
        return

    resuming = ckpt["cursor"] is not None
    print(f"Season {season}: {'resuming from cursor ' + str(ckpt['cursor']) if resuming else 'starting'}")

    pages_since_ckpt = 0
    last_cursor = ckpt["cursor"]
    # 'a' append mode: safe when resuming from a checkpoint
    with open(data_path, "a" if resuming else "w") as f:
        pages = client.iter_pages(
            "stats",
            params={"seasons[]": season, "postseason": "false"},
            start_cursor=ckpt["cursor"],
        )
        for page_num, (batch, next_cursor) in enumerate(pages, 1):
            for record in batch:
                f.write(json.dumps(record) + "\n")
            pages_since_ckpt += 1
            if page_num % 20 == 0:
                print(f"  page {page_num} (+{len(batch)} rows)")
            if next_cursor is not None and pages_since_ckpt >= CHECKPOINT_EVERY_PAGES:
                f.flush()
                save_checkpoint(ckpt_path, next_cursor, done=False)
                pages_since_ckpt = 0
            last_cursor = next_cursor

    save_checkpoint(ckpt_path, last_cursor, done=True)
    print(f"Season {season}: done -> {data_path}")


if __name__ == "__main__":
    client = BDLClient()
    for season in SEASONS:
        extract_season_stats(client, season)
    print("All seasons extracted.")
