"""Thin client for the balldontlie NBA API.

Handles: API key auth, rate limiting, cursor-based pagination,
and retry on 429s + dropped connections.

Rate limit is configurable via env so no code edits are needed
when switching tiers:
    BDL_SECONDS_BETWEEN_REQUESTS=13   # free tier (5 req/min)
    BDL_SECONDS_BETWEEN_REQUESTS=1.1  # ALL-STAR (60 req/min) — default
"""

import os
import time

import requests

BASE_URL = "https://api.balldontlie.io/v1"

SECONDS_BETWEEN_REQUESTS = float(os.environ.get("BDL_SECONDS_BETWEEN_REQUESTS", "1.1"))


class BDLClient:
    def __init__(self, api_key: str | None = None):
        self.api_key = api_key or os.environ.get("BALLDONTLIE_API_KEY")
        if not self.api_key:
            raise RuntimeError(
                "No API key found. Set the BALLDONTLIE_API_KEY environment "
                "variable (get a key at https://app.balldontlie.io)."
            )
        self.session = requests.Session()
        self.session.headers.update({"Authorization": self.api_key})
        self._last_request_at = 0.0

    def _throttle(self) -> None:
        elapsed = time.monotonic() - self._last_request_at
        wait = SECONDS_BETWEEN_REQUESTS - elapsed
        if wait > 0:
            time.sleep(wait)

    def get(self, endpoint: str, params: dict | None = None) -> dict:
        """Single GET with throttling and retries.

        Retries on two kinds of transient failure:
          - HTTP 429 (rate limited): back off a fixed, growing interval.
          - Connection dropped / timed out: the server closed the socket or
            the network blipped. Back off and try again rather than crashing
            the whole run over one bad packet.
        """
        url = f"{BASE_URL}/{endpoint.lstrip('/')}"
        for attempt in range(5):
            self._throttle()
            self._last_request_at = time.monotonic()
            try:
                resp = self.session.get(url, params=params, timeout=30)
            except (requests.exceptions.ConnectionError,
                    requests.exceptions.Timeout) as exc:
                backoff = 5 * (attempt + 1)
                print(f"  connection error ({type(exc).__name__}), "
                      f"retrying in {backoff}s... (attempt {attempt + 1}/5)")
                time.sleep(backoff)
                continue
            if resp.status_code == 429:
                backoff = 30 * (attempt + 1)
                print(f"  rate limited, backing off {backoff}s...")
                time.sleep(backoff)
                continue
            resp.raise_for_status()
            return resp.json()
        raise RuntimeError(f"Failed after 5 retries (rate limit or connection): {url}")

    def iter_pages(self, endpoint: str, params: dict | None = None,
                   start_cursor: int | None = None):
        """Yield (records, next_cursor) per page, starting at start_cursor.

        next_cursor is None on the final page. Yielding page-by-page lets
        callers checkpoint progress on long pulls.
        """
        params = dict(params or {})
        params.setdefault("per_page", 100)
        cursor = start_cursor
        while True:
            if cursor is not None:
                params["cursor"] = cursor
            payload = self.get(endpoint, params)
            cursor = payload.get("meta", {}).get("next_cursor")
            yield payload.get("data", []), cursor
            if cursor is None:
                return

    def get_paginated(self, endpoint: str, params: dict | None = None) -> list[dict]:
        """Follow next_cursor until exhausted; return all records."""
        records: list[dict] = []
        for page_num, (batch, _cursor) in enumerate(self.iter_pages(endpoint, params), 1):
            records.extend(batch)
            print(f"  page {page_num}: +{len(batch)} records (total {len(records)})")
        return records