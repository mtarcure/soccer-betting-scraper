"""SoccerStats.com scraper — goal timing distribution per team per league.

Scrapes the timing.asp page for each league to extract how many goals
each team scores/concedes in each 15-minute period (0-15, 16-30, etc.).
Polls every 30 minutes; data only changes after matchdays.
"""
import asyncio
import logging
import re
import time
from typing import Optional

import aiohttp
from bs4 import BeautifulSoup

log = logging.getLogger("soccerstats")

SOCCERSTATS_BASE = "https://www.soccerstats.com"

# League key -> SoccerStats URL code
SOCCERSTATS_LEAGUES: dict[str, str] = {
    "soccer_epl": "england",
    "soccer_spain_la_liga": "spain",
    "soccer_italy_serie_a": "italy",
    "soccer_germany_bundesliga": "germany",
    "soccer_france_ligue_one": "france",
    "soccer_usa_mls": "usa",
    "soccer_uefa_champs_league": "champions-league",
}


class SoccerStatsFeed:
    """Scrape SoccerStats.com for goal timing distribution per team.

    Usage:
        feed = SoccerStatsFeed()
        await feed.start()
        stats = feed.get_team_stats("Arsenal")
        # stats["goal_timing"] = {"0-15": 8, "16-30": 12, ..., "76-90": 15}
        # stats["late_goal_pct"] = 22.1
        # stats["early_goal_pct"] = 11.8
        await feed.stop()
    """

    def __init__(self, poll_interval_s: int = 1800, cache_ttl_s: int = 3600):
        self.poll_interval_s = poll_interval_s
        self.cache_ttl_s = cache_ttl_s
        self._session: Optional[aiohttp.ClientSession] = None
        self._task: Optional[asyncio.Task] = None
        self._team_cache: dict[str, dict] = {}
        self._last_fetch: dict[str, float] = {}

    async def start(self):
        """Start background polling for goal timing data."""
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=30),
            headers={
                "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                              "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                "Accept": "text/html,application/xhtml+xml",
                "Accept-Language": "en-US,en;q=0.9",
            },
        )
        self._task = asyncio.create_task(self._poll_loop())
        log.info(f"SoccerStats feed started ({len(SOCCERSTATS_LEAGUES)} leagues)")

    async def stop(self):
        """Stop background polling and close session."""
        if self._task:
            self._task.cancel()
        if self._session:
            await self._session.close()

    def get_team_stats(self, team_name: str) -> Optional[dict]:
        """Get cached goal timing stats for a team.

        Returns dict with keys:
            goal_timing: dict mapping period ("0-15" etc) -> goal count
            late_goal_pct: % of goals scored in 76-90'
            early_goal_pct: % of goals scored in 0-15'
            league: league key string
        Returns None if team not found.
        """
        name_lower = team_name.lower().strip()

        if name_lower in self._team_cache:
            return self._team_cache[name_lower]

        for cached_name, stats in self._team_cache.items():
            if name_lower in cached_name or cached_name in name_lower:
                return stats

        name_last = name_lower.split()[-1] if name_lower else ""
        if len(name_last) >= 4:
            for cached_name, stats in self._team_cache.items():
                if name_last in cached_name.split():
                    return stats

        return None

    def get_match_stats(self, home_team: str, away_team: str) -> Optional[dict]:
        """Get combined goal timing stats for both teams in a match."""
        home = self.get_team_stats(home_team)
        away = self.get_team_stats(away_team)
        if not home and not away:
            return None
        return {"home": home or {}, "away": away or {}}

    def all_teams(self) -> list[str]:
        """Return all cached team names."""
        return list(self._team_cache.keys())

    async def _poll_loop(self):
        while True:
            try:
                for league_key, league_code in SOCCERSTATS_LEAGUES.items():
                    now = time.time()
                    last = self._last_fetch.get(league_key, 0)
                    if now - last < self.cache_ttl_s:
                        continue

                    try:
                        await self._scrape_timing(league_code, league_key)
                        self._last_fetch[league_key] = time.time()
                    except Exception as e:
                        log.warning(f"SoccerStats {league_key} scrape error: {e}")

                    await asyncio.sleep(3)

                log.info(f"SoccerStats poll: {len(self._team_cache)} teams with goal timing data")

            except asyncio.CancelledError:
                return
            except Exception as e:
                log.error(f"SoccerStats poll error: {e}")

            await asyncio.sleep(self.poll_interval_s)

    async def _scrape_timing(self, league_code: str, league_key: str):
        soup = await self._fetch_page(f"{SOCCERSTATS_BASE}/timing.asp?league={league_code}")
        if not soup:
            return

        count = 0
        tables = soup.find_all("table")
        for table in tables:
            rows = table.find_all("tr")
            if len(rows) < 3:
                continue

            header = rows[0].get_text(" ", strip=True).lower()
            has_timing = any(x in header for x in ["0-15", "16-30", "31-45", "46-60", "61-75", "76-90",
                                                     "1-15", "first", "last"])
            if not has_timing and len(rows) < 5:
                continue

            for row in rows[1:]:
                cells = row.find_all("td")
                if len(cells) < 4:
                    continue

                team_cell = cells[0].get_text(strip=True)
                team_name = self._normalize_team_name(team_cell)
                if not team_name:
                    continue

                timing = {}
                periods = ["0-15", "16-30", "31-45", "46-60", "61-75", "76-90"]
                cell_idx = 1
                for period in periods:
                    if cell_idx < len(cells):
                        val = self._parse_number(cells[cell_idx].get_text(strip=True))
                        if val is not None:
                            timing[period] = val
                        cell_idx += 1

                if timing:
                    stats = {
                        "goal_timing": timing,
                        "league": league_key,
                    }

                    total = sum(timing.values())
                    if total > 0 and "76-90" in timing:
                        stats["late_goal_pct"] = round(timing["76-90"] / total * 100, 1)

                    if total > 0 and "0-15" in timing:
                        stats["early_goal_pct"] = round(timing["0-15"] / total * 100, 1)

                    self._team_cache[team_name] = stats
                    count += 1

        log.info(f"SoccerStats {league_key}: {count} teams with goal timing")

    async def _fetch_page(self, url: str) -> Optional[BeautifulSoup]:
        try:
            async with self._session.get(url) as resp:
                if resp.status != 200:
                    log.debug(f"SoccerStats HTTP {resp.status}: {url}")
                    return None
                html = await resp.text()
                return BeautifulSoup(html, "html.parser")
        except Exception as e:
            log.debug(f"SoccerStats fetch error {url}: {e}")
            return None

    @staticmethod
    def _normalize_team_name(raw: str) -> Optional[str]:
        name = raw.strip()
        name = re.sub(r"\s*\(\d+\)\s*$", "", name)
        name = re.sub(r"^\d+\.\s*", "", name)
        name = name.strip()
        if len(name) < 2 or name.isdigit():
            return None
        return name.lower()

    @staticmethod
    def _parse_number(text: str) -> Optional[float]:
        text = text.strip().rstrip("%")
        try:
            return float(text)
        except ValueError:
            return None
