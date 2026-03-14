"""Football-Data.co.uk CSV feed — BTTS%, Over/Under, clean sheet, corners, goals per team.

Fetches free season CSV downloads updated once per day.

URL: https://www.football-data.co.uk/mmz4281/{season}/{league}.csv
"""
import asyncio
import csv
import io
import logging
import time
from collections import defaultdict
from typing import Optional

import aiohttp

log = logging.getLogger("football_data")

# Season code — update each season (e.g. "2526" = 2025-26)
CURRENT_SEASON = "2526"

# League codes: key -> (CSV code, display name)
LEAGUE_CODES: dict[str, tuple[str, str]] = {
    "soccer_epl": ("E0", "EPL"),
    "soccer_spain_la_liga": ("SP1", "La Liga"),
    "soccer_italy_serie_a": ("I1", "Serie A"),
    "soccer_germany_bundesliga": ("D1", "Bundesliga"),
    "soccer_france_ligue_one": ("F1", "Ligue 1"),
}

CSV_URL = "https://www.football-data.co.uk/mmz4281/{season}/{league}.csv"

REQUIRED_COLS = {"HomeTeam", "AwayTeam", "FTHG", "FTAG"}
OPTIONAL_COLS = {"HS", "AS", "HST", "AST", "HC", "AC", "HY", "AY", "HR", "AR"}


class FootballDataFeed:
    """CSV-based betting stats from Football-Data.co.uk.

    Usage:
        feed = FootballDataFeed()
        await feed.start()
        stats = feed.get_team_stats("Arsenal")
        match = feed.get_match_stats("Arsenal", "Chelsea")
        await feed.stop()
    """

    def __init__(self, poll_interval_s: int = 86400, season: str = CURRENT_SEASON):
        self.poll_interval_s = poll_interval_s
        self.season = season
        self._session: Optional[aiohttp.ClientSession] = None
        self._task: Optional[asyncio.Task] = None
        self._team_cache: dict[str, dict] = {}
        self._last_fetch: float = 0

    async def start(self):
        """Start the feed — fetches all league CSVs immediately, then polls daily."""
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=30),
            headers={
                "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36",
                "Accept": "text/csv,text/plain,*/*",
            },
        )
        await self._fetch_all()
        self._task = asyncio.create_task(self._poll_loop())
        log.info(f"Football-Data feed started ({len(self._team_cache)} teams cached)")

    async def stop(self):
        """Stop the background polling task and close the HTTP session."""
        if self._task:
            self._task.cancel()
        if self._session:
            await self._session.close()

    def get_team_stats(self, team_name: str) -> Optional[dict]:
        """Get cached betting stats for a team.

        Returns a dict with keys: btts_pct, over_2_5_pct, clean_sheet_pct,
        avg_goals_scored, avg_goals_conceded, corners_for_avg, etc.
        Returns None if team not found.
        """
        name_lower = team_name.lower().strip()

        if name_lower in self._team_cache:
            return self._team_cache[name_lower]

        for cached_name, stats in self._team_cache.items():
            if name_lower in cached_name or cached_name in name_lower:
                return stats

        words = name_lower.split()
        if words:
            last = words[-1]
            if len(last) >= 4:
                for cached_name, stats in self._team_cache.items():
                    if last in cached_name.split():
                        return stats

        return None

    def get_match_stats(self, home_team: str, away_team: str) -> Optional[dict]:
        """Get combined betting stats for a match.

        Returns {"home": {...}, "away": {...}} or None if neither team found.
        """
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
                await asyncio.sleep(self.poll_interval_s)
                await self._fetch_all()
            except asyncio.CancelledError:
                return
            except Exception as e:
                log.error(f"Football-Data poll error: {e}")

    async def _fetch_all(self):
        total_teams = 0
        for league_key, (csv_code, display) in LEAGUE_CODES.items():
            try:
                count = await self._fetch_league(league_key, csv_code, display)
                total_teams += count
                await asyncio.sleep(2)
            except Exception as e:
                log.warning(f"Football-Data {league_key} error: {e}")

        self._last_fetch = time.time()
        log.info(f"Football-Data: {total_teams} teams cached across {len(LEAGUE_CODES)} leagues")

    async def _fetch_league(self, league_key: str, csv_code: str, display: str) -> int:
        url = CSV_URL.format(season=self.season, league=csv_code)
        try:
            async with self._session.get(url) as resp:
                if resp.status != 200:
                    log.debug(f"Football-Data {league_key}: HTTP {resp.status}")
                    return 0
                text = await resp.text()
        except Exception as e:
            log.debug(f"Football-Data {league_key} fetch error: {e}")
            return 0

        reader = csv.DictReader(io.StringIO(text))
        if not reader.fieldnames:
            return 0

        fields = set(reader.fieldnames)
        if not REQUIRED_COLS.issubset(fields):
            log.debug(f"Football-Data {league_key}: missing required columns")
            return 0

        has_corners = "HC" in fields and "AC" in fields
        has_shots = "HS" in fields and "AS" in fields
        has_cards = "HY" in fields and "AY" in fields

        teams: dict[str, dict] = defaultdict(lambda: {
            "games": 0, "home_games": 0, "away_games": 0,
            "goals_scored": 0, "goals_conceded": 0,
            "home_goals_scored": 0, "home_goals_conceded": 0,
            "away_goals_scored": 0, "away_goals_conceded": 0,
            "btts_count": 0, "over_1_5": 0, "over_2_5": 0, "over_3_5": 0,
            "clean_sheets": 0, "failed_to_score": 0,
            "corners_for": 0, "corners_against": 0,
            "shots_for": 0, "shots_against": 0,
            "shots_on_target_for": 0, "shots_on_target_against": 0,
            "yellows": 0, "reds": 0,
        })

        rows_parsed = 0
        for row in reader:
            try:
                home = row["HomeTeam"].strip()
                away = row["AwayTeam"].strip()
                hg = int(row["FTHG"])
                ag = int(row["FTAG"])
            except (ValueError, KeyError):
                continue

            rows_parsed += 1
            total_goals = hg + ag

            ht = teams[home]
            ht["games"] += 1
            ht["home_games"] += 1
            ht["goals_scored"] += hg
            ht["goals_conceded"] += ag
            ht["home_goals_scored"] += hg
            ht["home_goals_conceded"] += ag
            if hg > 0 and ag > 0:
                ht["btts_count"] += 1
            if total_goals > 1.5:
                ht["over_1_5"] += 1
            if total_goals > 2.5:
                ht["over_2_5"] += 1
            if total_goals > 3.5:
                ht["over_3_5"] += 1
            if ag == 0:
                ht["clean_sheets"] += 1
            if hg == 0:
                ht["failed_to_score"] += 1

            at = teams[away]
            at["games"] += 1
            at["away_games"] += 1
            at["goals_scored"] += ag
            at["goals_conceded"] += hg
            at["away_goals_scored"] += ag
            at["away_goals_conceded"] += hg
            if hg > 0 and ag > 0:
                at["btts_count"] += 1
            if total_goals > 1.5:
                at["over_1_5"] += 1
            if total_goals > 2.5:
                at["over_2_5"] += 1
            if total_goals > 3.5:
                at["over_3_5"] += 1
            if hg == 0:
                at["clean_sheets"] += 1
            if ag == 0:
                at["failed_to_score"] += 1

            if has_corners:
                try:
                    hc, ac = int(row["HC"]), int(row["AC"])
                    ht["corners_for"] += hc
                    ht["corners_against"] += ac
                    at["corners_for"] += ac
                    at["corners_against"] += hc
                except (ValueError, KeyError):
                    pass

            if has_shots:
                try:
                    hs, aws = int(row["HS"]), int(row["AS"])
                    ht["shots_for"] += hs
                    ht["shots_against"] += aws
                    at["shots_for"] += aws
                    at["shots_against"] += hs
                except (ValueError, KeyError):
                    pass
                try:
                    hst, ast = int(row["HST"]), int(row["AST"])
                    ht["shots_on_target_for"] += hst
                    ht["shots_on_target_against"] += ast
                    at["shots_on_target_for"] += ast
                    at["shots_on_target_against"] += hst
                except (ValueError, KeyError):
                    pass

            if has_cards:
                try:
                    hy, ay = int(row["HY"]), int(row["AY"])
                    ht["yellows"] += hy
                    at["yellows"] += ay
                except (ValueError, KeyError):
                    pass
                try:
                    hr, ar = int(row["HR"]), int(row["AR"])
                    ht["reds"] += hr
                    at["reds"] += ar
                except (ValueError, KeyError):
                    pass

        count = 0
        for team_name, raw in teams.items():
            g = raw["games"]
            if g < 3:
                continue

            stats = {
                "league": league_key,
                "league_display": display,
                "games_played": g,
                "home_games": raw["home_games"],
                "away_games": raw["away_games"],
                "btts_pct": round(raw["btts_count"] / g * 100, 1),
                "over_1_5_pct": round(raw["over_1_5"] / g * 100, 1),
                "over_2_5_pct": round(raw["over_2_5"] / g * 100, 1),
                "over_3_5_pct": round(raw["over_3_5"] / g * 100, 1),
                "clean_sheet_pct": round(raw["clean_sheets"] / g * 100, 1),
                "failed_to_score_pct": round(raw["failed_to_score"] / g * 100, 1),
                "avg_goals_scored": round(raw["goals_scored"] / g, 2),
                "avg_goals_conceded": round(raw["goals_conceded"] / g, 2),
            }

            hg_count = raw["home_games"]
            ag_count = raw["away_games"]
            if hg_count > 0:
                stats["home_avg_scored"] = round(raw["home_goals_scored"] / hg_count, 2)
                stats["home_avg_conceded"] = round(raw["home_goals_conceded"] / hg_count, 2)
            if ag_count > 0:
                stats["away_avg_scored"] = round(raw["away_goals_scored"] / ag_count, 2)
                stats["away_avg_conceded"] = round(raw["away_goals_conceded"] / ag_count, 2)

            if has_corners and raw["corners_for"] > 0:
                stats["corners_for_avg"] = round(raw["corners_for"] / g, 1)
                stats["corners_against_avg"] = round(raw["corners_against"] / g, 1)

            if has_shots and raw["shots_for"] > 0:
                stats["shots_per_game"] = round(raw["shots_for"] / g, 1)
                stats["shots_against_per_game"] = round(raw["shots_against"] / g, 1)
            if has_shots and raw["shots_on_target_for"] > 0:
                stats["sot_per_game"] = round(raw["shots_on_target_for"] / g, 1)
                stats["sot_against_per_game"] = round(raw["shots_on_target_against"] / g, 1)

            if has_cards:
                stats["yellows_per_game"] = round(raw["yellows"] / g, 1)
                stats["reds_total"] = raw["reds"]

            self._team_cache[team_name.lower()] = stats
            count += 1

        log.info(f"Football-Data {display}: {count} teams from {rows_parsed} matches")
        return count
