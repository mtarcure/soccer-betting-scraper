# Soccer Betting Scraper

Free, open-source Python scraper for soccer betting statistics.

Pulls BTTS%, Over/Under percentages, clean sheet rates, corners, shots, and goal timing distribution for the top 5 European leagues — all from free public sources with no API key required.

## Features

- BTTS%, Over 1.5/2.5/3.5%, clean sheet %, failed-to-score %
- Avg goals scored/conceded (total, home, away splits)
- Corners, shots, shots on target per game
- Yellow/red cards per game
- Goal timing distribution (0-15, 16-30, 31-45, 46-60, 61-75, 76-90')
- Late goal % and early goal % per team
- Async with rate limiting and in-memory caching
- Fuzzy team name matching (handles "Arsenal FC" vs "arsenal")
- EPL, La Liga, Serie A, Bundesliga, Ligue 1 supported

## Installation

```bash
pip install -r requirements.txt
```

## Quick Start

```python
import asyncio
from football_data import FootballDataFeed
from soccerstats import SoccerStatsFeed

async def main():
    # BTTS / O-U stats from Football-Data.co.uk CSVs
    feed = FootballDataFeed(season="2526")
    await feed.start()

    stats = feed.get_team_stats("Arsenal")
    print(stats)
    # {
    #   "btts_pct": 61.5,
    #   "over_2_5_pct": 53.8,
    #   "clean_sheet_pct": 34.6,
    #   "avg_goals_scored": 2.12,
    #   "avg_goals_conceded": 0.96,
    #   "corners_for_avg": 6.2,
    #   ...
    # }

    # Head-to-head match view
    match = feed.get_match_stats("Arsenal", "Chelsea")
    print(match["home"])  # Arsenal stats
    print(match["away"])  # Chelsea stats

    # Goal timing distribution from SoccerStats.com
    ss = SoccerStatsFeed()
    await ss.start()
    await asyncio.sleep(5)

    timing = ss.get_team_stats("Arsenal")
    print(timing["goal_timing"])  # {"0-15": 8, "16-30": 12, ..., "76-90": 15}
    print(timing["late_goal_pct"])  # 22.1

    await feed.stop()
    await ss.stop()

asyncio.run(main())
```

Run the included example:

```bash
python example.py
```

## Stats Available

### Football-Data.co.uk (`football_data.py`)

| Stat | Description |
|------|-------------|
| `btts_pct` | % of games where both teams scored |
| `over_1_5_pct` | % of games with 2+ total goals |
| `over_2_5_pct` | % of games with 3+ total goals |
| `over_3_5_pct` | % of games with 4+ total goals |
| `clean_sheet_pct` | % of games with no goals conceded |
| `failed_to_score_pct` | % of games with no goals scored |
| `avg_goals_scored` | Average goals scored per game |
| `avg_goals_conceded` | Average goals conceded per game |
| `home_avg_scored` | Home goals scored per game |
| `away_avg_scored` | Away goals scored per game |
| `corners_for_avg` | Average corners won per game |
| `shots_per_game` | Average shots per game |
| `sot_per_game` | Average shots on target per game |
| `yellows_per_game` | Average yellow cards per game |

### SoccerStats.com (`soccerstats.py`)

| Stat | Description |
|------|-------------|
| `goal_timing` | Dict of goals by 15-min period |
| `late_goal_pct` | % of goals scored in 76-90' |
| `early_goal_pct` | % of goals scored in 0-15' |

## Leagues Supported

| League | Key |
|--------|-----|
| Premier League | `soccer_epl` |
| La Liga | `soccer_spain_la_liga` |
| Serie A | `soccer_italy_serie_a` |
| Bundesliga | `soccer_germany_bundesliga` |
| Ligue 1 | `soccer_france_ligue_one` |
| MLS | `soccer_usa_mls` (timing only) |
| Champions League | `soccer_uefa_champs_league` (timing only) |

## Data Sources

- [Football-Data.co.uk](https://www.football-data.co.uk/data.php) — free season CSV downloads, updated daily
- [SoccerStats.com](https://www.soccerstats.com) — goal timing distribution tables

## Season Codes

Update `CURRENT_SEASON` in `football_data.py` each season:

```python
CURRENT_SEASON = "2526"  # 2025-26 season
```

Past seasons: `"2425"`, `"2324"`, `"2223"`, etc.

## License

MIT — use it however you want.
