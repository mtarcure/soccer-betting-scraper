"""Example: fetch EPL BTTS and Over/Under stats for all teams."""

import asyncio
import logging

from football_data import FootballDataFeed
from soccerstats import SoccerStatsFeed

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")


async def main() -> None:
    # --- Football-Data.co.uk: BTTS / Over-Under / corners ---
    print("Fetching EPL stats from Football-Data.co.uk...")
    feed = FootballDataFeed(season="2526")
    await feed.start()

    epl_teams = [t for t, s in feed._team_cache.items() if s.get("league") == "soccer_epl"]
    print(f"\nFound {len(epl_teams)} EPL teams\n")

    # Print top 10 by BTTS%
    print(f"{'Team':<25} {'GP':>4} {'BTTS%':>6} {'O2.5%':>6} {'Avg Gls':>8} {'CS%':>6}")
    print("-" * 60)

    rows = []
    for team_name in epl_teams:
        stats = feed.get_team_stats(team_name)
        if stats:
            rows.append((team_name, stats))

    rows.sort(key=lambda x: x[1].get("btts_pct", 0), reverse=True)

    for team_name, stats in rows[:10]:
        print(
            f"{team_name.title():<25}"
            f" {stats['games_played']:>4}"
            f" {stats['btts_pct']:>6.1f}"
            f" {stats['over_2_5_pct']:>6.1f}"
            f" {stats['avg_goals_scored'] + stats['avg_goals_conceded']:>8.2f}"
            f" {stats['clean_sheet_pct']:>6.1f}"
        )

    # --- Match stats for Arsenal vs Chelsea ---
    print("\n--- Arsenal vs Chelsea ---")
    match = feed.get_match_stats("Arsenal", "Chelsea")
    if match:
        for side, s in match.items():
            if s:
                print(f"  {side.upper()}: BTTS={s.get('btts_pct')}% | "
                      f"O2.5={s.get('over_2_5_pct')}% | "
                      f"Avg scored={s.get('avg_goals_scored')} | "
                      f"CS%={s.get('clean_sheet_pct')}%")

    # --- SoccerStats: goal timing distribution ---
    print("\nFetching EPL goal timing from SoccerStats.com...")
    ss_feed = SoccerStatsFeed()
    await ss_feed.start()
    await asyncio.sleep(5)  # Allow initial scrape to run

    arsenal_timing = ss_feed.get_team_stats("arsenal")
    if arsenal_timing:
        print("\nArsenal goal timing distribution:")
        for period, count in arsenal_timing.get("goal_timing", {}).items():
            print(f"  {period}: {count}")
        print(f"  Late goal %: {arsenal_timing.get('late_goal_pct', 'N/A')}")
        print(f"  Early goal %: {arsenal_timing.get('early_goal_pct', 'N/A')}")
    else:
        print("Arsenal timing data not yet available (scrape still running)")

    await feed.stop()
    await ss_feed.stop()


if __name__ == "__main__":
    asyncio.run(main())
