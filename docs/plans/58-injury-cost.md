# 58 — Injury cost report

**Status:** IN PROGRESS

**Where it stands:** Built 2026-11-30 and run for Knights FFL 2026 weeks 1–11.
**Owed:** a weekly-designation provider for 2022–2025, and the 800-row cap in the
injury scraper.

A one-off league report: what injuries cost each team, two ways, plus the matchups
they decided. First run: Knights FFL 2026, weeks 1–11. Code: `Scripts/injury_cost/`.

```bash
python -m Scripts.backup_league --league knights_ffl --season 2026
python -m Scripts.injury_cost --backup Data/Backups/Knights_FFL_2026_backup_2026-11-30
```

## Rules (agreed with the league owner, 2026-11-30)

| Question | Rule |
|---|---|
| Healthy value | Season average over games played, excluding hurt-in games. Under 3 games: ESPN preseason (week-1) projection. |
| Waiver pickups | Count. Valued from the pickup week on (their average with the new team, given 3+ games). No draft capital. |
| Who carries it | The team that had him when he got hurt — for every game missed, **even after dropping him**. Picking up an already-injured player costs nothing. |
| Hurt-in game | Counted, for baseline − actual, only when he scored under half his baseline (`EXIT_GAME_SHARE`). |
| Weeks | Regular season only, final weeks only. |
| Draft capital | `ppg = a + b·ln(pick)` fitted to every drafted player's healthy average; each missed game costs the curve at his slot. |
| Lineup value | Hindsight-best lineup with him back at baseline minus hindsight-best without. Lineup mistakes are not injury cost. |
| Matchups flipped | Both teams' actual scores plus their own lineup losses. |

## What the data turned out to be

- **The pipeline stores are not a multi-season source.** 2022–2024 Knights have no
  store; 2025's `lineups` has no `injury_status` and its meta no fixtures. The report
  reads `backup_league`'s raw ESPN JSON instead, which is the same for every season.
- **ESPN keeps no historical injury designation.** A past week's `injuryStatus` is
  today's. `mRoster` also ignores `scoringPeriodId` (always today's roster), so
  acquisitions come from the deduplicated `mTransactions2` logs.
- **`kona_player_info` mixes last season's weekly lines in** under the same
  `scoringPeriodId`; every stat read filters on `seasonId`.
- **Played = stat 210.** A sat-out player still has a zero-point actual line.
- **Byes are inferred** from teams' games actually played, and match the nflverse
  schedule exactly for 2026 weeks 1–11.
- **The daily injury snapshots are capped at 800 rows** (~25 per NFL team), so
  long-term IR players drop out of the feed: Josh Jacobs is listed Out to Sep 16,
  absent to Oct 15, Out again. The report carries a player's own last listing forward
  (safe: it is only consulted for a game he did not play). The scraper itself
  (`Scripts/scrape_espn_injuries.py`) is not fixed here.
- **Pregame scratches** are Active on game day and listed the next morning (McConkey,
  week 9); a listing within 2 days after a missed game counts.

## Running an earlier season

`backup_league` works for 2022–2025. What is missing is weekly designations: daily
snapshots start in 2026. Write a provider returning `player_id, week, designation,
injury` (the nflverse weekly injury report is the natural source) and pass it to
`availability.classify`. Without one, only fantasy IR-slot weeks count, and the page
says so. To pool draft curves across seasons, pass every season's
`value.draft_pairs` to one `value.fit_draft_curve`.
