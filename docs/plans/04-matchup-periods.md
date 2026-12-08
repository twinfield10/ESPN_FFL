# 04 — Multi-week matchup periods

**Status:** COMPLETE

**Priority:** High in December · **Effort:** Small · **Where it stands:** Complete
2026-12-08, the week Jeffs_League and Winfield_Football started their playoffs. Shipped
in PR #122. Winfield_Football's history is rebuilt, and the league is back in the
Sheet's `all` cohort.

## Problem

ESPN keys two things by different clocks. A **scoring week** is an NFL week. A
**matchup period** is one head-to-head game, and it can span more than one scoring week.
Winfield_Football is the only league here that does this, and only in its playoffs, the
same in 2025 and 2026:

```
matchupPeriods: {..., '13': [13], '14': [14, 15], '15': [16, 17]}
```

`League.box_scores(n)` and `load_roster_week(n)` both read `n` as a **scoring week** and
find the period themselves. The pipeline passed them **matchup periods**, which is the
same number until period 14. The plan as first written got the symptom right but the
map wrong: the `league_id == 521152` special case and its test assumed weeks 15 and 17
were their own periods.

## What ESPN actually serves (measured 2026-12-08, Winfield 2025)

`box_scores(14)` and `box_scores(15)` return **the same pairing and the same score**,
which is the period total. Only the lineup differs, and it is that one week's:

| | `home_score` | starters this week | `pointsByScoringPeriod` |
|---|---|---|---|
| `box_scores(14)` | 271.76 | 145.50 | `{'14': 145.5, '15': 126.26}` |
| `box_scores(15)` | 271.76 | 126.26 | |

`BoxScore.matchup_type` is ESPN's own bracket label: `WINNERS_BRACKET`,
`WINNERS_CONSOLATION_LADDER`, `LOSERS_CONSOLATION_LADDER`, or `NONE` in the regular
season.

## What was wrong, by artifact

| Where | Defect | Bites |
|---|---|---|
| `scrape_player_stats` (lineups, reblend, equivalence) | Looped periods 1..current period. The hack patched weeks 15 and 17. | Winfield **week 16 never fetched**: the Roster, Matchup and Home tabs fall back to week 15 |
| `fetch_league` | `load_roster_week(current_matchup_period)` | Week 15 loads week 14's rosters |
| `scrape_team_stats` | Looped periods. Week 15 re-fetched period 14 and **weeks 16–17 were never read** | Every past Winfield season: period 14 recorded twice at the full two-week total, the final absent |
| `scrape_team_stats` | `get_weekly_finish` indexed `Team.scores` (per period) by scoring week | `IndexError` in week 16 |
| `scrape_team_stats` | Adjustments looked up by scoring week; ESPN keys them by period | Wrong week from period 14 on |
| `scrape_team_stats` | `is_playoff_game` rebuilt the bracket from standings and outcomes indexed by week | Misreads a two-week round |
| `playoff_odds` | Replayed the whole bracket every night, ignoring results | **Every league:** a team knocked out still carried title odds |
| Matchup tab, Home card | Summed one week's lineup | Week 2 of a round ignores week 1's points |

## Fix (built)

- **Every loop walks scoring weeks.** `current_scoring_week` replaces
  `current_matchup_period` and the `521152` special case is gone.
- **`team_stats` has one row per scoring week.** It adds `matchup_period`,
  `period_final`, `matchup_type`, `carried_score` and `opp_carried_score`:
  - `team_score` is that week's points, from `pointsByScoringPeriod`, or the live total
    less earlier weeks for the week in progress.
  - A commissioner adjustment lands on the period's last week, so a period's weeks sum
    to ESPN's total.
  - `outcome` is decided on period totals and recorded only on the last week. The first
    week of a round is `null`, so no win total counts a round twice.
  - `is_playoff` is `matchup_type == WINNERS_BRACKET`.

  A one-week period, which means every regular season and every other league, is
  byte-for-byte what it was.
- **The playoff odds hold played weeks fixed** (`playoff_odds.played_playoff_weeks`).
  A round already played is decided as it was, and the first week of a two-week round
  is banked.
- **The bracket shows the results that have been played** once the regular season is
  over (`playoffs.bracket_results`). A two-week round shows a running score and names
  its winner after the second week.
- **The Matchup tab and Home card add `carried_score`.** It is counted the way a
  commissioner adjustment is: in the total, not in the spread.

## Verification

- **Winfield 2025, against ESPN:** all 17 weeks are present. For all 6 two-week
  matchups, `carried_score + team_score` equals ESPN's `totalPoints` exactly, and the
  `outcome` matches ESPN's `winner` field. Chaille wins the title 273.72–267.46.
  Lineup sums per scoring week equal `team_score` (Chaille 162.84 / 167.92 / 127.1 /
  146.62).
- **Regression, 2026 weeks 1–12:** the new code matches the mini's stored `team_stats`
  for Knights_FFL and Winfield_Football on every compared column. Week 13 differs only
  because the stored copy was built before that Monday's game finished.
- **Odds, Jeffs 2026 with a faked week 14 (4 over 1, 2 over 3):** the two losers read
  0% for the final and the title, and the two winners 100% for the final.
- `tests/test_playoff_periods.py`, `tests/test_week_frame.py`.

## Closed out (2026-12-08)

- `python -m Scripts.refresh --league Winfield_Football --what team_stats
  --rebuild-history` was run on the mini from the merged code (66.7 s, 2016–2026).
  Each season from 2019 to 2025 now has all 17 weeks and 12 playoff rows: two two-week
  semifinals and a two-week final, each decided once on its two-week total. The 2025
  title reads Chaille 273.72–267.46, as ESPN has it. 2016–2018 come from ESPN's older
  pre-2019 path (`get_stats_by_week`), unchanged at 15 weeks.
- Winfield_Football is back in `populateGoogleSheet.all`. A one-league publish from the
  2026-12-08 store succeeded (`{'Winfield_Football': 'ok'}`).
