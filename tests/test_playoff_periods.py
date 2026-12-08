"""Playoffs whose matchup periods span two scoring weeks, and playoffs under way.

Winfield_Football runs its playoff rounds as two-week matchup periods (14 = weeks
14-15, 15 = weeks 16-17). ESPN's box score for either week serves the *period* total
and that one week's lineup -- 2025 week 14 and week 15 both read 271.76, against
lineups of 145.50 and 126.26. These pin the week/period split without ESPN; the
real-data check is in ``docs/plans/04-matchup-periods.md``.
"""

from types import SimpleNamespace

import polars as pl
import pytest

from Scripts import playoff_odds as odds
from Scripts import playoffs as po
from Scripts.fetch_utils import period_weeks, read_points_by_week
from Scripts.scrape_team_stats import split_period_score

#: Winfield_Football's map, 2025 and 2026.
PERIODS = {str(w): [w] for w in range(1, 14)} | {"14": [14, 15], "15": [16, 17]}


def _league(points_by_week=None, adjustments=None):
    week_to_period = {w: int(p) for p, ws in PERIODS.items() for w in ws}
    return SimpleNamespace(
        settings=SimpleNamespace(matchup_periods=PERIODS,
                                 week_to_matchup_period=week_to_period),
        points_by_week=points_by_week or {}, point_adjustments=adjustments or {})


# --- the fetch layer -----------------------------------------------------------

def test_points_by_week_reads_both_sides_and_skips_a_bye():
    payload = {"schedule": [
        {"matchupPeriodId": 14,
         "home": {"teamId": 1, "pointsByScoringPeriod": {"14": 145.5, "15": 126.26}},
         "away": {"teamId": 2, "pointsByScoringPeriod": {"14": 90.0, "15": 85.0}}},
        {"matchupPeriodId": 14, "home": {"teamId": 3,
                                         "pointsByScoringPeriod": {"14": 100.0}}},
    ]}
    assert read_points_by_week(payload) == {
        (14, 1): 145.5, (15, 1): 126.26, (14, 2): 90.0, (15, 2): 85.0, (14, 3): 100.0}


def test_period_weeks():
    lg = _league()
    assert period_weeks(lg, 15) == [14, 15]
    assert period_weeks(lg, 16) == [16, 17]
    assert period_weeks(lg, 9) == [9]


# --- team_stats ----------------------------------------------------------------

def test_a_one_week_period_keeps_espns_total():
    assert split_period_score(_league(), 9, 1, 123.4, 14) == (123.4, 0.0, 9, True)


def test_a_finished_two_week_round_splits_into_its_weeks():
    """Fetched after the round: both weeks' box scores carry the 271.76 total."""
    lg = _league({(14, 1): 145.5, (15, 1): 126.26})
    assert split_period_score(lg, 14, 1, 271.76, 16) == (145.5, 0.0, 14, False)
    assert split_period_score(lg, 15, 1, 271.76, 16) == (126.26, 145.5, 14, True)


def test_the_week_in_progress_is_the_live_total_less_what_came_before():
    """The per-week split can lag a live total, so the current week is the remainder."""
    lg = _league({(14, 1): 145.5, (15, 1): 40.0})
    assert split_period_score(lg, 15, 1, 200.0, 15) == (54.5, 145.5, 14, True)


def test_an_adjustment_lands_once_on_the_rounds_last_week():
    lg = _league({(14, 1): 145.5, (15, 1): 126.26}, {(14, 1): -10.0})
    first = split_period_score(lg, 14, 1, 261.76, 16)
    last = split_period_score(lg, 15, 1, 261.76, 16)
    assert first[0] == 145.5 and last[0] == pytest.approx(116.26)
    assert first[0] + last[0] == pytest.approx(261.76)     # ESPN's total, once


# --- odds ----------------------------------------------------------------------

def _settings(k, rounds):
    return {"playoff_team_count": k, "seeding_rule": "TOTAL_POINTS_SCORED",
            "regular_season_periods": rounds[0][0] - 1,
            "playoff_periods": [[r[0], r] for r in rounds]}


def _table(teams):
    t = po.Table.empty({x: "D" for x in teams})
    # A 1-seed, B 2, C 3, D 4 on points.
    for (a, b, sa, sb) in [("A", "D", 140, 80), ("B", "C", 130, 120)]:
        t.add(a, b, sa, sb)
    return t


def test_a_team_knocked_out_reads_zero_and_the_bracket_is_not_replayed():
    """Week 14 is over: the 4 seed beat the 1 seed. Without the played scores the
    simulation replays week 14 and the far stronger A is the favourite again."""
    teams = list("ABCD")
    mus = {"A": 200, "B": 100, "C": 100, "D": 90}
    strengths = {(t, w): odds.Strength(mus[t], 0.0, 9) for t in teams for w in (15,)}
    played = {("A", 14): 80.0, ("D", 14): 95.0, ("B", 14): 120.0, ("C", 14): 110.0}
    out = odds.simulate(_table(teams), [], strengths, _settings(4, [[14], [15]]), n=50,
                        played=played)
    by = {r["team_owner"]: r for r in out.iter_rows(named=True)}
    assert by["A"]["p_final"] == 0.0 and by["A"]["p_champion"] == 0.0
    assert by["D"]["p_final"] == 1.0 and by["B"]["p_final"] == 1.0
    assert by["B"]["p_champion"] == 1.0                  # 100 beats 90 in week 15


def test_the_first_week_of_a_two_week_round_is_banked():
    """Round of weeks 14-15: A leads by 60 after week 14 and B is 20 better a week, so
    A should still be the favourite -- and certainly so with no spread."""
    teams = ["A", "B"]
    strengths = {("A", 15): odds.Strength(100.0, 0.0, 9),
                 ("B", 15): odds.Strength(120.0, 0.0, 9)}
    table = po.Table.empty({"A": "D", "B": "D"})
    table.add("A", "B", 100, 90)
    out = odds.simulate(table, [], strengths, _settings(2, [[14, 15]]), n=20,
                        played={("A", 14): 160.0, ("B", 14): 100.0})
    by = {r["team_owner"]: r for r in out.iter_rows(named=True)}
    assert by["A"]["p_champion"] == 1.0


def test_played_playoff_weeks_reads_only_finished_playoff_weeks():
    ts = pl.DataFrame({
        "year": [2026] * 5, "team_owner": ["A", "A", "A", "B", "A"],
        "week": [13, 14, 15, 14, 14], "matchup_period": [13, 14, 14, 14, 14],
        "team_score": [100.0, 145.5, 60.0, 90.0, 1.0],
    }).with_columns(pl.when(pl.int_range(pl.len()) == 4).then(2025)
                    .otherwise(pl.col("year")).alias("year"))
    assert odds.played_playoff_weeks(ts, 2026, 13, 15) == {("A", 14): 145.5,
                                                           ("B", 14): 90.0}


# --- the bracket as played -----------------------------------------------------

def test_bracket_results_wait_for_the_second_week_of_a_round():
    rounds = po.bracket(4)
    by_seed = {1: "A", 2: "B", 3: "C", 4: "D"}
    weeks = [[14, 15], [16, 17]]
    scores = {("A", 14): 150.0, ("D", 14): 100.0, ("B", 14): 120.0, ("C", 14): 130.0,
              ("A", 15): 50.0, ("D", 15): 140.0, ("B", 15): 120.0, ("C", 15): 100.0}
    mid = po.bracket_results(rounds, weeks, by_seed, scores, current_week=15)
    assert [g["winner"] for g in mid[0]] == [None, None]
    assert mid[0][0]["high_score"] == 200.0            # 150 + 50 so far
    assert mid[1][0]["high"] is None                    # the final is not set yet
    done = po.bracket_results(rounds, weeks, by_seed, scores, current_week=16)
    assert {g["winner"] for g in done[0]} == {"D", "B"}  # 240 > 200, 240 > 230
    assert {done[1][0]["high"], done[1][0]["low"]} == {"D", "B"}
    assert done[1][0]["high_score"] == 0.0             # week 16 started, nothing yet


def test_bracket_results_before_the_playoffs_name_only_seeds():
    out = po.bracket_results(po.bracket(6), [[15], [16], [17]],
                             {s: f"T{s}" for s in range(1, 7)}, {}, current_week=14)
    assert all(g["high_score"] is None and g["winner"] is None for r in out for g in r)
    assert out[1][0]["high"] == "T1" and out[1][0]["low"] is None


def test_the_playoffs_tab_labels_a_played_round():
    """Imports the view, so a syntax slip there fails the suite rather than the page."""
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
    from views import playoffs_tab as tab

    seeds = pl.DataFrame({"seed": [1, 2, 3, 4], "team": list("ABCD")})
    settings = {"playoff_team_count": 4, "playoff_periods": [[14, [14, 15]], [15, [16, 17]]]}
    rounds = po.bracket(4)
    scores = {("A", 14): 150.0, ("D", 14): 100.0, ("B", 14): 120.0, ("C", 14): 130.0,
              ("A", 15): 50.0, ("D", 15): 140.0, ("B", 15): 120.0, ("C", 15): 100.0}
    res = po.bracket_results(rounds, po.round_weeks(settings, 2), dict(enumerate("ABCD", 1)),
                             scores, current_week=16)
    rows = tab.bracket_rows(seeds, settings, res)
    assert rows[0]["high"] == "(1) A · 200.0" and rows[0]["low"] == "(4) D · 240.0 ✓"
    assert {rows[2]["high"], rows[2]["low"]} == {"(2) B · 0.0", "(4) D · 0.0"}
    assert tab.bracket_rows(seeds, settings)[2]["high"] == "Winner of Semifinal 1"
