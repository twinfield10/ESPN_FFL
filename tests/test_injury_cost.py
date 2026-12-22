"""Tests for Scripts.injury_cost: episodes, attribution, lineup losses and flips.

Synthetic frames only -- the rules are the point, not ESPN's payloads.
"""

import datetime as dt

import polars as pl
import pytest

from Scripts.injury_cost import availability as av
from Scripts.injury_cost import value as val

WEEKS = [1, 2, 3, 4, 5, 6]


def _states(rows):
    """``(player_id, week, state, points, team_id)`` tuples -> a classify()-shaped frame."""
    return pl.DataFrame(
        [{"player_id": p, "week": w, "state": s, "points": pts, "designation": None,
          "injury": None, "team_id": t, "slot": "BE"} for p, w, s, pts, t in rows],
        schema_overrides={"designation": pl.String, "injury": pl.String, "team_id": pl.Int64})


# --- episodes ---------------------------------------------------------------------------


def test_bye_bridges_an_absence_and_exit_game_is_found():
    st = _states([(1, 1, "played", 20.0, 7), (1, 2, "played", 3.0, 7), (1, 3, "injured", 0, 7),
                  (1, 4, "bye", 0, 7), (1, 5, "injured", 0, 7), (1, 6, "played", 18.0, 7)])
    [ep] = av.episodes(st, last_week=6)
    assert ep.missed_weeks == [3, 5]
    assert ep.exit_week == 2 and ep.exit_points == 3.0
    assert ep.owner_id == 7 and not ep.ongoing


def test_owner_keeps_the_loss_after_dropping_him():
    st = _states([(1, 1, "played", 20.0, 7), (1, 2, "injured", 0, 7), (1, 3, "injured", 0, None),
                  (1, 4, "injured", 0, 9)])
    [ep] = av.episodes(st, last_week=4)
    assert ep.owner_id == 7
    assert ep.missed_weeks == [2, 3, 4]
    assert ep.ongoing


def test_player_hurt_as_free_agent_is_nobodys_loss():
    # Played week 1 unrostered, got hurt; picked up injured in week 3.
    st = _states([(1, 1, "played", 9.0, None), (1, 2, "injured", 0, None),
                  (1, 3, "injured", 0, 9)])
    assert av.episodes(st, last_week=3) == []


def test_unlisted_missed_game_extends_an_open_absence():
    # Achane 2026: last listed IR on Oct 7, dropped out of the capped feed, still out.
    st = _states([(1, 1, "played", 12.0, 7), (1, 2, "injured", 0, 7), (1, 3, "out", 0, None),
                  (1, 4, "out", 0, None)])
    [ep] = av.episodes(st, last_week=4)
    assert ep.missed_weeks == [2, 3, 4] and ep.ongoing


def test_unlisted_missed_game_cannot_open_an_absence():
    st = _states([(1, 1, "played", 12.0, 7), (1, 2, "out", 0, 7), (1, 3, "played", 9.0, 7)])
    assert av.episodes(st, last_week=3) == []


# --- designations ------------------------------------------------------------------------


def _people():
    return pl.DataFrame({"player_id": [1], "player_name": ["Josh Jacobs"], "position": ["RB"],
                         "pro_team": ["GB"], "eligible": [["RB"]], "season_proj": [None]},
                        schema_overrides={"season_proj": pl.Float64})


def _snap(day, status):
    return {"snap_date": day, "name_key": "JOSH JACOBS", "position": "RB",
            "designation": status, "injury": "Knee"}


def test_listing_carries_forward_when_the_capped_feed_drops_him():
    snaps = pl.DataFrame([_snap(dt.date(2026, 9, 14), "Out")])
    dates = pl.DataFrame({"pro_team": ["GB"], "week": [3], "game_date": [dt.date(2026, 10, 4)]})
    got = av.snapshot_designations(snaps, dates, _people(), [3])
    assert got.row(0, named=True)["designation"] == "Out"


def test_active_listing_is_not_overridden_by_an_older_injury():
    snaps = pl.DataFrame([_snap(dt.date(2026, 9, 14), "Out"), _snap(dt.date(2026, 10, 1), "Active")])
    dates = pl.DataFrame({"pro_team": ["GB"], "week": [3], "game_date": [dt.date(2026, 10, 4)]})
    assert av.snapshot_designations(snaps, dates, _people(), [3]).is_empty()


def test_pregame_scratch_read_from_next_day_listing():
    snaps = pl.DataFrame([_snap(dt.date(2026, 10, 4), "Active"),
                          _snap(dt.date(2026, 10, 5), "Questionable")])
    dates = pl.DataFrame({"pro_team": ["GB"], "week": [3], "game_date": [dt.date(2026, 10, 4)]})
    got = av.snapshot_designations(snaps, dates, _people(), [3])
    assert got.row(0, named=True)["designation"] == "Questionable"


# --- lineup counterfactual ---------------------------------------------------------------

SLOTS = {"RB": 1, "WR": 1}


def _roster(rows):
    return pl.DataFrame([{"week": 1, "team_id": 7, "player_id": pid, "slot": slot,
                          "eligible": elig, "points": pts} for pid, slot, elig, pts in rows])


def test_starter_out_costs_the_gap_to_the_best_replacement():
    roster = _roster([(1, "IR", ["RB"], 0.0), (2, "RB", ["RB"], 6.0), (3, "BE", ["RB"], 9.0),
                      (4, "WR", ["WR"], 10.0)])
    losses = val.lineup_losses({(7, 1): {1: 20.0}}, roster, SLOTS, {})
    # Hindsight best without him starts the 9-point back, so the loss is 20 - 9.
    assert losses[(7, 1, 1)] == pytest.approx(11.0)


def test_backup_who_would_have_sat_costs_nothing():
    roster = _roster([(1, "IR", ["RB"], 0.0), (2, "RB", ["RB"], 15.0), (4, "WR", ["WR"], 10.0)])
    assert val.lineup_losses({(7, 1): {1: 5.0}}, roster, SLOTS, {})[(7, 1, 1)] == 0.0


def test_dropped_player_is_put_back_on_the_roster():
    roster = _roster([(2, "RB", ["RB"], 4.0), (4, "WR", ["WR"], 10.0)])
    losses = val.lineup_losses({(7, 1): {1: 20.0}}, roster, SLOTS, {1: ["RB", "BE"]})
    assert losses[(7, 1, 1)] == pytest.approx(16.0)


def test_joint_loss_split_by_what_each_adds_alone():
    roster = _roster([(1, "IR", ["RB"], 0.0), (5, "BE", ["WR"], 0.0), (2, "RB", ["RB"], 5.0),
                      (4, "WR", ["WR"], 5.0)])
    losses = val.lineup_losses({(7, 1): {1: 15.0, 5: 25.0}}, roster, SLOTS, {})
    assert losses[(7, 1, 1)] + losses[(7, 1, 5)] == pytest.approx(30.0)
    assert losses[(7, 1, 5)] == pytest.approx(20.0)


# --- curve and matchups ---------------------------------------------------------------------


def test_draft_curve_falls_with_pick():
    import math
    pairs = [(p, 25 - 3 * math.log(p)) for p in range(1, 40)]
    curve = val.fit_draft_curve(pairs)
    assert curve(1) == pytest.approx(25.0, abs=1e-6)
    assert curve(1) > curve(30) > 0


def test_flip_needs_both_teams_healthy():
    m = pl.DataFrame({"week": [1], "home_id": [1], "away_id": [2], "home_points": [100.0],
                      "away_points": [110.0], "final": [True]})
    out = val.replay(m, {(1, 1): 15.0, (2, 1): 3.0}, [1])
    home = out.filter(pl.col("team_id") == 1).row(0, named=True)
    assert home["result"] == "L" and home["healthy_result"] == "W" and home["flipped"]
    # The opponent's own injuries can cancel it out.
    out = val.replay(m, {(1, 1): 15.0, (2, 1): 8.0}, [1])
    assert not out["flipped"].any()


def test_normal_game_before_an_absence_is_not_a_hurt_in_game():
    st = _states([(1, w, "played", 20.0, 7) for w in (1, 2, 3)]
                 + [(1, 4, "played", 17.0, 7), (1, 5, "injured", 0, 7)])
    eps = av.episodes(st, last_week=5)
    roster = pl.DataFrame([{"week": w, "team_id": 7, "player_id": 1, "slot": "RB",
                            "eligible": ["RB"], "points": 20.0, "proj_points": 15.0}
                           for w in (4, 5)])
    players = pl.DataFrame({"player_id": [1], "eligible": [["RB"]], "season_proj": [None]},
                           schema_overrides={"season_proj": pl.Float64})
    acq = pl.DataFrame(schema={"player_id": pl.Int64, "team_id": pl.Int64, "kind": pl.String,
                               "week": pl.Int64, "process_date": pl.Int64})
    draft = pl.DataFrame({"overall_pick": [5], "round": [1], "round_pick": [5],
                          "draft_team_id": [7], "player_id": [1], "keeper": [False]})
    curve = val.DraftCurve(a=20.0, b=-2.0, n=10)
    [c] = val.cost_episodes(eps, st, roster, players, acq, draft, curve, {"RB": 1})
    assert [w["kind"] for w in c.weeks] == ["missed"]


def test_fewer_than_three_games_falls_back_to_preseason_per_game():
    st = _states([(1, 1, "played", 30.0, 7), (1, 2, "played", 28.0, 7)])
    roster = pl.DataFrame([{"player_id": 1, "week": 1, "proj_points": 18.0}])
    players = pl.DataFrame({"player_id": [1], "season_proj": [100.0]})
    base = val.baseline(st, roster, players, 1, set(), preseason={1: 14.7})
    assert base.value == pytest.approx(14.7) and base.source == "preseason proj per game"
    # No frozen board: ESPN's week-1 projection, still never the 2-game average.
    assert val.baseline(st, roster, players, 1, set()).value == pytest.approx(18.0)


def test_pickup_with_few_games_since_falls_back_to_season_average_first():
    st = _states([(1, w, "played", 10.0, 7) for w in (1, 2, 3)] + [(1, 4, "played", 30.0, 9)])
    roster = pl.DataFrame(schema={"player_id": pl.Int64, "week": pl.Int64, "proj_points": pl.Float64})
    players = pl.DataFrame({"player_id": [1], "season_proj": [None]},
                           schema_overrides={"season_proj": pl.Float64})
    base = val.baseline(st, roster, players, 1, set(), pickup_week=4, preseason={1: 5.0})
    assert base.value == pytest.approx(15.0) and base.games == 4


def test_known_absence_is_larger_of_ir_minimum_and_espn_gap():
    des = pl.DataFrame({"player_id": [1, 2], "week": [1, 1],
                        "designation": ["Injured Reserve", "Injured Reserve"],
                        "injury": [None, None]}, schema_overrides={"injury": pl.String})
    known = av.known_absences(des, {2: 7, 3: 6})
    assert known == {1: 4, 2: 7, 3: 6}    # Dell-like, Tyson-like, Jacobs-like


def test_known_weeks_at_draft_are_not_charged():
    st = _states([(1, w, "injured", 0, 7) for w in (1, 2, 3, 4, 5, 6)])
    [ep] = av.episodes(st, last_week=6)
    roster = pl.DataFrame([{"week": w, "team_id": 7, "player_id": 1, "slot": "IR",
                            "eligible": ["RB"], "points": 0.0, "proj_points": None}
                           for w in range(1, 7)], schema_overrides={"proj_points": pl.Float64})
    players = pl.DataFrame({"player_id": [1], "eligible": [["RB"]], "season_proj": [None]},
                           schema_overrides={"season_proj": pl.Float64})
    acq = pl.DataFrame(schema={"player_id": pl.Int64, "team_id": pl.Int64, "kind": pl.String,
                               "week": pl.Int64, "process_date": pl.Int64})
    draft = pl.DataFrame({"overall_pick": [50], "round": [4], "round_pick": [8],
                          "draft_team_id": [7], "player_id": [1], "keeper": [False]})
    [c] = val.cost_episodes([ep], st, roster, players, acq, draft, val.DraftCurve(20.0, -2.0, 10),
                            {"RB": 1}, preseason={1: 12.0}, known={1: 4})
    assert c.excused == [1, 2, 3, 4]
    assert [w["week"] for w in c.weeks] == [5, 6]
