"""What each injury cost: draft capital, lineup points, and matchups flipped.

**Baseline -- what a healthy player was worth per week.** His average over the games
he played this season, leaving out every exit game (the game he got hurt in is not a
healthy game). **An average of fewer than :data:`MIN_GAMES` games is never used**, not
even as a last resort. Instead, in order:

1. ESPN's preseason projection per game, from the draft-day board the pipeline froze
   (``board_frozen.parquet``: ``ESPN_Points / games``, where ``games`` is ESPN's own
   expected games -- 11 for Josh Jacobs, hurt going in, so his per-game rate is not
   diluted by games ESPN already expected him to miss);
2. ESPN's week-1 projection, for a season with no frozen board;
3. ESPN's first in-season weekly projection, for a player ESPN did not project before
   the season at all (a camp cut, a practice-squad call-up);
4. ESPN's current season projection over 17 games.

A **waiver pickup** is valued from the pickup on: his healthy games with the new team,
when there are :data:`MIN_GAMES` of them. A backup who became a starter is worth what
he was doing when he was picked up, not his season average as a backup.

**Draft capital.** A curve ``ppg = a + b * ln(pick)`` fitted to every drafted player's
healthy average says what a pick at each slot returns per week. Each game missed costs
the curve at the injured player's slot; the exit game costs whatever the curve value
exceeds what he scored. An exit game is only charged when he scored under
:data:`EXIT_GAME_SHARE` of his healthy average -- a game actually cut short. A waiver pickup cost no draft capital, so he has none to lose.

**Lineup value.** For each team-week the team carried an injury, the best lineup the
roster could field in hindsight is rebuilt twice -- as it was, and with the injured
players back at their baselines -- and the difference is the loss. Hindsight on both
sides keeps lineup mistakes out of it: if the manager benched the right replacement,
that is on the manager, not the injury. A player dropped mid-injury is put back on
the roster for the comparison. When two injured players share a week, the joint loss
is split in proportion to what each would have added alone.

**Matchups flipped.** Each team's actual score plus its lineup loss, against the
opponent's actual score plus *its* lineup loss: both teams healthy.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Tuple

import numpy as np
import polars as pl

from Scripts.injury_cost.availability import Episode
from Scripts.lineup_solver import optimal_lineup

#: Healthy games needed before a player's own average is trusted over a projection.
MIN_GAMES = 3

#: The game before an absence counts as the one he got hurt in only when he scored
#: under this share of his healthy average. A normal game followed by an absence is a
#: practice injury or a pregame scratch (Ladd McConkey, 2026 weeks 8-9), not a game cut
#: short, and charging it would turn every below-average outing into injury cost.
EXIT_GAME_SHARE = 0.5

#: Games in an NFL season, for spreading a season projection.
SEASON_GAMES = 17

POINTS = "pts"


# --- baselines -----------------------------------------------------------------------


@dataclass
class Baseline:
    """A healthy player's expected points per game and where it came from."""

    value: float
    source: str
    games: int


def exit_weeks(episodes: Sequence[Episode]) -> Dict[int, set]:
    """Player id -> the weeks he got hurt in (never healthy games)."""
    out: Dict[int, set] = {}
    for ep in episodes:
        if ep.exit_week is not None:
            out.setdefault(ep.player_id, set()).add(ep.exit_week)
    return out


def healthy_games(states: pl.DataFrame, player_id: int, exits: set,
                  from_week: int = 1) -> List[float]:
    """Points in each healthy game a player played from ``from_week`` on."""
    rows = states.filter((pl.col("player_id") == player_id) & (pl.col("state") == "played")
                         & (pl.col("week") >= from_week))
    return [p for w, p in rows.select("week", "points").iter_rows() if w not in exits]


def baseline(states: pl.DataFrame, rosters: pl.DataFrame, players: pl.DataFrame,
             player_id: int, exits: set, pickup_week: Optional[int] = None,
             preseason: Optional[Dict[int, float]] = None) -> Baseline:
    """A player's healthy points per game. See the module docstring for the order.

    Args:
        states: :func:`Scripts.injury_cost.availability.classify`.
        rosters: :func:`Scripts.injury_cost.raw.rosters` (for weekly projections).
        players: :func:`Scripts.injury_cost.raw.players` (for the season projection).
        player_id: The player.
        exits: His exit-game weeks.
        pickup_week: For a waiver pickup, the week he joined the team carrying the loss.
        preseason: Player id -> ESPN preseason points per game
            (:func:`Scripts.injury_cost.raw.preseason_per_game`).

    Returns:
        Baseline: The value, a human-readable source and the games behind it.
    """
    if pickup_week is not None:
        since = healthy_games(states, player_id, exits, from_week=pickup_week)
        if len(since) >= MIN_GAMES:
            return Baseline(float(np.mean(since)), f"healthy avg since pickup ({len(since)} g)",
                            len(since))
    games = healthy_games(states, player_id, exits)
    if len(games) >= MIN_GAMES:
        return Baseline(float(np.mean(games)), f"healthy avg ({len(games)} g)", len(games))
    if preseason and preseason.get(player_id):
        return Baseline(preseason[player_id], "preseason proj per game", len(games))
    proj = (rosters.filter((pl.col("player_id") == player_id)
                           & pl.col("proj_points").is_not_null() & (pl.col("proj_points") > 0))
            .sort("week").select("week", "proj_points").head(1))
    if not proj.is_empty():
        week, value = proj.row(0)
        label = "preseason proj (ESPN wk 1)" if week == 1 else f"no preseason proj; ESPN wk {week}"
        return Baseline(float(value), label, len(games))
    season = players.filter(pl.col("player_id") == player_id)["season_proj"]
    if len(season) and season[0]:
        return Baseline(float(season[0]) / SEASON_GAMES, "ESPN season proj / 17", len(games))
    return Baseline(0.0, "no projection", len(games))


# --- draft capital ---------------------------------------------------------------------


@dataclass(frozen=True)
class DraftCurve:
    """``ppg = a + b * ln(pick)``, floored at zero."""

    a: float
    b: float
    n: int

    def __call__(self, pick: int) -> float:
        return max(0.0, self.a + self.b * math.log(max(1, pick)))


def fit_draft_curve(picks: Sequence[Tuple[int, float]]) -> DraftCurve:
    """Fit the pick-value curve.

    Takes ``(overall_pick, healthy_ppg)`` pairs so seasons can be pooled: pass every
    season's pairs together and the curve is the league's, not one draft's.

    Args:
        picks: One pair per drafted player with at least :data:`MIN_GAMES` healthy games.

    Returns:
        DraftCurve: The fitted curve.

    Raises:
        ValueError: With fewer than ten picks -- too few to fit a curve.
    """
    if len(picks) < 10:
        raise ValueError(f"Only {len(picks)} drafted players with {MIN_GAMES}+ healthy games.")
    x = np.log(np.array([p for p, _ in picks], dtype=float))
    y = np.array([v for _, v in picks], dtype=float)
    b, a = np.polyfit(x, y, 1)
    return DraftCurve(a=float(a), b=float(b), n=len(picks))


def draft_pairs(draft: pl.DataFrame, states: pl.DataFrame, exits: Dict[int, set]
                ) -> List[Tuple[int, float]]:
    """``(overall_pick, healthy_ppg)`` for every drafted player with enough games."""
    out = []
    for pick, pid in draft.select("overall_pick", "player_id").iter_rows():
        games = healthy_games(states, pid, exits.get(pid, set()))
        if len(games) >= MIN_GAMES:
            out.append((pick, float(np.mean(games))))
    return out


# --- acquisition ------------------------------------------------------------------------


@dataclass
class Acquisition:
    """How the team carrying an injury came to have the player."""

    kind: str                      # DRAFT, ADD, TRADE
    week: Optional[int] = None     # for ADD/TRADE
    pick: Optional[int] = None     # overall pick, when he was drafted by anyone
    round: Optional[int] = None
    round_pick: Optional[int] = None


def acquisition(ep: Episode, acquisitions: pl.DataFrame, draft: pl.DataFrame) -> Acquisition:
    """How ``ep.owner_id`` got ``ep.player_id`` before the injury.

    Args:
        ep: The episode, with its owner set.
        acquisitions: :func:`Scripts.injury_cost.raw.acquisitions`.
        draft: :func:`Scripts.injury_cost.raw.draft`.

    Returns:
        Acquisition: The latest acquisition by the owner on or before the reference
        week (exit game, else first missed week). ``DRAFT`` when there is none --
        a drafted player has no add.
    """
    ref = ep.exit_week if ep.exit_week is not None else ep.start
    hit = (acquisitions.filter((pl.col("player_id") == ep.player_id)
                               & (pl.col("team_id") == ep.owner_id) & (pl.col("week") <= ref))
           .sort("process_date"))
    pick = draft.filter(pl.col("player_id") == ep.player_id)
    drafted = {} if pick.is_empty() else {
        "pick": int(pick["overall_pick"][0]), "round": int(pick["round"][0]),
        "round_pick": int(pick["round_pick"][0])}
    if hit.is_empty() or hit["kind"][-1] == "DRAFT":
        return Acquisition("DRAFT", **drafted)
    return Acquisition(hit["kind"][-1], week=int(hit["week"][-1]), **drafted)


# --- lineup counterfactual ----------------------------------------------------------------


def _rows(rosters: pl.DataFrame, team_id: int, week: int) -> List[dict]:
    """A team-week roster as solver rows."""
    frame = rosters.filter((pl.col("team_id") == team_id) & (pl.col("week") == week))
    return [{"player_id": r["player_id"], "slotPosition": r["slot"],
             "eligiblePositions": r["eligible"], POINTS: r["points"]}
            for r in frame.iter_rows(named=True)]


def _best(rows: List[dict], slots: Dict[str, int]) -> float:
    """Hindsight-best lineup total."""
    return optimal_lineup(rows, slots, POINTS, respect_locks=False)[1]


def _healthy(rows: List[dict], healthy: Dict[int, float], eligible: Dict[int, list]
             ) -> List[dict]:
    """The roster with ``healthy`` players back at their baselines.

    IR-slot players cannot be started, so they are left out -- except the ones being
    made healthy, who are seated wherever they sat (or added, if dropped).
    """
    out, seen = [], set()
    for r in rows:
        pid = r["player_id"]
        if pid in healthy:
            out.append({**r, POINTS: healthy[pid]})
            seen.add(pid)
        elif r["slotPosition"] != "IR":
            out.append(r)
    for pid, value in healthy.items():
        if pid not in seen:
            out.append({"player_id": pid, "slotPosition": "BE",
                        "eligiblePositions": eligible.get(pid, []), POINTS: value})
    return out


def lineup_losses(charges: Dict[Tuple[int, int], Dict[int, float]], rosters: pl.DataFrame,
                  slots: Dict[str, int], eligible: Dict[int, list]
                  ) -> Dict[Tuple[int, int, int], float]:
    """Points each injured player cost his team each week.

    Args:
        charges: ``(team_id, week) -> {player_id: expected points}``.
        rosters: :func:`Scripts.injury_cost.raw.rosters`.
        slots: Starting slots.
        eligible: Player id -> eligible slot names, for players no longer rostered.

    Returns:
        dict: ``(team_id, week, player_id) -> points lost`` (never negative).
    """
    out: Dict[Tuple[int, int, int], float] = {}
    for (team_id, week), healthy in charges.items():
        rows = _rows(rosters, team_id, week)
        base = _best(_healthy(rows, {}, eligible), slots)
        joint = max(0.0, _best(_healthy(rows, healthy, eligible), slots) - base)
        alone = {pid: max(0.0, _best(_healthy(rows, {pid: v}, eligible), slots) - base)
                 for pid, v in healthy.items()}
        total = sum(alone.values())
        for pid in healthy:
            share = (alone[pid] / total) if total > 0 else 1.0 / len(healthy)
            out[(team_id, week, pid)] = round(joint * share, 2) if joint > 0 else 0.0
    return out


# --- per-episode costing ----------------------------------------------------------------


@dataclass
class Costed:
    """One injury episode, costed."""

    episode: Episode
    acquired: Acquisition
    baseline: Baseline
    dc_per_week: float
    weeks: List[dict] = field(default_factory=list)
    excused: List[int] = field(default_factory=list)   # known at the draft; not charged

    @property
    def lineup_lost(self) -> float:
        return round(sum(w["lineup_lost"] for w in self.weeks), 2)

    @property
    def dc_lost(self) -> float:
        return round(sum(w["dc_lost"] for w in self.weeks), 2)

    @property
    def games_missed(self) -> int:
        return sum(1 for w in self.weeks if w["kind"] == "missed")


def cost_episodes(episodes: Sequence[Episode], states: pl.DataFrame, rosters: pl.DataFrame,
                  players: pl.DataFrame, acquisitions: pl.DataFrame, draft: pl.DataFrame,
                  curve: DraftCurve, slots: Dict[str, int],
                  preseason: Optional[Dict[int, float]] = None,
                  known: Optional[Dict[int, int]] = None) -> List[Costed]:
    """Cost every episode: baseline, draft capital, and lineup loss week by week.

    Args:
        episodes: :func:`Scripts.injury_cost.availability.episodes`.
        states: :func:`Scripts.injury_cost.availability.classify`.
        rosters: :func:`Scripts.injury_cost.raw.rosters`.
        players: :func:`Scripts.injury_cost.raw.players`.
        acquisitions: :func:`Scripts.injury_cost.raw.acquisitions`.
        draft: :func:`Scripts.injury_cost.raw.draft`.
        curve: :func:`fit_draft_curve`.
        slots: Starting slots.
        preseason: Player id -> ESPN preseason points per game, when known.
        known: Player id -> games already known to be missed at the draft
            (:func:`Scripts.injury_cost.availability.known_absences`). The first that
            many games of an absence that was already under way in week 1 are excused,
            for draft capital and lineup points alike -- unless the team carrying it
            picked him up off waivers, which a drafter's knowledge does not cover.

    Returns:
        list: One :class:`Costed` per episode.
    """
    exits = exit_weeks(episodes)
    eligible = dict(players.select("player_id", "eligible").iter_rows())
    costed: List[Costed] = []
    charges: Dict[Tuple[int, int], Dict[int, float]] = {}
    for ep in episodes:
        acq = acquisition(ep, acquisitions, draft)
        base = baseline(states, rosters, players, ep.player_id, exits.get(ep.player_id, set()),
                        pickup_week=acq.week if acq.kind == "ADD" else None,
                        preseason=preseason)
        dc = curve(acq.pick) if (acq.pick is not None and acq.kind != "ADD") else 0.0
        c = Costed(ep, acq, base, round(dc, 2))
        if ep.exit_week is not None and (ep.exit_points or 0.0) < EXIT_GAME_SHARE * base.value:
            c.weeks.append({"week": ep.exit_week, "kind": "exit", "actual": ep.exit_points,
                            "expected": round(base.value, 2),
                            "dc_lost": round(max(0.0, dc - (ep.exit_points or 0.0)), 2),
                            "held_by": ep.owner_id})
            charges.setdefault((ep.owner_id, ep.exit_week), {})[ep.player_id] = base.value
        skip = 0
        if known and ep.start == 1 and ep.exit_week is None and acq.kind != "ADD":
            skip = known.get(ep.player_id, 0)
        c.excused = ep.missed_weeks[:skip]
        for week in ep.missed_weeks[skip:]:
            c.weeks.append({"week": week, "kind": "missed", "actual": 0.0,
                            "expected": round(base.value, 2), "dc_lost": round(dc, 2),
                            "held_by": ep.holders.get(week)})
            charges.setdefault((ep.owner_id, week), {})[ep.player_id] = base.value
        costed.append(c)
    losses = lineup_losses(charges, rosters, slots, eligible)
    for c in costed:
        for w in c.weeks:
            w["lineup_lost"] = losses.get((c.episode.owner_id, w["week"], c.episode.player_id), 0.0)
    return costed


# --- matchups --------------------------------------------------------------------------


def team_week_losses(costed: Sequence[Costed]) -> Dict[Tuple[int, int], float]:
    """``(team_id, week) -> total lineup points lost``."""
    out: Dict[Tuple[int, int], float] = {}
    for c in costed:
        for w in c.weeks:
            key = (c.episode.owner_id, w["week"])
            out[key] = out.get(key, 0.0) + w["lineup_lost"]
    return out


def _result(a: float, b: float) -> str:
    return "W" if a > b else ("L" if a < b else "T")


def replay(matchups: pl.DataFrame, losses: Dict[Tuple[int, int], float],
           weeks: Sequence[int]) -> pl.DataFrame:
    """Every final matchup, as played and with both teams healthy.

    Args:
        matchups: :func:`Scripts.injury_cost.raw.matchups`.
        losses: :func:`team_week_losses`.
        weeks: Completed weeks to include.

    Returns:
        pl.DataFrame: One row per team per game -- ``week``, ``team_id``, ``opp_id``,
        ``points``, ``opp_points``, ``lost``, ``opp_lost``, ``healthy_points``,
        ``healthy_opp_points``, ``result``, ``healthy_result``, ``flipped``.
    """
    rows = []
    for g in matchups.filter(pl.col("final") & pl.col("week").is_in(list(weeks))).iter_rows(named=True):
        for me, opp, mine, theirs in ((g["home_id"], g["away_id"], g["home_points"], g["away_points"]),
                                      (g["away_id"], g["home_id"], g["away_points"], g["home_points"])):
            lost, opp_lost = losses.get((me, g["week"]), 0.0), losses.get((opp, g["week"]), 0.0)
            hp, hop = mine + lost, theirs + opp_lost
            actual, healthy = _result(mine, theirs), _result(round(hp, 2), round(hop, 2))
            rows.append({"week": g["week"], "team_id": me, "opp_id": opp, "points": mine,
                         "opp_points": theirs, "lost": round(lost, 2),
                         "opp_lost": round(opp_lost, 2), "healthy_points": round(hp, 2),
                         "healthy_opp_points": round(hop, 2), "result": actual,
                         "healthy_result": healthy, "flipped": actual != healthy})
    return pl.DataFrame(rows)
