"""Parse a ``Scripts.backup_league`` snapshot into the frames the report needs.

Reading the raw ESPN JSON rather than the pipeline's ``lineups`` store is deliberate:
the store's columns have drifted across seasons (2025 has no ``injury_status``, no
fixtures in its meta), while the backup is the same ESPN views for every season ESPN
serves under ``/seasons/<y>`` -- 2019 on. One parser, every season.

**What ESPN does and does not keep historically.** A weekly ``mBoxscore`` keeps the
lineup slot each player sat in that week and his actual and projected points for
that week. It does *not* keep that week's injury designation: ``injuryStatus`` on a
past week's roster is today's status. Designations come from elsewhere -- see
:mod:`Scripts.injury_cost.availability`.

**"Played" is stat 210.** A player who sat out still gets an actual-stats row for the
week, with zero points and no stat ``210`` (games played). A player who played and
scored zero has ``210 == 1``. Points alone cannot tell those apart.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

import polars as pl
from espn_api.football.constant import POSITION_MAP, PRO_TEAM_MAP

#: ESPN stat id for games played.
GAMES_PLAYED_STAT = "210"

#: ``statSourceId`` 0 is actual, 1 is projected; ``statSplitTypeId`` 1 is one week.
ACTUAL, PROJECTED, WEEKLY_SPLIT, SEASON_SPLIT = 0, 1, 1, 0

#: Lineup slots that do not score.
BENCH_SLOTS = ("BE", "IR")

#: Player positions by ``defaultPositionId`` (not the slot map -- ids differ).
POSITION_BY_ID = {1: "QB", 2: "RB", 3: "WR", 4: "TE", 5: "K", 16: "D/ST"}


def espn_raw_dir(backup: Path) -> Path:
    """Resolve the ``espn_raw`` directory inside a backup.

    Args:
        backup: The backup directory (``Data/Backups/<name>``) or its ``espn_raw``.

    Returns:
        Path: The ``espn_raw`` directory.

    Raises:
        FileNotFoundError: When neither path holds ``league/mSettings.json``.
    """
    for candidate in (backup / "espn_raw", backup):
        if (candidate / "league" / "mSettings.json").exists():
            return candidate
    raise FileNotFoundError(f"No espn_raw/league/mSettings.json under {backup}")


def _load(root: Path, rel: str) -> Dict[str, Any]:
    """Read one JSON view from the backup.

    Args:
        root: The ``espn_raw`` directory.
        rel: Path relative to it, without ``.json``.

    Returns:
        dict: The parsed view.
    """
    with open(root / f"{rel}.json") as fh:
        return json.load(fh)


def slot_name(slot_id: int) -> str:
    """ESPN lineup slot id to its name (``23`` -> ``RB/WR/TE``)."""
    return POSITION_MAP.get(int(slot_id), str(slot_id))


def _season_of(root: Path) -> int:
    """The season this backup is for."""
    return int(_load(root, "league/mSettings")["seasonId"])


def _week_stat(stats: Iterable[dict], week: int, source: int,
               season: int) -> Optional[dict]:
    """The one-week stat line for ``week`` of ``season`` from ``source``.

    ``season`` is not optional: ESPN's player records carry last season's weekly
    lines beside this season's under the same ``scoringPeriodId``.
    """
    for s in stats or []:
        if (s.get("scoringPeriodId") == week and s.get("statSourceId") == source
                and s.get("statSplitTypeId") == WEEKLY_SPLIT and s.get("seasonId") == season):
            return s
    return None


# --- league ---------------------------------------------------------------------


def settings(root: Path) -> Dict[str, Any]:
    """Season, regular-season length and starting slots.

    Args:
        root: The ``espn_raw`` directory.

    Returns:
        dict: ``season``, ``regular_season_weeks`` and ``starting_slots`` (slot name
        to count, bench and IR excluded) -- the shape
        :func:`Scripts.lineup_solver.optimal_lineup` takes.
    """
    raw = _load(root, "league/mSettings")
    st = raw["settings"]
    counts = st["rosterSettings"]["lineupSlotCounts"]
    starting = {slot_name(int(k)): int(v) for k, v in counts.items()
                if int(v) > 0 and slot_name(int(k)) not in BENCH_SLOTS}
    return {
        "season": int(raw["seasonId"]),
        "league_name": st.get("name", "").strip(),
        "regular_season_weeks": int(st["scheduleSettings"]["matchupPeriodCount"]),
        "starting_slots": starting,
    }


def teams(root: Path) -> pl.DataFrame:
    """One row per fantasy team.

    Args:
        root: The ``espn_raw`` directory.

    Returns:
        pl.DataFrame: ``team_id``, ``team_name``, ``owner`` (primary owner's first
        and last name, which is how the pipeline's ``team_owner`` reads).
    """
    raw = _load(root, "league/mTeam")
    members = {m["id"]: f"{m.get('firstName', '')} {m.get('lastName', '')}".strip()
               for m in raw.get("members", [])}
    rows = []
    for t in raw["teams"]:
        owner_id = t.get("primaryOwner") or (t.get("owners") or [None])[0]
        rows.append({"team_id": int(t["id"]), "team_name": (t.get("name") or "").strip(),
                     "owner": members.get(owner_id) or f"Team {t['id']}"})
    return pl.DataFrame(rows)


def draft(root: Path) -> pl.DataFrame:
    """Every draft pick.

    Args:
        root: The ``espn_raw`` directory.

    Returns:
        pl.DataFrame: ``overall_pick``, ``round``, ``round_pick``, ``draft_team_id``,
        ``player_id``, ``keeper``.
    """
    picks = _load(root, "league/mDraftDetail")["draftDetail"].get("picks", [])
    return pl.DataFrame(
        [{"overall_pick": int(p["overallPickNumber"]), "round": int(p["roundId"]),
          "round_pick": int(p["roundPickNumber"]), "draft_team_id": int(p["teamId"]),
          "player_id": int(p["playerId"]), "keeper": bool(p.get("keeper"))}
         for p in picks],
        schema={"overall_pick": pl.Int64, "round": pl.Int64, "round_pick": pl.Int64,
                "draft_team_id": pl.Int64, "player_id": pl.Int64, "keeper": pl.Boolean})


def matchups(root: Path, regular_season_weeks: int) -> pl.DataFrame:
    """Regular-season head-to-head results.

    Args:
        root: The ``espn_raw`` directory.
        regular_season_weeks: Matchup periods in the regular season.

    Returns:
        pl.DataFrame: ``week``, ``home_id``, ``away_id``, ``home_points``,
        ``away_points``, ``final`` (ESPN has declared a winner). Byes (no away team)
        are dropped.
    """
    rows = []
    for g in _load(root, "league/mMatchupScore")["schedule"]:
        week = int(g["matchupPeriodId"])
        if week > regular_season_weeks or "away" not in g:
            continue
        rows.append({"week": week, "home_id": int(g["home"]["teamId"]),
                     "away_id": int(g["away"]["teamId"]),
                     "home_points": float(g["home"].get("totalPoints") or 0.0),
                     "away_points": float(g["away"].get("totalPoints") or 0.0),
                     "final": g.get("winner") not in (None, "UNDECIDED")})
    return pl.DataFrame(rows)


# --- weekly rosters ---------------------------------------------------------------


def weeks_present(root: Path) -> List[int]:
    """Weeks the backup holds a box score for, ascending."""
    return sorted(int(p.name.split("_")[1]) for p in (root / "weeks").glob("week_*")
                  if (p / "mBoxscore.json").exists())


def acquisitions(root: Path) -> pl.DataFrame:
    """Every executed move that put a player on a team: draft, add, or trade.

    ``mRoster`` cannot answer this for a past week -- it returns today's roster
    whatever ``scoringPeriodId`` asks for -- so the answer comes from the weekly
    ``mTransactions2`` logs, deduplicated on transaction id (the same transaction
    appears in more than one week's file).

    Args:
        root: The ``espn_raw`` directory.

    Returns:
        pl.DataFrame: ``player_id``, ``team_id``, ``kind`` (``DRAFT``, ``ADD`` or
        ``TRADE``), ``week`` (the scoring period it was processed in) and
        ``process_date`` (epoch ms), one row per acquisition.
    """
    seen: Dict[str, dict] = {}
    for week in weeks_present(root):
        path = root / "weeks" / f"week_{week:02d}" / "mTransactions2.json"
        if path.exists():
            for tx in _load(root, f"weeks/week_{week:02d}/mTransactions2").get("transactions", []):
                seen[tx["id"]] = tx
    rows = []
    for tx in seen.values():
        if tx.get("status") != "EXECUTED":
            continue
        for item in tx.get("items") or []:
            kind = item.get("type")
            if kind not in ("DRAFT", "ADD", "TRADE") or int(item.get("toTeamId") or 0) <= 0:
                continue
            rows.append({"player_id": int(item["playerId"]), "team_id": int(item["toTeamId"]),
                         "kind": kind, "week": int(tx.get("scoringPeriodId") or 0),
                         "process_date": int(tx.get("processDate") or 0)})
    return pl.DataFrame(rows, schema={"player_id": pl.Int64, "team_id": pl.Int64,
                                      "kind": pl.String, "week": pl.Int64,
                                      "process_date": pl.Int64})


def rosters(root: Path, weeks: Optional[Iterable[int]] = None) -> pl.DataFrame:
    """Every rostered player, every week, in the slot he actually sat in.

    Args:
        root: The ``espn_raw`` directory.
        weeks: Weeks to read; all present when None.

    Returns:
        pl.DataFrame: ``week``, ``team_id``, ``player_id``, ``player_name``,
        ``position``, ``pro_team``, ``slot``, ``eligible`` (slot names),
        ``points``, ``played``, ``proj_points``.
    """
    rows = []
    season = _season_of(root)
    for week in (weeks if weeks is not None else weeks_present(root)):
        box = _load(root, f"weeks/week_{week:02d}/mBoxscore")
        for g in box["schedule"]:
            if int(g["matchupPeriodId"]) != week:
                continue
            for side in ("home", "away"):
                if side not in g:
                    continue
                team_id = int(g[side]["teamId"])
                entries = (g[side].get("rosterForCurrentScoringPeriod") or {}).get("entries", [])
                for e in entries:
                    player = e["playerPoolEntry"]["player"]
                    actual = _week_stat(player.get("stats"), week, ACTUAL, season)
                    proj = _week_stat(player.get("stats"), week, PROJECTED, season)
                    pid = int(e["playerId"])
                    rows.append({
                        "week": week, "team_id": team_id, "player_id": pid,
                        "player_name": player.get("fullName"),
                        "position": POSITION_BY_ID.get(player.get("defaultPositionId"), "?"),
                        "pro_team": PRO_TEAM_MAP.get(player.get("proTeamId"), "FA"),
                        "slot": slot_name(e["lineupSlotId"]),
                        "eligible": [slot_name(s) for s in player.get("eligibleSlots", [])],
                        "points": float((actual or {}).get("appliedTotal") or 0.0),
                        "played": _played(actual),
                        "proj_points": float(proj["appliedTotal"]) if proj else None,
                    })
    return pl.DataFrame(rows, schema_overrides={"proj_points": pl.Float64})


def _played(actual: Optional[dict]) -> bool:
    """Whether an actual-stats row records a game played (stat 210)."""
    if not actual:
        return False
    return float((actual.get("stats") or {}).get(GAMES_PLAYED_STAT) or 0.0) >= 1.0


# --- every player, rostered or not --------------------------------------------------


def player_weeks(root: Path, roster_frame: pl.DataFrame) -> pl.DataFrame:
    """Actual points and games played for every player, every week -- free agents too.

    A player dropped mid-injury is no longer in any box score, but whether he was
    still out matters: that is how long his old team carries the loss. The backup's
    ``kona_player_info`` view holds weekly actuals for the whole player pool; box
    scores fill in anyone it omits.

    Args:
        root: The ``espn_raw`` directory.
        roster_frame: From :func:`rosters`.

    Returns:
        pl.DataFrame: ``player_id``, ``week``, ``points``, ``played``,
        ``stat_pro_team`` (the NFL team on that week's stat line -- right for a
        player traded mid-season, where the player record only has today's team).
    """
    rows = {}
    season = _season_of(root)
    for p in _load(root, "players/kona_player_info").get("players", []):
        player = p["player"]
        for s in player.get("stats") or []:
            if (s.get("statSourceId") != ACTUAL or s.get("statSplitTypeId") != WEEKLY_SPLIT
                    or s.get("seasonId") != season):
                continue
            key = (int(player["id"]), int(s["scoringPeriodId"]))
            rows[key] = {"player_id": key[0], "week": key[1],
                         "points": float(s.get("appliedTotal") or 0.0), "played": _played(s),
                         "stat_pro_team": PRO_TEAM_MAP.get(s.get("proTeamId"))}
    for r in roster_frame.select("player_id", "week", "points", "played").iter_rows(named=True):
        rows.setdefault((r["player_id"], r["week"]), {**r, "stat_pro_team": None})
    return pl.DataFrame(list(rows.values()),
                        schema={"player_id": pl.Int64, "week": pl.Int64, "points": pl.Float64,
                                "played": pl.Boolean, "stat_pro_team": pl.String})


def players(root: Path, roster_frame: pl.DataFrame) -> pl.DataFrame:
    """One row per player who appears anywhere in the backup.

    Args:
        root: The ``espn_raw`` directory.
        roster_frame: From :func:`rosters`.

    Returns:
        pl.DataFrame: ``player_id``, ``player_name``, ``position``, ``pro_team``
        (current), ``eligible``, ``season_proj`` (ESPN's season projection total,
        a last-resort baseline).
    """
    out: Dict[int, Dict[str, Any]] = {}
    season = _season_of(root)
    for p in _load(root, "players/kona_player_info").get("players", []):
        player = p["player"]
        season_proj = next((s.get("appliedTotal") for s in player.get("stats") or []
                            if s.get("statSourceId") == PROJECTED
                            and s.get("statSplitTypeId") == SEASON_SPLIT
                            and s.get("seasonId") == season), None)
        out[int(player["id"])] = {
            "player_id": int(player["id"]), "player_name": player.get("fullName"),
            "position": POSITION_BY_ID.get(player.get("defaultPositionId"), "?"),
            "pro_team": PRO_TEAM_MAP.get(player.get("proTeamId"), "FA"),
            "eligible": [slot_name(s) for s in player.get("eligibleSlots", [])],
            "season_proj": float(season_proj) if season_proj is not None else None}
    latest = roster_frame.sort("week").group_by("player_id").last()
    for r in latest.iter_rows(named=True):
        out.setdefault(r["player_id"], {
            "player_id": r["player_id"], "player_name": r["player_name"],
            "position": r["position"], "pro_team": r["pro_team"],
            "eligible": r["eligible"], "season_proj": None})
    return pl.DataFrame(list(out.values()),
                        schema_overrides={"season_proj": pl.Float64,
                                          "eligible": pl.List(pl.String)})


# --- preseason projections -------------------------------------------------------------


def preseason_per_game(backup: Path) -> Dict[int, float]:
    """ESPN's preseason projection per game, from the draft-day board in the backup.

    ``backup_league`` copies the pipeline's ``board_frozen.parquet`` -- the board as it
    stood at the draft -- into ``local_store/``. ``ESPN_Points`` is ESPN's season
    projection in this league's scoring and ``games`` the games ESPN expected him to
    play, so the ratio is a per-game rate for the games he was expected to play.

    Args:
        backup: The backup directory (or its ``espn_raw``).

    Returns:
        dict: Player id -> points per game. Empty when the backup has no frozen board
        (seasons before the pipeline froze one); callers fall back to ESPN's week-1
        projection.
    """
    for base in (backup, backup.parent):
        path = base / "local_store" / "board_frozen.parquet"
        if path.exists():
            board = pl.read_parquet(path, columns=["player_id", "games", "ESPN_Points"])
            board = board.filter(pl.col("ESPN_Points").is_not_null() & (pl.col("ESPN_Points") > 0)
                                 & (pl.col("games") > 0))
            return {int(pid): float(pts) / float(g)
                    for pid, g, pts in board.select("player_id", "games", "ESPN_Points").iter_rows()}
    return {}


def expected_games_missed(backup: Path, season_games: int = 17) -> Dict[int, int]:
    """Games ESPN's draft-day projection expected each player to miss.

    The frozen board's ``games`` is ESPN's projected games played (Josh Jacobs 2026:
    11), so ``season_games - games`` is the absence already known at the draft.

    Args:
        backup: The backup directory (or its ``espn_raw``).
        season_games: Games in the NFL season.

    Returns:
        dict: Player id -> games expected missed, only where positive. Empty without
        a frozen board.
    """
    for base in (backup, backup.parent):
        path = base / "local_store" / "board_frozen.parquet"
        if path.exists():
            board = pl.read_parquet(path, columns=["player_id", "games"])
            return {int(pid): int(round(season_games - g))
                    for pid, g in board.iter_rows() if g is not None and g < season_games}
    return {}
