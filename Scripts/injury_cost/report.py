"""Assemble the injury-cost report and render it as one self-contained HTML page.

:func:`build` runs the whole chain for one backup and returns a plain dict -- the
page's data. :func:`render` drops that dict into ``template.html``. Keeping the two
apart means a second season is one more call to :func:`build`, and the numbers can be
checked without opening a browser.
"""

from __future__ import annotations

import datetime as dt
import json
from html import escape as html_escape
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import polars as pl

from Scripts import paths
from Scripts.injury_cost import availability as av
from Scripts.injury_cost import raw
from Scripts.injury_cost import value as val

TEMPLATE = Path(__file__).with_name("template.html")
DATA_MARKER = "/*__DATA__*/null"


@dataclass
class Inputs:
    """Everything parsed from one backup, kept together for the report."""

    settings: Dict[str, Any]
    teams: pl.DataFrame
    rosters: pl.DataFrame
    player_weeks: pl.DataFrame
    players: pl.DataFrame
    matchups: pl.DataFrame
    draft: pl.DataFrame
    acquisitions: pl.DataFrame
    preseason: Dict[int, float]
    expected_missed: Dict[int, int]


def load(backup: Path) -> Inputs:
    """Parse a ``backup_league`` directory.

    Args:
        backup: ``Data/Backups/<name>`` or its ``espn_raw``.

    Returns:
        Inputs: The parsed frames.
    """
    root = raw.espn_raw_dir(backup)
    settings = raw.settings(root)
    rosters = raw.rosters(root)
    return Inputs(settings=settings, teams=raw.teams(root), rosters=rosters,
                  player_weeks=raw.player_weeks(root, rosters),
                  players=raw.players(root, rosters),
                  matchups=raw.matchups(root, settings["regular_season_weeks"]),
                  draft=raw.draft(root), acquisitions=raw.acquisitions(root),
                  preseason=raw.preseason_per_game(backup),
                  expected_missed=raw.expected_games_missed(backup))


def last_final_week(matchups: pl.DataFrame) -> int:
    """The last regular-season week in which every matchup is final."""
    done = matchups.group_by("week").agg(pl.col("final").all()).filter(pl.col("final"))
    return int(done["week"].max()) if not done.is_empty() else 0


def clean_owner(name: str) -> str:
    """Collapse stray whitespace and fix an all-lowercase ESPN display name."""
    name = " ".join(name.split())
    return name.title() if name == name.lower() else name


def acquired_label(acq: val.Acquisition) -> str:
    """``R2.05 (#19)``, ``Waiver wk 6`` or ``Trade wk 8``."""
    if acq.kind == "ADD":
        return f"Waiver wk {acq.week}"
    if acq.kind == "TRADE":
        return f"Trade wk {acq.week}"
    if acq.pick is None:
        return "Draft"
    return f"R{acq.round}.{acq.round_pick:02d} (#{acq.pick})"


def _strip(states: pl.DataFrame, player_id: int, team_id: int, weeks: Sequence[int],
           charged: Dict[int, str]) -> List[str]:
    """One code per week for the page's week strip.

    ``exit`` hurt that game, ``out`` missed and on the team, ``dropped`` missed after
    the team let him go (still charged), ``played``, ``bye``, ``off`` not on the team.
    """
    rows = {r["week"]: r for r in states.filter(pl.col("player_id") == player_id).iter_rows(named=True)}
    out = []
    first, last = (min(charged), max(charged)) if charged else (0, 0)
    for w in weeks:
        r = rows.get(w, {})
        on_team = r.get("team_id") == team_id
        if w in charged:
            out.append(charged[w] if (charged[w] in ("exit", "known") or on_team) else "dropped")
        elif r.get("state") == "bye" and first < w < last:
            out.append("bye")      # a bye inside an absence, dropped or not
        elif not on_team:
            out.append("off")
        else:
            out.append({"played": "played", "bye": "bye"}.get(r.get("state"), "idle"))
    return out


def build(backup: Path, snapshot_dir: Optional[Path] = None,
          through_week: Optional[int] = None,
          schedule_csv: Path = paths.NFL_SCHEDULE_CSV) -> Dict[str, Any]:
    """Run the report for one league-season.

    Args:
        backup: ``Data/Backups/<name>`` from ``Scripts.backup_league``.
        snapshot_dir: Daily injury snapshots; ``Data/Injuries/<season>/snapshots``
            when None. Seasons without snapshots (before 2026) read the nflverse
            weekly injury report and reserve list instead; with neither, only the
            league IR slot counts as injury evidence, and the page says so.
        through_week: Last week to cost; the last fully final regular-season week
            when None.
        schedule_csv: nflverse schedule, for game dates.

    Returns:
        dict: The page data (see ``template.html`` for how it is read).
    """
    inp = load(backup)
    season = inp.settings["season"]
    last = through_week or last_final_week(inp.matchups)
    weeks = list(range(1, last + 1))

    snapshot_dir = snapshot_dir or (paths.DATA_DIR / "Injuries" / str(season) / "snapshots")
    snaps = av.load_snapshots(snapshot_dir)   # empty frame when the directory is missing
    if not snaps.is_empty():
        source = "snapshots"
        designations = av.snapshot_designations(snaps, av.game_dates(schedule_csv, season),
                                                inp.players, weeks)
    else:
        designations = av.nflverse_designations(season, weeks)
        source = "nflverse" if not designations.is_empty() else "ir_slot_only"
    states = av.classify(inp.rosters, inp.player_weeks, inp.players, designations, weeks)
    episodes = av.episodes(states, last)

    exits = val.exit_weeks(episodes)
    pairs = val.draft_pairs(inp.draft, states, exits)
    curve = val.fit_draft_curve(pairs)
    costed = val.cost_episodes(episodes, states, inp.rosters, inp.players, inp.acquisitions,
                               inp.draft, curve, inp.settings["starting_slots"],
                               preseason=inp.preseason,
                               known=av.known_absences(designations, inp.expected_missed))
    games = val.replay(inp.matchups, val.team_week_losses(costed), weeks)

    owners = {tid: clean_owner(o) for tid, o in inp.teams.select("team_id", "owner").iter_rows()}
    names = dict(inp.teams.select("team_id", "team_name").iter_rows())
    info = {r["player_id"]: r for r in inp.players.iter_rows(named=True)}

    teams = []
    for tid in sorted(owners):
        mine = [c for c in costed if c.episode.owner_id == tid]
        by_player: Dict[int, List[val.Costed]] = {}
        for c in mine:
            by_player.setdefault(c.episode.player_id, []).append(c)
        rows = []
        for pid, eps in by_player.items():
            charged = {w["week"]: ("exit" if w["kind"] == "exit" else "out")
                       for c in eps for w in c.weeks}
            charged.update({w: "known" for c in eps for w in c.excused})
            p = info.get(pid, {})
            injuries = sorted({c.episode.injury for c in eps
                               if c.episode.injury and c.episode.injury != "Not Specified"})
            rows.append({
                "player": p.get("player_name"), "pos": p.get("position"),
                "nfl": p.get("pro_team"), "acquired": acquired_label(eps[0].acquired),
                "kind": eps[0].acquired.kind,
                "injury": ", ".join(injuries) or "Undisclosed",
                "baseline": round(eps[0].baseline.value, 1),
                "baseline_source": eps[0].baseline.source,
                "dc_per_week": eps[0].dc_per_week,
                "games_missed": sum(c.games_missed for c in eps),
                "games_excused": sum(len(c.excused) for c in eps),
                "exit_games": sum(1 for c in eps for w in c.weeks if w["kind"] == "exit"),
                "dc_lost": round(sum(c.dc_lost for c in eps), 1),
                "lineup_lost": round(sum(c.lineup_lost for c in eps), 1),
                "ongoing": any(c.episode.ongoing for c in eps),
                "strip": _strip(states, pid, tid, weeks, charged),
                "weeks": sorted(({"week": w["week"], "kind": w["kind"],
                                  "expected": w["expected"], "actual": w["actual"],
                                  "lineup_lost": w["lineup_lost"], "dc_lost": w["dc_lost"]}
                                 for c in eps for w in c.weeks), key=lambda x: x["week"]),
            })
        rows.sort(key=lambda r: (-r["lineup_lost"], -r["dc_lost"]))
        g = games.filter(pl.col("team_id") == tid)
        flips = [{"week": r["week"], "opp": owners[r["opp_id"]], "points": r["points"],
                  "opp_points": r["opp_points"], "lost": r["lost"], "opp_lost": r["opp_lost"],
                  "healthy_points": r["healthy_points"],
                  "healthy_opp_points": r["healthy_opp_points"],
                  "result": r["result"], "healthy_result": r["healthy_result"]}
                 for r in g.filter(pl.col("flipped")).sort("week").iter_rows(named=True)]
        teams.append({
            "team_id": tid, "owner": owners[tid], "team_name": names[tid],
            "lineup_lost": round(sum(r["lineup_lost"] for r in rows), 1),
            "dc_lost": round(sum(r["dc_lost"] for r in rows), 1),
            "games_missed": sum(r["games_missed"] for r in rows),
            "players_hurt": len(rows),
            "record": _record(g["result"].to_list()),
            "healthy_record": _record(g["healthy_result"].to_list()),
            "wins_lost": sum(1 for f in flips if f["result"] == "L"),
            "wins_gifted": sum(1 for f in flips if f["result"] == "W"),
            "flips": flips, "players": rows,
        })
    teams.sort(key=lambda t: -t["lineup_lost"])

    flips_all = [{"week": r["week"], "winner": owners[r["team_id"]], "loser": owners[r["opp_id"]],
                  "score": [r["points"], r["opp_points"]],
                  "healthy": [r["healthy_points"], r["healthy_opp_points"]],
                  "lost": [r["lost"], r["opp_lost"]]}
                 for r in games.filter(pl.col("flipped") & (pl.col("result") == "W"))
                 .sort("week").iter_rows(named=True)]
    ties = games.filter(pl.col("flipped") & (pl.col("result") == "T")).height // 2
    return {
        "league": inp.settings["league_name"] or "League", "season": season,
        "through_week": last, "regular_weeks": inp.settings["regular_season_weeks"],
        "generated": dt.date.today().isoformat(),
        "designations": source,
        "curve": {"a": round(curve.a, 3), "b": round(curve.b, 3), "n": curve.n,
                  "points": [[p, round(v, 2)] for p, v in pairs]},
        "totals": {
            "lineup_lost": round(sum(t["lineup_lost"] for t in teams), 1),
            "dc_lost": round(sum(t["dc_lost"] for t in teams), 1),
            "games_missed": sum(t["games_missed"] for t in teams),
            "episodes": len(costed),
            "flips": len(flips_all) + ties,
            "benched_anyway": sum(1 for c in costed if c.lineup_lost == 0),
        },
        "teams": teams, "flips": flips_all,
    }


def _record(results: Sequence[str]) -> str:
    """``7-4`` or ``7-3-1``."""
    w, l, t = (sum(1 for r in results if r == k) for k in ("W", "L", "T"))
    return f"{w}-{l}" + (f"-{t}" if t else "")


def render(seasons: Sequence[Dict[str, Any]]) -> str:
    """The page, with every season's data embedded and a switcher between them.

    Args:
        seasons: :func:`build` results, one per season, in any order.

    Returns:
        str: HTML.
    """
    seasons = sorted(seasons, key=lambda d: d["season"])
    data = {"league": seasons[-1]["league"], "seasons": seasons}
    payload = json.dumps(data, separators=(",", ":")).replace("</", "<\\/")
    html = TEMPLATE.read_text()
    if DATA_MARKER not in html:
        raise ValueError(f"{TEMPLATE} has no {DATA_MARKER} placeholder.")
    title = html_escape(f"{data['league']}")
    return html.replace("__LEAGUE__", title, 1).replace(DATA_MARKER, payload)
