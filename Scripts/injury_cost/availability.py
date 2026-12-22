"""Who was out injured, which weeks, and which fantasy team carries the loss.

**A week is classified for each player as one of:**

* ``bye``     -- his NFL team did not play. Inferred from games actually played (any
  player on that team logged stat 210 that week), the same primitive
  :mod:`Scripts.injury.episodes` counts, so it needs no schedule file and is right
  for a player traded mid-season.
* ``played``  -- he logged a game.
* ``injured`` -- his team played, he did not, and either the injury report listed him
  (anything but ``Active`` or ``Suspension``) going into that game or his fantasy
  team had him in its IR slot that week.
* ``out``     -- his team played and he did not, with no injury evidence: a healthy
  scratch, a suspension, a player cut. Not an injury, and it ends an episode.

**Episodes.** A run of ``injured`` weeks -- opened by injury evidence, then extended by
every further game missed, listed or not (the rule :mod:`Scripts.injury.episodes`
uses for box-score absences) -- with byes bridging (a bye inside an absence
neither ends it nor counts as a game missed). The ``played`` week immediately before
the run -- byes between allowed -- is the **exit game**, the game he got hurt in.

**Who carries it.** The team that had him on its roster in the exit game, or in the
first missed week when there is no exit game (hurt before the season). That team
carries every missed week of the episode **even after dropping him**: a manager who
cuts an injured starter has not stopped losing the points he would have scored. A
player picked up while already injured carries no loss for the new team -- they did
not acquire a healthy player. An episode with no owner (injured while a free agent)
is dropped.

**Where designations come from.** :func:`snapshot_designations` reads the daily ESPN
injury snapshots (``Data/Injuries/<season>/snapshots``), taking for each game the
latest snapshot on or before game day. Those exist from 2026. For an earlier season,
write another provider returning the same frame -- the nflverse weekly injury report
is the natural source -- and pass it to :func:`classify`. With no provider at all,
only the league IR slot counts as evidence, which undercounts short absences.
"""

from __future__ import annotations

import datetime as dt
import warnings
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Sequence

import polars as pl

from Scripts.season_projections import normalise_name

#: Designations that are not an injury.
NOT_INJURY = ("Active", "Suspension")

#: nflverse schedule abbreviations that differ from ESPN's.
NFLVERSE_TO_ESPN = {"LA": "LAR", "WAS": "WSH"}

#: How long a player's last injury listing stands in for one the capped feed dropped.
#: The longest gap seen in 2026 is Josh Jacobs's 29 days.
MAX_LISTING_AGE_DAYS = 45

#: A pregame scratch is listed Active on game day and injured the morning after (Ladd
#: McConkey, 2026 week 9: back spasms). A listing this soon after a missed game counts.
LATE_SCRATCH_DAYS = 2

DESIGNATION_SCHEMA = {"player_id": pl.Int64, "week": pl.Int64, "designation": pl.String,
                      "injury": pl.String}


# --- NFL games -----------------------------------------------------------------------


def team_game_weeks(player_weeks: pl.DataFrame) -> pl.DataFrame:
    """The ``(pro_team, week)`` pairs in which that NFL team played a game.

    Args:
        player_weeks: :func:`Scripts.injury_cost.raw.player_weeks`.

    Returns:
        pl.DataFrame: ``pro_team``, ``week``.
    """
    return (player_weeks.filter(pl.col("played") & pl.col("stat_pro_team").is_not_null())
            .select(pl.col("stat_pro_team").alias("pro_team"), "week").unique())


def game_dates(schedule_csv: Path, season: int) -> pl.DataFrame:
    """Kickoff date of each NFL team's game each week.

    Args:
        schedule_csv: ``Data/NFL_Schedules.csv`` (nflverse schedule).
        season: Season year.

    Returns:
        pl.DataFrame: ``pro_team`` (ESPN abbreviation), ``week``, ``game_date``.
        Empty when the file has no games for ``season``.
    """
    sched = (pl.read_csv(schedule_csv, columns=["season", "game_type", "week", "gameday",
                                                "away_team", "home_team"],
                         infer_schema_length=0)
             .filter((pl.col("season") == str(season)) & (pl.col("game_type") == "REG")))
    both = pl.concat([sched.select("week", "gameday", pl.col("away_team").alias("t")),
                      sched.select("week", "gameday", pl.col("home_team").alias("t"))])
    return both.select(
        pl.col("t").replace(NFLVERSE_TO_ESPN).alias("pro_team"),
        pl.col("week").cast(pl.Int64),
        pl.col("gameday").str.to_date().alias("game_date"))


# --- designations -------------------------------------------------------------------


def load_snapshots(snapshot_dir: Path) -> pl.DataFrame:
    """Every daily ESPN injury snapshot, stacked.

    Args:
        snapshot_dir: ``.../Injuries/<season>/snapshots`` holding ``date=YYYY-MM-DD``
            partitions.

    Returns:
        pl.DataFrame: ``snap_date``, ``name_key``, ``position``, ``designation``,
        ``injury``. Empty when there are no snapshots.
    """
    frames = []
    for part in sorted(snapshot_dir.glob("date=*")):
        files = list(part.glob("*.parquet"))
        if not files:
            continue
        day = dt.date.fromisoformat(part.name.split("=", 1)[1])
        frame = pl.read_parquet(files[0])
        frames.append(frame.select(
            pl.lit(day).alias("snap_date"), "name_key", "position",
            pl.col("status").alias("designation"),
            pl.coalesce("injury_detail", "injury_type", "injury_location").alias("injury")))
    if not frames:
        return pl.DataFrame(schema={"snap_date": pl.Date, "name_key": pl.String,
                                    "position": pl.String, "designation": pl.String,
                                    "injury": pl.String})
    return pl.concat(frames, how="vertical_relaxed")


def snapshot_designations(snapshots: pl.DataFrame, dates: pl.DataFrame,
                          players: pl.DataFrame, weeks: Sequence[int]) -> pl.DataFrame:
    """Each player's injury designation going into each week's game.

    The designation used for a game is the player's **own latest listing** on or
    before game day -- ``Active`` listings included -- not "whatever that day's
    snapshot says". The ESPN endpoint returns at most ~25 players per NFL team (every
    2026 snapshot is exactly 800 rows), so a player on long-term IR drops out of the
    feed once fresher news crowds him out: Josh Jacobs is listed ``Out`` through Sep 16,
    absent until Oct 15, then ``Out`` again. Reading absence as healthy would turn
    those weeks into healthy scratches.

    Carrying a listing forward is safe here because a designation is only consulted
    for a week the player *did not play* while his team did: a player who healed
    plays, and reads ``played`` whatever the stale listing says. For the same reason
    a game-day ``Active`` followed within :data:`LATE_SCRATCH_DAYS` by an injury
    listing is read as that injury.

    Names are matched on :func:`Scripts.season_projections.normalise_name`. When two
    players share a key on one day, the one whose position matches wins.

    Args:
        snapshots: :func:`load_snapshots`.
        dates: :func:`game_dates`.
        players: :func:`Scripts.injury_cost.raw.players`.
        weeks: Weeks to resolve.

    Returns:
        pl.DataFrame: ``player_id``, ``week``, ``designation``, ``injury`` -- only for
        players whose latest listing is something other than ``Active``.
    """
    if snapshots.is_empty() or dates.is_empty():
        return pl.DataFrame(schema=DESIGNATION_SCHEMA)
    people = players.select("player_id", "pro_team", pl.col("position").alias("espn_pos"),
                            pl.col("player_name").map_elements(normalise_name,
                                                               return_dtype=pl.String)
                            .alias("name_key"))
    listings = (people.join(snapshots, on="name_key")
                .with_columns(pos_match=(pl.col("position") == pl.col("espn_pos")))
                .sort("pos_match", descending=True)
                .unique(["player_id", "snap_date"], keep="first")
                .select("player_id", "snap_date", "designation", "injury")
                .sort("snap_date"))
    games = (people.select("player_id", "pro_team")
             .join(dates.filter(pl.col("week").is_in(list(weeks))), on="pro_team")
             .with_columns(day_after=pl.col("game_date") + pl.duration(days=1))
             .sort("game_date"))
    with warnings.catch_warnings():
        # Both sides are sorted on the date above; polars cannot verify that per group.
        warnings.filterwarnings("ignore", message="Sortedness of columns cannot be checked")
        before = games.join_asof(listings, left_on="game_date", right_on="snap_date",
                                 by="player_id", strategy="backward",
                                 tolerance=dt.timedelta(days=MAX_LISTING_AGE_DAYS))
        # Searched from the day after: game day's own snapshot is the Active one.
        after = (games.sort("day_after")
                 .join_asof(listings, left_on="day_after", right_on="snap_date",
                            by="player_id", strategy="forward",
                            tolerance=dt.timedelta(days=LATE_SCRATCH_DAYS - 1))
                 .select("player_id", "week", pl.col("designation").alias("next_designation"),
                         pl.col("injury").alias("next_injury")))
    hurt = pl.col("designation").is_not_null() & (pl.col("designation") != "Active")
    next_hurt = (pl.col("next_designation").is_not_null()
                 & ~pl.col("next_designation").is_in(list(NOT_INJURY)))
    return (before.join(after, on=["player_id", "week"], how="left")
            .with_columns(
                designation=pl.when(hurt).then("designation")
                .when(next_hurt).then("next_designation"),
                injury=pl.when(hurt).then("injury").when(next_hurt).then("next_injury"))
            .filter(pl.col("designation").is_not_null())
            .select("player_id", "week", "designation", "injury"))


# --- nflverse designations (seasons before the daily snapshots) -------------------------

#: NFL reserve codes that mean "out injured". R01 injured reserve; R48 designated for
#: return (back at practice, still not playing); R04 PUP; R05 non-football injury. The
#: rest of ``RES`` is not injury -- suspensions, the exempt list, practice-squad moves --
#: and the COVID codes of 2020-21 (R59, R62) never reach the seasons this report runs.
#: How many weeks back a report listing may name the injury behind an IR stint.
INJURY_CARRY_WEEKS = 2

RESERVE_CODES = {"R01": "Injured Reserve", "R48": "Injured Reserve",
                 "R04": "Physically Unable to Perform", "R05": "Non-Football Injury"}


def nflverse_designations(season: int, weeks: Sequence[int]) -> pl.DataFrame:
    """Weekly designations from nflverse: the injury report plus NFL reserve status.

    The weekly report names everyone listed Questionable, Doubtful or Out, with the
    body part, but a player on injured reserve stops appearing on it. The weekly
    roster's reserve code covers him. Unlike the 2026 snapshots this is complete --
    there is no per-team cap.

    Read from ``Data/NFL/<season>/injuries.parquet`` and ``rosters_weekly.parquet``
    (``Scripts.usage.context``), which ``GetContext.R`` pulls for 2016 on. Roster rows
    without an ``espn_id`` are filled from ``Data/NFL/player_ids.parquet``.

    Args:
        season: Season year.
        weeks: Weeks to return.

    Returns:
        pl.DataFrame: ``player_id`` (ESPN), ``week``, ``designation``, ``injury``.
        Empty when the season has not been pulled.
    """
    from Scripts.paths import PLAYER_IDS_PARQUET
    from Scripts.usage import context

    try:
        rosters = context.load_rosters([season])
        report = context.load_injuries([season])
    except FileNotFoundError:
        return pl.DataFrame(schema=DESIGNATION_SCHEMA)
    xwalk = (pl.read_parquet(PLAYER_IDS_PARQUET, columns=["gsis_id", "espn_id"])
             .drop_nulls().unique("gsis_id"))
    ids = (rosters.select("gsis_id", "espn_id").unique("gsis_id")
           .join(xwalk, on="gsis_id", how="left", suffix="_x")
           .select("gsis_id", pl.coalesce("espn_id", "espn_id_x").alias("espn_id"))
           .filter(pl.col("espn_id").is_not_null() & pl.col("espn_id").str.contains(r"^\d+$"))
           .with_columns(player_id=pl.col("espn_id").cast(pl.Int64)))
    wk = list(weeks)
    listed = (report.filter(pl.col("report_status").is_not_null() & pl.col("week").is_in(wk))
              .select("gsis_id", pl.col("week").cast(pl.Int64),
                      pl.col("report_status").alias("listed"),
                      pl.col("report_primary_injury").alias("injury")))
    # A player on IR is off the report, so his IR weeks carry no body part. A listing in
    # the weeks just before is the injury that put him there; an older one is not (Kupp
    # 2022 went straight to IR with an ankle, and his last listing was a foot, weeks old).
    last_injury = (report.filter(pl.col("report_primary_injury").is_not_null())
                   .select("gsis_id", pl.col("week").cast(pl.Int64),
                           pl.col("report_primary_injury").alias("last_injury"))
                   .unique(["gsis_id", "week"]).sort("week"))
    reserve = (rosters.filter(pl.col("week").is_in(wk)
                              & (pl.col("status_description_abbr").is_in(list(RESERVE_CODES))
                                 | (pl.col("status") == "PUP")))
               .select("gsis_id", pl.col("week").cast(pl.Int64),
                       pl.when(pl.col("status") == "PUP")
                       .then(pl.lit("Physically Unable to Perform"))
                       .otherwise(pl.col("status_description_abbr").replace_strict(
                           RESERVE_CODES, default=None)).alias("reserve")))
    both = (listed.join(reserve, on=["gsis_id", "week"], how="full", coalesce=True)
            .sort("week")
            .join_asof(last_injury, on="week", by="gsis_id", strategy="backward",
                       tolerance=INJURY_CARRY_WEEKS))
    return (both.join(ids, on="gsis_id")
            .select("player_id", "week",
                    pl.coalesce("reserve", "listed").alias("designation"),
                    pl.coalesce("injury", "last_injury").str.to_titlecase().alias("injury"))
            .filter(pl.col("designation").is_not_null())
            .unique(["player_id", "week"]))


# --- weekly states ------------------------------------------------------------------


def classify(rosters: pl.DataFrame, player_weeks: pl.DataFrame, players: pl.DataFrame,
             designations: pl.DataFrame, weeks: Sequence[int]) -> pl.DataFrame:
    """Every rostered-at-some-point player's state in every week.

    Args:
        rosters: :func:`Scripts.injury_cost.raw.rosters`.
        player_weeks: :func:`Scripts.injury_cost.raw.player_weeks`.
        players: :func:`Scripts.injury_cost.raw.players`.
        designations: :func:`snapshot_designations` or any provider of that shape.
        weeks: The weeks to classify (completed regular-season weeks).

    Returns:
        pl.DataFrame: ``player_id``, ``week``, ``state``, ``points``, ``designation``,
        ``injury``, ``team_id`` (fantasy team that week, null when a free agent),
        ``slot``.
    """
    ids = rosters.select("player_id").unique()
    grid = ids.join(pl.DataFrame({"week": list(weeks)}, schema={"week": pl.Int64}),
                    how="cross")
    played_teams = team_game_weeks(player_weeks).with_columns(team_played=pl.lit(True))
    frame = (grid
             .join(player_weeks, on=["player_id", "week"], how="left")
             .join(players.select("player_id", "pro_team"), on="player_id", how="left")
             .with_columns(week_team=pl.coalesce("stat_pro_team", "pro_team"))
             .join(played_teams, left_on=["week_team", "week"], right_on=["pro_team", "week"],
                   how="left")
             .join(designations, on=["player_id", "week"], how="left")
             .join(rosters.select("player_id", "week", "team_id", "slot"),
                   on=["player_id", "week"], how="left"))
    injured_evidence = ((pl.col("designation").is_not_null()
                         & ~pl.col("designation").is_in(list(NOT_INJURY)))
                        | (pl.col("slot") == "IR"))
    return frame.with_columns(
        points=pl.col("points").fill_null(0.0),
        state=pl.when(pl.col("played").fill_null(False)).then(pl.lit("played"))
        .when(pl.col("team_played").is_null()).then(pl.lit("bye"))
        .when(injured_evidence).then(pl.lit("injured"))
        .otherwise(pl.lit("out")),
    ).select("player_id", "week", "state", "points", "designation", "injury",
             "team_id", "slot").sort("player_id", "week")


# --- known before the draft ---------------------------------------------------------

#: NFL injured reserve and PUP both sit a player for at least this many games.
IR_MINIMUM_GAMES = 4

#: Designations that mean reserve (IR or PUP) rather than week to week.
RESERVE_DESIGNATIONS = ("Injured Reserve", "Physically Unable to Perform", "PUP",
                        "Non-Football Injury")


def known_absences(designations: pl.DataFrame, expected_missed: Dict[int, int],
                   first_week: int = 1) -> Dict[int, int]:
    """Games each player was already known to miss when the season started.

    A drafter who takes a player on IR, or one ESPN projected to miss six games, has
    priced those games in; they are not injury bad luck. The excused count is the larger
    of :data:`IR_MINIMUM_GAMES` (on IR/PUP going into week 1) and the games ESPN's
    draft-day projection expected him to miss. Tank Dell 2026 was on IR with ESPN
    still projecting 17 games: 4. Jordyn Tyson was on IR with 10 projected: 7.

    Args:
        designations: :func:`snapshot_designations` (or any provider of that shape).
        expected_missed: :func:`Scripts.injury_cost.raw.expected_games_missed`.
        first_week: The season's first week.

    Returns:
        dict: Player id -> games excused at the start of a week-1 absence.
    """
    reserve = set(designations.filter((pl.col("week") == first_week)
                                      & pl.col("designation").is_in(list(RESERVE_DESIGNATIONS)))
                  ["player_id"].to_list())
    out = {pid: n for pid, n in expected_missed.items() if n > 0}
    for pid in reserve:
        out[pid] = max(out.get(pid, 0), IR_MINIMUM_GAMES)
    return out


# --- episodes -----------------------------------------------------------------------


@dataclass
class Episode:
    """One continuous injury absence."""

    player_id: int
    missed_weeks: List[int]
    exit_week: Optional[int] = None
    exit_points: Optional[float] = None
    injury: Optional[str] = None
    owner_id: Optional[int] = None
    ongoing: bool = False
    holders: Dict[int, Optional[int]] = field(default_factory=dict)

    @property
    def start(self) -> int:
        """First game missed."""
        return self.missed_weeks[0]


def episodes(states: pl.DataFrame, last_week: int) -> List[Episode]:
    """Group each player's ``injured`` weeks into episodes and assign an owner.

    Args:
        states: :func:`classify`.
        last_week: Last week classified; an episode still open there is ``ongoing``.

    Returns:
        list: Every episode with an owner (see the module docstring for the rule).
    """
    out: List[Episode] = []
    for (pid,), rows in states.sort("week").group_by(["player_id"], maintain_order=True):
        by_week = rows.to_dicts()
        current: Optional[Episode] = None
        last_played: Optional[dict] = None   # most recent played week, byes since only
        for r in by_week:
            state = r["state"]
            if state == "out" and current is not None:
                # A missed game with no listing continues an absence already open --
                # the capped feed drops long-term IR players (Achane: last listed Oct 7,
                # out all season). Evidence is needed to open an episode, not to extend it.
                state = "injured"
            if state == "injured":
                if current is None:
                    current = Episode(player_id=int(pid), missed_weeks=[])
                    if last_played is not None:
                        current.exit_week = last_played["week"]
                        current.exit_points = last_played["points"]
                current.missed_weeks.append(r["week"])
                current.injury = current.injury or r["injury"]
                current.holders[r["week"]] = r["team_id"]
                continue
            if state == "bye":
                continue
            if current is not None:
                out.append(current)
                current = None
            last_played = r if state == "played" else None
        if current is not None:
            current.ongoing = current.missed_weeks[-1] == last_week
            out.append(current)
    for ep in out:
        ref = ep.exit_week if ep.exit_week is not None else ep.start
        ep.owner_id = team_at_week(states, ep.player_id, ref)
    return [ep for ep in out if ep.owner_id is not None]


def team_at_week(states: pl.DataFrame, player_id: int, week: int) -> Optional[int]:
    """The fantasy team that rostered ``player_id`` in ``week``, or None."""
    hit = states.filter((pl.col("player_id") == player_id) & (pl.col("week") == week))
    if hit.is_empty() or hit["team_id"][0] is None:
        return None
    return int(hit["team_id"][0])
