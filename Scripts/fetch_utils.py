import copy
import datetime
import functools
import os
import re
import requests
import warnings
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import datetime
from typing import Optional
from espn_api.football import League
from espn_api.requests.constant import FANTASY_BASE_ENDPOINT

warnings.filterwarnings("ignore")


def set_league_endpoint(league: League) -> None:
    """Set the league's endpoint."""

    # "This" year is considered anything after June
    now = datetime.datetime.today()
    if now.month > 6:
        current_year = now.year
    else:
        current_year = now.year - 1

    # Current season
    if league.year >= current_year:
        league.endpoint = f"{FANTASY_BASE_ENDPOINT}ffl/seasons/{league.year}/segments/0/leagues/{league.league_id}?"

    # Old season
    else:
        league.endpoint = f"{FANTASY_BASE_ENDPOINT}ffl/leagueHistory/{league.league_id}?seasonId={league.year}&"


#: ``draftSettings`` keys worth carrying into the store, and what to call them.
#:
#: ``keeperCount`` is the one that changes how a board must be *read*: in a keeper
#: league ESPN carries last season's full roster into the new season, so
#: ``on_team_id`` is a leftover rather than a draft result until keepers are
#: declared. Nothing downstream could tell the two apart without this number.
#:
#: ``auctionBudget`` is per-league and really does differ -- GOP_Degenerates plays
#: for $250 and the other eight for $200 -- which matters because the market auction
#: values ESPN publishes are denominated in *its* $200 default regardless.
#: ESPN's ``defaultPositionId`` values, for reading ``positionLimits``.
#:
#: **Not the same enumeration as the lineup-slot map above**, and reading it with
#: that one is how this was nearly mis-decoded: as slot ids, GOP's limits come out
#: as "QB 0, TE 0, K 0", which would say a roster may carry none of them. As
#: default-position ids they read QB 2, RB 3, WR 5, TE 2, K 2, D/ST 2 and every
#: IDP 2, which is what all sixteen of that league's rosters actually obey --
#: every one of them carries exactly three backs.
DEFAULT_POSITION_IDS = {
    1: "QB", 2: "RB", 3: "WR", 4: "TE", 5: "K",
    9: "DT", 10: "DE", 11: "LB", 12: "CB", 13: "S", 16: "D/ST",
}

#: ``positionLimits`` value meaning "no limit". ESPN also writes ``0`` for a
#: position the league does not use at all, which is **not** the same thing and
#: must not be read as "you may carry none".
NO_POSITION_LIMIT = -1

DRAFT_SETTING_KEYS = {
    "type": "type",
    "keeperCount": "keeper_count",
    "keeperCountFuture": "keeper_count_future",
    "auctionBudget": "auction_budget",
    "date": "date",
}


def read_point_adjustments(payload: dict) -> Dict[Tuple[int, int], float]:
    """A commissioner's flat point adjustments, by ``(matchup_period, team_id)``.

    ESPN lets a league manager add or remove points from a team's week -- a penalty
    for an illegal lineup, a prize for a side bet, a correction for a scoring
    dispute. It arrives as ``schedule[].home.adjustment`` on any ``mMatchupScore``
    view and ``espn_api`` exposes it under no name at all, which is the only reason
    this is read by hand.

    **It is already inside ``totalPoints``, so nothing that reads a team score needs
    it.** Measured 2026-09-16 against the two leagues that have ever carried one:
    Jeffs_League week 1 has Car Wash Beers at a ``pointsByScoringPeriod`` sum of
    131.06 and a ``totalPoints`` of 81.06 against an ``adjustment`` of -50.00, and
    GOP_Degenerates 2023 week 2 reads 139.20 / 256.60 against +117.40. The same
    holds for ``totalPointsLive`` mid-week. So ``Team.scores``, ``Matchup.home_score``
    and ``BoxScore`` have always carried it and **adding it to one of those would
    double it**.

    What needs it is the other half of the app: every number computed by *summing a
    lineup* -- :func:`matchup_sim.side`, and the win probability and margin built on
    it -- where a flat team-level number has nowhere to come from. Without this the
    Matchup tab and the box score disagree, and in Jeffs_League week 1 they disagreed
    about who won: the lineups make Jeff Wilhelm 131.06 to 123.30 and ESPN's
    standings record the game as an 81.06-103.30 loss.

    Args:
        payload: A parsed league response carrying ``schedule`` -- any of the
            ``mMatchupScore`` views, on either the current-season or the
            ``leagueHistory`` endpoint.

    Returns:
        dict: ``{(matchup_period, team_id): points}``, holding **only the non-zero
        ones**. An empty dict is the ordinary case and is the honest statement that
        the league has never adjusted a score; the read is ``.get(key, 0.0)``.
    """
    out: Dict[Tuple[int, int], float] = {}
    for matchup in payload.get("schedule") or []:
        period = matchup.get("matchupPeriodId")
        if period is None:
            continue
        for team_of in ("home", "away"):
            # A bye has no opposing side at all, and ESPN writes it as an absent key
            # rather than an empty one.
            side = matchup.get(team_of) or {}
            if "teamId" not in side:
                continue
            points = float(side.get("adjustment") or 0.0)
            if points:
                out[(int(period), int(side["teamId"]))] = points
    return out


def read_points_by_week(payload: dict) -> Dict[Tuple[int, int], float]:
    """Each team's points in each scoring week, by ``(scoring_week, team_id)``.

    **Only a multi-week matchup period needs this.** Winfield_Football plays its
    playoff rounds over two scoring weeks (periods 14 = weeks 14-15, 15 = weeks
    16-17), and ESPN's ``totalPoints`` -- which is what ``BoxScore.home_score``
    carries -- is the *period* total. ``box_scores(15)`` and ``box_scores(14)`` return
    the same 271.76 for the same team, while the lineup each one carries is that one
    week's (145.50 and 126.26). ``pointsByScoringPeriod`` is the split, and
    ``espn_api`` does not expose it.

    It excludes a commissioner adjustment, exactly as the per-week lineup sums do:
    see :func:`read_point_adjustments`.

    Args:
        payload: A parsed league response carrying ``schedule`` from a
            ``mMatchupScore`` view.

    Returns:
        dict: ``{(scoring_week, team_id): points}`` for every side ESPN reports.
    """
    out: Dict[Tuple[int, int], float] = {}
    for matchup in payload.get("schedule") or []:
        for team_of in ("home", "away"):
            side = matchup.get(team_of) or {}
            if "teamId" not in side:
                continue
            for week, points in (side.get("pointsByScoringPeriod") or {}).items():
                out[(int(week), int(side["teamId"]))] = float(points or 0.0)
    return out


def period_weeks(league: League, week: int) -> List[int]:
    """The scoring weeks of the matchup period ``week`` falls in, in order.

    ``[week]`` for every period in every league here except Winfield_Football's
    playoffs, which run two weeks each. Falls back to ``[week]`` for a league object
    without the map, so a caller never has to special-case it.

    Args:
        league: A league from :func:`fetch_league`.
        week: A scoring week.

    Returns:
        list: Scoring weeks, ascending.
    """
    periods = getattr(league.settings, "matchup_periods", None) or {}
    period = (getattr(league.settings, "week_to_matchup_period", None) or {}).get(week)
    if period is None:
        return [week]
    weeks = periods.get(str(period)) or periods.get(period) or [week]
    return sorted(int(w) for w in weeks)


def get_roster_settings(league: League) -> None:
    """This grabs the roster and starting lineup settings for the league
    - Grabs the dictionary containing the number of players of each position a roster contains
    - Creates a dictionary roster_slots{} that only inlcludes slotIds that have a non-zero number of players on the roster
    - Creates a dictionary starting_roster_slots{} that is a subset of roster_slots{} and only includes slotIds that are on the starting roster
    - Add roster_slots{} and starting_roster_slots{} to the League attribute League.rosterSettings
    - Adds League.draft_settings from the same response -- draft type, keeper count
      and auction budget. Read here rather than in its own fetch because
      ``view=mSettings`` already carries it; a second request for a field sitting in
      a response we have parsed would be a round-trip for nothing.
    """

    # This dictionary maps each slotId to the position it represents
    rosterMap = {
        0: "QB",
        1: "TQB",
        2: "RB",
        3: "RB/WR",
        4: "WR",
        5: "WR/TE",
        6: "TE",
        7: "OP",
        8: "DT",
        9: "DE",
        10: "LB",
        11: "DL",
        12: "CB",
        13: "S",
        14: "DB",
        15: "DP",
        16: "D/ST",
        17: "K",
        18: "P",
        19: "HC",
        20: "BE",
        21: "IR",
        22: "",
        23: "RB/WR/TE",
        24: " ",
    }

    endpoint = "{}view=mMatchupScore&view=mTeam&view=mSettings".format(league.endpoint)
    r = requests.get(endpoint, cookies=league.cookies).json()
    if type(r) == list:
        r = r[0]
    settings = r["settings"]
    league.name = settings["name"]

    # Grab the dictionary containing the number of players of each position a roster contains
    roster = settings["rosterSettings"]["lineupSlotCounts"]
    # Create an empty dictionary that will replace roster{}
    roster_slots = {}
    # Create an empty dictionary that will be a subset of roster_slots{} containing only starting players
    starting_roster_slots = {}
    for positionId in roster:
        position = rosterMap[int(positionId)]
        # Only inlclude slotIds that have a non-zero number of players on the roster
        if roster[positionId] != 0:
            roster_slots[position] = roster[positionId]
            # Include all slotIds in the starting_roster_slots{} unless they are bench, injured reserve, or ' '
            if positionId not in ["20", "21", "24"]:
                starting_roster_slots[position] = roster[positionId]
    # Add roster_slots{} and starting_roster_slots{} as a league attribute
    league.roster_settings = {
        "roster_slots": roster_slots,
        "starting_roster_slots": starting_roster_slots,
    }

    # How many of each position a roster may carry, from the same payload and for
    # the same reason as the draft settings below: it is already parsed.
    #
    # **`espn_api` does not expose this and nothing here had ever read it**, so the
    # add/drop engine could propose swaps ESPN would refuse -- 4 of 148 shown
    # suggestions on 2026-09-14, and 20 of the positive-gain pairings it searched.
    # It is not only the tight league: the large caps (RB 8, WR 8) never bind on a
    # seven-slot bench, but TE 3, K 3 and D/ST 3 bind everywhere, because a roster
    # naturally carries two or three of those.
    #
    # `0` is dropped rather than recorded. ESPN writes it for a position the league
    # does not use, and a limit of zero would read as "you may carry none of these"
    # -- which is true in effect but says it in a way that would make a legality
    # check refuse every D/ST in a league that simply has no D/ST slot.
    limits = settings["rosterSettings"].get("positionLimits") or {}
    league.position_limits = {
        DEFAULT_POSITION_IDS[int(pid)]: int(cap)
        for pid, cap in limits.items()
        if int(pid) in DEFAULT_POSITION_IDS and int(cap) != 0
    }

    # Draft settings, from the same payload. Absent keys are left out rather than
    # defaulted: a league whose settings ESPN does not report keeper_count for is
    # not the same as one with no keepers, and the board's "is this roster real"
    # decision has to be able to tell those apart.
    draft = settings.get("draftSettings") or {}
    league.draft_settings = {
        name: draft[key] for key, name in DRAFT_SETTING_KEYS.items() if key in draft
    }

    # Commissioner point adjustments, for the third time from the same payload and
    # for the same reason as the two blocks above: `view=mMatchupScore` is already in
    # the request, and its `schedule` was being parsed for the settings and thrown
    # away. A separate fetch for a field sitting in a response we have in hand would
    # be a round-trip for nothing. See :func:`read_point_adjustments` for why this is
    # read at all when `totalPoints` already carries it.
    league.point_adjustments = read_point_adjustments(r)
    # Each team's points per scoring week, from the same `schedule`. Only a matchup
    # period longer than one week needs it -- see :func:`read_points_by_week`.
    league.points_by_week = read_points_by_week(r)

    # Playoff rules -- team count, seeding tiebreaker, the weeks each round is played
    # in -- from the same payload once more. `espn_api` exposes a
    # `playoff_seed_tie_rule` that `simulation_utils` decided was unreliable and
    # replaced with an assumption; the raw `scheduleSettings` is not. Deferred import
    # for symmetry with the others in this module; `playoffs` needs only polars.
    from Scripts.playoffs import settings_from_espn
    league.playoff_settings = settings_from_espn(
        settings.get("scheduleSettings") or {}, len(r.get("teams") or []))
    return


def set_owner_names(league: League) -> None:
    """This function sets the owner names for each team in the league.
    The team.owners attribute contains a dictionary of information with owner details, not a simple name.

    Args:
        league (League): ESPN League object
    """
    # Set the owner name for each team
    for team in league.teams:
        if team.owners and all(
            [key in team.owners[0].keys() for key in ["firstName", "lastName"]]
        ):
            team.owner = re.sub(
                " +",
                " ",
                team.owners[0]["firstName"] + " " + team.owners[0]["lastName"],
            ).title()
        else:
            # Qualified by team name, because this fallback is a **team key** as
            # well as a label. ESPN serves no owner for more than one team in a
            # league -- `big_red_fantasy_football` 2026 has two, `Team 5` and
            # `Team 7` -- and a bare "Unknown Owner" merged them into a single
            # 32-row roster. Everything downstream groups by `team_owner`, so that
            # merged team read as one manager starting two quarterbacks and
            # `lineup.slot_counts` doubled every starting slot in the league.
            team.owner = f"Unknown Owner ({team.team_name})"


def pin_owner_names(league: League, owners: Dict[int, str]) -> None:
    """Override ESPN's owner names for the teams in ``owners``.

    For a league recreated mid-season (``Scripts/prior_league.py``): until every
    manager claims their team again, ESPN reports ``Unknown Owner (<team>)``, and
    after they do it reports whatever their account is called. Either would split a
    franchise across the cutover, because everything downstream groups by
    ``team_owner``. A pinned name wins in both cases.

    Args:
        league: ESPN League object, after :func:`set_owner_names`.
        owners: Team id -> owner name. Empty leaves every team alone.
    """
    if not owners:
        return
    for team in league.teams:
        pinned = owners.get(int(team.team_id))
        if pinned:
            team.owner = pinned


def isolate_scoring_format(league: League) -> None:
    """Detach the league's scoring format from ``espn_api``'s shared dicts.

    ``espn_api.football.Settings.__init__`` (0.45.1) builds each scoring row with
    ``SETTINGS_SCORING_FORMAT_MAP.get(stat_id, ...)`` and then writes ``id`` and
    ``points`` onto the returned dict -- which is the *module-level* dict, not a
    copy. Every League in the process therefore shares one set of scoring rows,
    and each new fetch retroactively overwrites the points of every league
    fetched before it.

    Measured on this repo's config: fetching Weenieless_Wanderers after
    GOP_Degenerates silently changed GOP's passing TD from 6.0 to 4.0, plus six
    more rows. Any code holding two League objects at once -- backfills, the
    all-league loops in populateGoogleSheet.py, the coverage test -- was scoring
    with another league's rules.

    Deep-copying at fetch time pins this league's values before another fetch can
    clobber them.

    Args:
        league (League): ESPN League object
    """
    league.settings.scoring_format = copy.deepcopy(league.settings.scoring_format)


def set_additional_settings(league: League) -> None:
    """This function adds additional league settings to the League object.

    Args:
        league (League): ESPN League object
    """
    # Create a dictionary that maps each week to the matchup period it is in
    # This is necessary because some matchup periods span multiple weeks
    league.settings.week_to_matchup_period = {}
    for matchup_period, weeks in league.settings.matchup_periods.items():
        for week in weeks:
            league.settings.week_to_matchup_period[week] = int(matchup_period)


def fetch_league(
    league_id: int, year: int, swid: Optional[str] = None, espn_s2: Optional[str] = None
) -> League:
    """Instantiate a League and attach the extra details the pipeline expects.

    Adds ``league.cookies``, ``league.endpoint``, ``league.roster_settings``
    (roster_slots / starting_roster_slots), owner names, a memoised
    ``box_scores``, and loads the roster for the current week. Also isolates the
    scoring format -- see :func:`isolate_scoring_format`.

    Args:
        league_id: ESPN league id.
        year: Season year.
        swid: ESPN SWID cookie.
        espn_s2: ESPN espn_s2 cookie.

    Returns:
        League: The configured league.

    Raises:
        Exception: Propagates whatever ``espn_api`` raises -- typically
            ``ESPNAccessDenied`` (bad or expired cookies),
            ``ESPNInvalidLeague`` (wrong id, or the season does not exist yet),
            or a ``requests`` error.

    Note:
        This previously wrapped everything in a bare ``except:`` that fell back
        to constructing a 2024 league, printed "Not Accessable", and then
        returned a possibly-unbound local -- raising ``UnboundLocalError`` and
        hiding the real cause. Failures now surface directly.
    """

    league = League(league_id=league_id, year=year, swid=swid, espn_s2=espn_s2)
    # Pin the scoring rules before any later fetch can mutate them
    isolate_scoring_format(league)
    # Set cookies
    league.cookies = {"swid": swid, "espn_s2": espn_s2}
    # Set league endpoint
    set_league_endpoint(league)
    # Read the per-slot scoring values espn_api cannot represent. Deferred import
    # because scrape_player_stats imports this module.
    from Scripts.scrape_player_stats import fetch_scoring_overrides
    try:
        league.scoring_overrides = fetch_scoring_overrides(league)
    except Exception as e:
        # Non-fatal: build_scoring_table falls back to espn_api's collapsed
        # value, which is right for every league without IDP slots.
        league.scoring_overrides = None
        # Force the filter: this module calls warnings.filterwarnings("ignore")
        # at import scope, which silenced this warning entirely the first time it
        # fired -- every pre-2026 season fell back to collapsed scoring and said
        # nothing. See docs/plans/06-performance.md for the global filter.
        with warnings.catch_warnings():
            warnings.simplefilter("always", RuntimeWarning)
            warnings.warn(
                f"Could not read per-slot scoring for league {league_id} {year} "
                f"({type(e).__name__}: {e}). Falling back to espn_api's collapsed "
                f"values, which misread a D/ST override of exactly 0.0 -- see "
                f"docs/plans/11-per-slot-scoring.md.",
                RuntimeWarning, stacklevel=2,
            )
    # Get roster information
    get_roster_settings(league)
    # Set additinoal settings
    set_additional_settings(league)
    # Set the owners for each team
    set_owner_names(league)
    # A league that replaced another mid-season pins each team to the owner its
    # frozen weeks carry, so a franchise is one `team_owner` across the cutover.
    # Deferred import: prior_league -> store -> paths, none of which need ESPN.
    from Scripts.prior_league import owners_for_league_id
    pin_owner_names(league, owners_for_league_id(league_id, year))
    # Cache this function to speed up processing
    league.box_scores = functools.cache(league.box_scores)
    # Load current league data
    print(f"BUILDING {year} Season For {league.name} ")

    # Pre-draft, ESPN reports current_week as 0; clamp so week 1 resolves.
    league.current_week = max(league.current_week, 1)
    # `load_roster_week` takes a *scoring week*. This passed the matchup period, which
    # is the same number until a period spans two weeks -- Winfield_Football's
    # playoffs -- and then loaded week 14's rosters during week 15.
    league.load_roster_week(league.current_week)

    return league

