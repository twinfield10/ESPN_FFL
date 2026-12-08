import numpy as np
import pandas as pd
from espn_api.football import League, Team, Player, Matchup
from typing import Optional, List, Tuple, Dict
from Scripts.fetch_utils import fetch_league, period_weeks
from Scripts.PseudoMatchup import PseudoMatchup
from Scripts.analytic_utils import (
    get_weekly_finish,
    get_lineup_efficiency,
    get_best_trio,
    sum_bench_points,
    get_score_surprise,
    get_top_players,
    avg_slot_score,
)
from Scripts.luck_index import get_weekly_luck_index

def is_playoff_game(league: League, matchup: Matchup, week: int) -> bool:
    """Accepts a League and Matchup object and determines if the matchup was a playoff game"""

    # False if not playoff time yet
    if week <= league.settings.reg_season_count:
        return False

    # False if a team is on Bye
    if not matchup.away_team:
        return False

    # False if it is a team that did not make the playoffs
    elif matchup.home_team.standing > league.settings.playoff_team_count:
        return False

    # Is it at least 1 week after playoffs began?
    elif (week - 1) > league.settings.reg_season_count:
        # Check if team has already lost a playoff game
        for wk in range(league.settings.reg_season_count + 1, week):
            if matchup.away_team.outcomes[wk - 1] == "L":
                return False

        last_week_score = matchup.away_team.scores[week - 2]
        last_week_opp_score = matchup.away_team.schedule[week - 2].scores[week - 2]

        # True if team won last week
        if last_week_score > last_week_opp_score:
            return True

        # True if team won last week on a tiebreaker
        elif (last_week_score == last_week_opp_score) and (
            matchup.away_team.points_for
            > matchup.away_team.schedule[week - 2].points_for
        ):
            return True

        # False if team lost last week
        else:
            return False

    # True if it is the first week of the playoffs
    else:
        return True


#: ``BoxScore.matchup_type`` for a game in the championship bracket. ESPN also writes
#: ``WINNERS_CONSOLATION_LADDER`` (third place and below among playoff teams),
#: ``LOSERS_CONSOLATION_LADDER`` and ``NONE`` (the regular season).
WINNERS_BRACKET = "WINNERS_BRACKET"


def split_period_score(league: League, week: int, team_id: int, total: float,
                       current_week: int) -> Tuple[float, float, int, bool]:
    """One team's score for one scoring week of a matchup period, and what it carries in.

    **A matchup period can span two scoring weeks** -- Winfield_Football's playoff
    rounds are weeks 14-15 and 16-17 -- and ``BoxScore.home_score`` is then the period
    total: ``box_scores(14)`` and ``box_scores(15)`` both serve 271.76, against week
    lineups of 145.50 and 126.26 (2025, measured 2026-12-08). Stored as is, a team
    would record the round twice, at the full total each time.

    So each scoring week gets its own points, from ESPN's ``pointsByScoringPeriod``
    (:func:`Scripts.fetch_utils.read_points_by_week`) for a week already over, and as
    the live total less the earlier weeks for the week in progress -- the per-week
    split can lag a live total. A commissioner adjustment is the period's, so it lands
    on the period's last week: summed over the period, the weeks are ESPN's total.

    A one-week period -- every regular season, and every playoff round outside
    Winfield_Football -- returns ``total`` unchanged.

    Args:
        league: From :func:`Scripts.fetch_utils.fetch_league`.
        week: The scoring week.
        team_id: ESPN team id.
        total: The box score's score for this team, which is the period's.
        current_week: The scoring week in progress.

    Returns:
        tuple: ``(week_points, carried, matchup_period, period_final)``, where
        ``carried`` is what the team scored in the period's earlier weeks and
        ``period_final`` is whether ``week`` is the period's last.
    """
    weeks = period_weeks(league, week)
    period = int((getattr(league.settings, "week_to_matchup_period", None) or {})
                 .get(week, week))
    final = week == weeks[-1]
    if len(weeks) == 1:
        return float(total), 0.0, period, True
    by_week = getattr(league, "points_by_week", None) or {}
    adjustment = float((getattr(league, "point_adjustments", None) or {})
                       .get((period, team_id), 0.0))
    carried = sum(by_week.get((w, team_id), 0.0) for w in weeks if w < week)
    if week < current_week and (week, team_id) in by_week:
        points = by_week[(week, team_id)] + (adjustment if final else 0.0)
    else:
        points = float(total) - carried - (0.0 if final else adjustment)
    return round(points, 2), round(carried, 2), period, final


def get_stats_by_week(
    league_id: int, year: int, swid: str, espn_s2: str
) -> pd.DataFrame:
    """This function creates a historical dataframe for the league in a given year.

    It generates this dataframe by:
        - For each team in League.teams:
            - For each week in league.settings.matchup_periods:
                Manually grab each stat by looking at the Team and the Team's opponent.

    This is used for years prior to 2019, when BoxScores are unavailable.

    Args:
        league_id (int): League ID
        year (int): Year of the league
        swid (str): User credential
        espn_s2 (str): User credential

    Returns:
        pd.DataFrame: Historical stats dataframe
    """

    # Fetch league for year
    league = fetch_league(league_id=league_id, year=year, swid=swid, espn_s2=espn_s2)

    # Commissioner point adjustments, keyed `(matchup_period, team_id)`. Read off the
    # settings payload `fetch_league` already parsed -- see
    # `fetch_utils.read_point_adjustments`, which is also where the reason this is
    # *not* added to `team_score` is written down: ESPN's `totalPoints` carries it
    # already. It is recorded here so the half of the app that sums a lineup can find
    # it, and empty for every league that has never used the feature.
    adjustments = getattr(league, "point_adjustments", None) or {}

    # Instantiate data frame
    df = pd.DataFrame()

    # Loop through every game in the team's schedule
    for week in range(
        min(len(league.settings.matchup_periods), league.currentMatchupPeriod)
    ):
        # Instantiate week data frame
        df_week = pd.DataFrame()

        # Loop through every team
        for i, team in enumerate(league.teams):
            # Skip byes
            if team.schedule[i] == team:
                continue

            # Add observation for home team
            df_week.loc[i, "year"] = year
            df_week.loc[i, "week"] = week + 1
            df_week.loc[i, "location"] = "unknown"
            df_week.loc[i, "team_owner"] = team.owner
            df_week.loc[i, "team_name"] = team.team_name
            df_week.loc[i, "team_division"] = team.division_name
            df_week.loc[i, "team_score"] = team.scores[week]

            df_week.loc[i, "opp_owner"] = team.schedule[week].owner
            df_week.loc[i, "opp_name"] = team.schedule[week].team_name
            df_week.loc[i, "opp_division"] = team.schedule[week].division_name
            df_week.loc[i, "opp_score"] = team.schedule[week].scores[week]

            # Already inside both scores above; carried as its own column so a
            # lineup sum can be reconciled against them.
            df_week.loc[i, "adjustment"] = adjustments.get(
                (week + 1, team.team_id), 0.0)
            df_week.loc[i, "opp_adjustment"] = adjustments.get(
                (week + 1, team.schedule[week].team_id), 0.0)

            # Is the game in the regular season?
            df_week.loc[i, "is_regular_season"] = (
                week < league.settings.reg_season_count
            )

            # Is the game a playoff game? (not including consolation)
            # Home team is the lower seed
            matchup_teams = sorted(
                [team, team.schedule[week]], key=lambda x: x.standing
            )
            matchup = PseudoMatchup(matchup_teams[0], matchup_teams[1])
            df_week.loc[i, "is_playoff"] = is_playoff_game(league, matchup, week + 1)

        df = pd.concat([df, df_week])

    # Calculated fields
    df["score_dif"] = df["team_score"] - df["opp_score"]

    # Calculated fields
    def calculate_outcome(s):
        if s.score_dif > 0:
            return "win"
        elif s.score_dif < 0:
            return "lose"
        else:
            return "tie"

    df["outcome"] = df.apply(calculate_outcome, axis=1)
    df["is_meaningful_game"] = df.is_regular_season | df.is_playoff

    # More calculated fields
    df.sort_values(["team_owner", "week"], inplace=True)
    df["win"] = df.outcome == "win"
    df["tie"] = df.outcome == "tie"
    df["lose"] = df.outcome == "lose"
    df["season_wins"] = df.groupby(["team_owner"]).win.cumsum()
    df["season_ties"] = df.groupby(["team_owner"]).tie.cumsum()
    df["season_losses"] = df.groupby(["team_owner"]).lose.cumsum()
    df["win_pct"] = df.season_wins / df[["season_wins", "season_losses"]].sum(axis=1)
    df["win_pct_entering_matchup"] = (
        df.groupby(["team_owner"])["win_pct"].apply(lambda x: x.shift(1)).values
    )

    return df


#: Columns ``get_stats_by_matchup`` derives from the per-matchup ones, season-wide.
#: Frozen weeks carried in from a replaced league (``Scripts/prior_league.py``) drop
#: these and have them recomputed over the whole season, so ``season_wins`` counts
#: weeks 1-9 *and* 10 onward rather than restarting at the cutover.
DERIVED_COLUMNS = (
    "score_dif", "team_projection", "outcome", "is_meaningful_game", "win", "tie",
    "lose", "season_wins", "season_ties", "season_losses", "win_pct",
    "win_pct_entering_matchup", "box_score_available", "team_score_adj",
    "opp_score_adj", "streak",
)


def get_stats_by_matchup(
    league_id: int, year: int, swid: str, espn_s2: str,
    first_week: int = 1, carried: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """This function creates a historical dataframe for the league in a given year.

    It generates this dataframe by:
        - For each week that has elapsed, get the BoxScores for that week:
            - For each Matchup in the BoxScores:
                Grab each stat by looking at the Matchup.home_team, Matchup.home_lineup, Matchup.away_team, and Matchup.away_lineup

    This is used for years in 2019 or later, where the BoxScores are available.

    Args:
        league_id (int): League ID
        year (int): Year of the league
        swid (str): User credential
        espn_s2 (str): User credential
        first_week (int): First matchup period to fetch. Above 1 only for a league
            that replaced another mid-season, whose earlier periods ESPN serves as
            nothing.
        carried (pd.DataFrame, optional): Rows for this season's weeks before
            ``first_week``, frozen from the replaced league. Joined before the
            season-wide columns are computed.

    Returns:
        pd.DataFrame: Historical stats dataframe
    """
    # Fetch league for year
    league = fetch_league(league_id=league_id, year=year, swid=swid, espn_s2=espn_s2)

    # See the note on the same line in `get_stats_by_week`.
    adjustments = getattr(league, "point_adjustments", None) or {}

    # Instantiate data frame
    df = pd.DataFrame()

    # Loop through each *scoring week* that has happened, through the one in progress.
    # `box_scores` takes a scoring week and finds its period itself; this used to walk
    # periods, which in Winfield_Football's two-week playoff rounds fetched week 15
    # in place of period 15 and never reached weeks 16-17. See `split_period_score`.
    current_week = max(int(league.current_week or 0), 1)
    for week in range(first_week - 1, current_week):
        try:
            box_scores = league.box_scores(week + 1)
        except KeyError as e:
            # ESPN does not always serve `rosterForCurrentScoringPeriod` for an old
            # week, and `espn_api` indexes it unconditionally. One week it will not
            # serve is not a reason to lose the league's whole history -- the same
            # argument `Scripts.refresh` makes one level up about one league not
            # costing you the rest. The gap is reported rather than swallowed.
            print(f"  week {week + 1} of {year}: ESPN served no {e}, skipped",
                  flush=True)
            continue

        # Instantiate week data frame
        df_week = pd.DataFrame()
        for i, matchup in enumerate(box_scores):
            # Skip byes
            if (type(matchup.home_team) != Team) or (type(matchup.away_team) != Team):
                continue

            # Add observation for home team
            df_week.loc[i * 2, "year"] = year
            df_week.loc[i * 2, "week"] = week + 1
            df_week.loc[i * 2, "location"] = "HOME"
            df_week.loc[i * 2, "team_owner"] = matchup.home_team.owner
            df_week.loc[i * 2, "team_name"] = matchup.home_team.team_name
            df_week.loc[i * 2, "team_division"] = matchup.home_team.division_name
            mine = split_period_score(league, week + 1, matchup.home_team.team_id,
                                      matchup.home_score, current_week)
            theirs = split_period_score(league, week + 1, matchup.away_team.team_id,
                                        matchup.away_score, current_week)
            period = mine[2]
            df_week.loc[i * 2, "matchup_period"] = period
            df_week.loc[i * 2, "period_final"] = mine[3]
            df_week.loc[i * 2, "team_score"] = mine[0]
            df_week.loc[i * 2, "carried_score"] = mine[1]
            df_week.loc[i * 2, "opp_owner"] = matchup.away_team.owner
            df_week.loc[i * 2, "opp_name"] = matchup.away_team.team_name
            df_week.loc[i * 2, "opp_division"] = matchup.away_team.division_name
            df_week.loc[i * 2, "opp_score"] = theirs[0]
            df_week.loc[i * 2, "opp_carried_score"] = theirs[1]
            # Keyed by matchup period, as ESPN keys it -- this used to look up the
            # scoring week, the same number until a period spans two weeks.
            df_week.loc[i * 2, "adjustment"] = adjustments.get(
                (period, matchup.home_team.team_id), 0.0)
            df_week.loc[i * 2, "opp_adjustment"] = adjustments.get(
                (period, matchup.away_team.team_id), 0.0)
            df_week.loc[i * 2, "is_regular_season"] = (
                period <= league.settings.reg_season_count
            )
            # ESPN's own bracket label, rather than `is_playoff_game`'s reconstruction
            # from standings and outcomes, which index by period and misread a
            # two-week round.
            df_week.loc[i * 2, "matchup_type"] = matchup.matchup_type
            df_week.loc[i * 2, "is_playoff"] = matchup.matchup_type == WINNERS_BRACKET

            home_lineup = matchup.home_lineup
            df_week.loc[i * 2, "weekly_finish"] = get_weekly_finish(
                league, matchup.home_team, period  # `Team.scores` is per period
            )
            df_week.loc[i * 2, "lineup_efficiency"] = get_lineup_efficiency(
                league, home_lineup
            )
            df_week.loc[i * 2, "best_trio"] = get_best_trio(league, home_lineup)
            df_week.loc[i * 2, "bench_points"] = sum_bench_points(league, home_lineup)
            df_week.loc[i * 2, "team_projection_beat"] = get_score_surprise(
                league, home_lineup
            )

            for slot in ["QB", "RB", "WR", "TE", "RB/WR/TE", "D/ST", "K"]:
                df_week.loc[  # type: ignore
                    i * 2, "{}_pts".format(slot.replace("/", "_"))
                ] = avg_slot_score(league, home_lineup, slot=slot)

                # Get the best player for each slot
                top_players = get_top_players(home_lineup, slot, 1)
                if not top_players:
                    # If no player for this position is rostered
                    df_week.loc[i * 2, "best_{}".format(slot.replace("/", "_"))] = 0
                else:
                    df_week.loc[  # type: ignore
                        i * 2, "best_{}".format(slot.replace("/", "_"))
                    ] = top_players[0].points
                try:
                    df_week.loc[  # type: ignore
                        i * 2, "worst_{}".format(slot.replace("/", "_"))
                    ] = np.min(
                        [
                            player.points
                            for player in get_top_players(home_lineup, slot, 10)
                            if player.slot_position not in ("BE", "IR")
                        ]
                    )
                except Exception:
                    df_week.loc[i * 2, "worst_{}".format(slot.replace("/", "_"))] = 0

            # Add observation for away team
            df_week.loc[i * 2 + 1, "year"] = year
            df_week.loc[i * 2 + 1, "week"] = week + 1
            df_week.loc[i * 2 + 1, "location"] = "AWAY"
            df_week.loc[i * 2 + 1, "team_owner"] = matchup.away_team.owner
            df_week.loc[i * 2 + 1, "team_name"] = matchup.away_team.team_name
            df_week.loc[i * 2 + 1, "team_division"] = matchup.away_team.division_name
            mine = split_period_score(league, week + 1, matchup.away_team.team_id,
                                      matchup.away_score, current_week)
            theirs = split_period_score(league, week + 1, matchup.home_team.team_id,
                                        matchup.home_score, current_week)
            period = mine[2]
            df_week.loc[i * 2 + 1, "matchup_period"] = period
            df_week.loc[i * 2 + 1, "period_final"] = mine[3]
            df_week.loc[i * 2 + 1, "team_score"] = mine[0]
            df_week.loc[i * 2 + 1, "carried_score"] = mine[1]
            df_week.loc[i * 2 + 1, "opp_owner"] = matchup.home_team.owner
            df_week.loc[i * 2 + 1, "opp_name"] = matchup.home_team.team_name
            df_week.loc[i * 2 + 1, "opp_division"] = matchup.home_team.division_name
            df_week.loc[i * 2 + 1, "opp_score"] = theirs[0]
            df_week.loc[i * 2 + 1, "opp_carried_score"] = theirs[1]
            # Keyed by matchup period, as ESPN keys it -- this used to look up the
            # scoring week, the same number until a period spans two weeks.
            df_week.loc[i * 2 + 1, "adjustment"] = adjustments.get(
                (period, matchup.away_team.team_id), 0.0)
            df_week.loc[i * 2 + 1, "opp_adjustment"] = adjustments.get(
                (period, matchup.home_team.team_id), 0.0)
            df_week.loc[i * 2 + 1, "is_regular_season"] = (
                period <= league.settings.reg_season_count
            )
            # ESPN's own bracket label, rather than `is_playoff_game`'s reconstruction
            # from standings and outcomes, which index by period and misread a
            # two-week round.
            df_week.loc[i * 2 + 1, "matchup_type"] = matchup.matchup_type
            df_week.loc[i * 2 + 1, "is_playoff"] = matchup.matchup_type == WINNERS_BRACKET

            away_lineup = matchup.away_lineup
            df_week.loc[i * 2 + 1, "weekly_finish"] = get_weekly_finish(
                league, matchup.away_team, period  # `Team.scores` is per period
            )
            df_week.loc[i * 2 + 1, "lineup_efficiency"] = get_lineup_efficiency(
                league, away_lineup
            )
            df_week.loc[i * 2 + 1, "best_trio"] = get_best_trio(league, away_lineup)
            df_week.loc[i * 2 + 1, "bench_points"] = sum_bench_points(
                league, away_lineup
            )
            df_week.loc[i * 2 + 1, "team_projection_beat"] = get_score_surprise(
                league, away_lineup
            )
            for slot in ["QB", "RB", "WR", "TE", "RB/WR/TE", "D/ST", "K"]:
                df_week.loc[  # type: ignore
                    i * 2 + 1, "{}_pts".format(slot.replace("/", "_"))
                ] = avg_slot_score(league, away_lineup, slot=slot)

                # Get the best player for each slot
                top_players = get_top_players(away_lineup, slot, 1)
                if not top_players:
                    # If no player for this position is rostered
                    df_week.loc[i * 2 + 1, "best_{}".format(slot.replace("/", "_"))] = 0
                else:
                    df_week.loc[  # type: ignore
                        i * 2 + 1, "best_{}".format(slot.replace("/", "_"))
                    ] = top_players[0].points

        # Concatenate week's data
        df = pd.concat([df, df_week])

    if carried is not None and not carried.empty:
        kept = carried[pd.to_numeric(carried["week"]) < first_week]
        kept = kept.drop(columns=[c for c in DERIVED_COLUMNS if c in kept.columns])
        df = pd.concat([kept, df], ignore_index=True, sort=False)

    if df.empty:
        # Every week of this season was one ESPN would not serve a roster for, so
        # there is nothing to derive from. Returning the empty frame lets the caller
        # drop the season; computing `score_dif` on it raised `KeyError: team_score`
        # -- an empty frame has no columns at all -- and cost the league every other
        # season with it. Weenieless_Wanderers 2019 is the case.
        print(f"  {year}: no week returned a box score, season skipped", flush=True)
        return df

    # Calculated fields
    df["score_dif"] = df["team_score"] - df["opp_score"]
    df["team_projection"] = df["team_score"] - df["team_projection_beat"]

    # A matchup is decided over its whole period. Frozen weeks from a replaced league
    # predate these columns, and every period was one week long then.
    for col, fill in (("carried_score", 0.0), ("opp_carried_score", 0.0),
                      ("period_final", True)):
        if col not in df.columns:
            df[col] = fill
        df[col] = df[col].fillna(fill)
    if "matchup_period" not in df.columns:
        df["matchup_period"] = df["week"]
    df["matchup_period"] = df["matchup_period"].fillna(df["week"])
    df["period_final"] = df["period_final"].astype(bool)
    period_dif = ((df["carried_score"] + df["team_score"])
                  - (df["opp_carried_score"] + df["opp_score"]))

    def calculate_outcome(dif, final):
        # The first week of a two-week round has no result yet: recording one would
        # count the round twice in every win total below.
        if not final:
            return None
        if dif > 0:
            return "win"
        elif dif < 0:
            return "lose"
        else:
            return "tie"

    df["outcome"] = [calculate_outcome(d, f) for d, f in zip(period_dif, df["period_final"])]
    df["is_meaningful_game"] = (df.is_regular_season | df.is_playoff) & df.period_final

    # More calculated fields
    df.sort_values(["team_owner", "week"], inplace=True)
    df["win"] = df.outcome == "win"
    df["tie"] = df.outcome == "tie"
    df["lose"] = df.outcome == "lose"
    df["season_wins"] = df.groupby(["team_owner"]).win.cumsum()
    df["season_ties"] = df.groupby(["team_owner"]).tie.cumsum()
    df["season_losses"] = df.groupby(["team_owner"]).lose.cumsum()
    df["win_pct"] = df.season_wins / df[["season_wins", "season_losses"]].sum(axis=1)
    df["win_pct_entering_matchup"] = (
        df.groupby(["team_owner"])["win_pct"].apply(lambda x: x.shift(1)).values
    )

    return df


def append_streaks(df: pd.DataFrame) -> pd.DataFrame:
    """Add the win streak for a team to the Historical stats dataframe

    Args:
        df (pd.DataFrame): Historical stats

    Returns:
        pd.DataFrame: Historical stats with `streaks` column appended
    """
    df = df.sort_values(["team_owner", "year", "week"])

    streaks = [1 if df.score_dif.tolist()[0] > 0 else -1]
    for i in range(1, len(df)):
        # New team: did the team win or lose their first game? (ties handled at the end)
        if df.team_owner.tolist()[i] != df.team_owner.tolist()[i - 1]:
            streaks.append(1 if df.score_dif.tolist()[i] > 0 else -1)

        # COMMENT OUT IF YOU WANT WIN STREAKS TO ROLL INTO THE NEXT SEASON
        # New year
        elif df.year.tolist()[i] != df.year.tolist()[i - 1]:
            streaks.append(1 if df.score_dif.tolist()[i] > 0 else -1)

        # Begin new streak: won this week, lost/tie last week
        elif (df.score_dif.tolist()[i] > 0) and (df.score_dif.tolist()[i - 1] <= 0):
            streaks.append(1)

        # Add to win streak: won this week, won last week
        elif df.score_dif.tolist()[i] > 0:
            streaks.append(streaks[-1] + 1)

        # Begin losing streak: lost this week, won/tie last week
        elif (df.score_dif.tolist()[i] < 0) and (df.score_dif.tolist()[i - 1] >= 0):
            streaks.append(-1)

        # Add to losing streak: lost this week, lost last week
        elif df.score_dif.tolist()[i] < 0:
            streaks.append(streaks[-1] - 1)

        # Tie
        elif df.score_dif.tolist()[i] == 0:
            streaks.append(0)

        else:
            streaks.append("error")  # type: ignore

    df["streak"] = streaks
    return df


def scrape_team_stats(
    league_id: int,
    start_year: int,
    end_year: int,
    swid: str,
    espn_s2: str,
    df_prev: Optional[pd.DataFrame] = None,
    first_week: int = 1,
    carried: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """Generate a table with weekly matchup statistics for every owner and every week over multiple years.

    Args:
        league_id (int): League ID
        start_year (int): Oldest year to get data from
        end_year (int): Most recent year to get data from
        swid (str): ESPN SWID credential
        espn_s2 (str): ESPN_S2 credential
        df_prev (pd.DataFrame, optional): Historical stats dataframe to append to. Defaults to None.
        first_week (int): First matchup period of ``end_year`` to fetch; see
            :func:`get_stats_by_matchup`. Earlier seasons always start at 1.
        carried (pd.DataFrame, optional): ``end_year`` rows before ``first_week``,
            frozen from a replaced league.

    Returns:
        pandas dataframe: Weekly historical stats for the given league
    """
    if df_prev is None:
        df = pd.DataFrame()
    else:
        df = df_prev

    # Fetch data for each year and append it to the dataframe
    for year in range(start_year, end_year + 1):
        print("\n[BUILDING LEAGUE] Fetching historical stats for {}...".format(year))
        if year < 2019:
            # BoxScore information is not available for years prior to 2019
            # Build the data from Team information
            df_year = get_stats_by_week(league_id, year, swid, espn_s2)
            df_year["box_score_available"] = False
        else:
            # Build the data from BoxScore information
            if year == end_year:
                df_year = get_stats_by_matchup(league_id, year, swid, espn_s2,
                                               first_week=first_week, carried=carried)
            else:
                df_year = get_stats_by_matchup(league_id, year, swid, espn_s2)
            df_year["box_score_available"] = True

        if df_year.empty:
            # A season with no servable box scores. Skipped rather than concatenated,
            # because an empty frame carries no columns to cast or align.
            continue

        # Properly cast boolean columns to bool
        bool_cols = {
            col: bool for col in df_year.columns[df_year.columns.str.contains("is_")]
        }
        df_year = df_year.astype(bool_cols)

        # Concatenate week's data
        df = pd.concat([df, df_year])

    # A season carried in through `df_prev` was written before this column existed,
    # so the concat above leaves it NaN rather than absent. Resolved to 0.0 so the
    # column has one dtype and one meaning, with the caveat that **a carried season
    # says "no adjustment" whether or not that is true** -- GOP_Degenerates 2023 week
    # 2 really did carry +117.40. Only `--rebuild-history` can recover those, and
    # nothing reads the column for a finished season: `team_score` has been right all
    # along, because ESPN's `totalPoints` already included the adjustment.
    for column in ("adjustment", "opp_adjustment"):
        if column in df.columns:
            df[column] = df[column].fillna(0.0).astype(float)

    # Get adjusted score
    # The score multiplier is defined as the median score of the league in a given year
    # divided by the median score of the league in the most recent completed year.
    #
    # Two degenerate cases have to resolve to "do not adjust" rather than to a
    # division. **The season in progress has no played games**, so its median score is
    # 0.0 and the vectorised form above produced a multiplier of exactly zero -- then
    # raised `ZeroDivisionError: float division by zero` on the first row of it. That
    # is not an edge case: it is every call for the current season before week 1
    # finishes, which is precisely when the Matchup tab wants this artifact. The
    # baseline can also be absent or zero (a league whose `end_year - 1` was never
    # played), which leaves nothing to divide by at all.
    #
    # Both mean the same thing -- there is no cross-season level difference to correct
    # -- so both take 1.0 and leave the raw score alone. Fully played seasons are
    # unaffected and reproduce the previous numbers exactly.
    baseline = df[(df.is_meaningful_game) & (df.year == end_year - 1)].team_score.median()
    medians = df[df.is_meaningful_game].groupby("year").team_score.median()

    def _multiplier(median):
        if pd.isna(baseline) or baseline <= 0 or pd.isna(median) or median <= 0:
            return 1.0
        return median / baseline

    year_multiplier_map = {year: _multiplier(median)
                           for year, median in medians.items()}

    def get_adjusted_score(s):
        return s.team_score / year_multiplier_map.get(s.year, 1.0)

    def get_opp_adjusted_score(s):
        return s.opp_score / year_multiplier_map.get(s.year, 1.0)

    df["team_score_adj"] = df.apply(get_adjusted_score, axis=1)
    df["opp_score_adj"] = df.apply(get_opp_adjusted_score, axis=1)

    # Correct capitalization of team owners
    df["team_owner"] = df.team_owner.str.title()

    # Map owners of previous/co-owned teams to current owners to preserve "franchise"
    owner_map = {"J W": "Jack Winfield"}
    df.replace({"team_owner": owner_map, "opp_owner": owner_map}, inplace=True)

    # Get win streak data for each owner
    df = append_streaks(df)

    return df


def update_current_season_stats(
    league_id: int,
    df: Optional[pd.DataFrame] = None,
    file_path: Optional[str] = None,
    swid: Optional[str] = None,
    espn_s2: Optional[str] = None,
):
    """Update the current season of the historical stats dataframe.
    Note: the entire season must be overwritten because the adjusted stats will change for all weeks.

    Args:
        league_id (int): the league id
        df (pd.Dataframe, optional): the historical stats dataframe to add to (if no file path is passed in)
        file_path (str): the file path to the historical stats dataframe (if no df is passed in)
        swid (str, optional): The SWID to access the league (for private leagues). Defaults to None.
        espn_s2 (str, optional): The ESPN_S2 to access the league (for private leagues). Defaults to None.

    Returns:
        pd.DataFrame: The updated historical stats dataframe
    """
    # If no dataframe is passed in, read the dataframe from the file path
    if df is None:
        if file_path is None:
            raise ValueError("Must pass in a dataframe or file path")
        else:
            df = pd.read_csv(file_path)

    # Identify the current season
    cur_season = df.year.max().astype(int)

    # Keep data from previous seasons
    df_prev_season = df[df.year != cur_season]

    # Re-build the dataframe for the current season
    return scrape_team_stats(
        league_id, cur_season, cur_season, swid, espn_s2, df_prev=df_prev_season
    )


def add_newest_season_to_stats(
    league_id: int,
    df: Optional[pd.DataFrame] = None,
    file_path: Optional[str] = None,
    swid: Optional[str] = None,
    espn_s2: Optional[str] = None,
) -> Optional[pd.DataFrame]:
    """Add the newest year to the historical stats dataframe.

    Args:
        league_id (int): the league id
        df (pd.Dataframe, optional): the historical stats dataframe to add to (if no file path is passed in)
        file_path (str): the file path to the historical stats dataframe (if no df is passed in)
        swid (str, optional): The SWID to access the league (for private leagues). Defaults to None.
        espn_s2 (str, optional): The ESPN_S2 to access the league (for private leagues). Defaults to None.

    Returns:
        pd.DataFrame: The updated historical stats dataframe
    """
    # If no dataframe is passed in, read the dataframe from the file path
    if df is None:
        if file_path is None:
            raise ValueError("Must pass in a dataframe or file path")
        else:
            df = pd.read_csv(file_path)

    # Identify the current season
    new_season = df.year.max().astype(int) + 1

    # Keep data from previous seasons
    max_week_in_last_season = df[df.year == new_season - 1].week.max()
    if max_week_in_last_season < 14:
        # Prompt the user if they want to update the historical stats
        if (
            input(
                "The {} season only has data through Week {}. Are you sure you want to fetch data for {}? (y/N)".format(
                    new_season - 1, max_week_in_last_season, new_season
                )
            )
            != "y"
        ):
            if (
                input(
                    "Would you like to update the {} season instead? (y/N)".format(
                        new_season - 1
                    )
                )
                == "y"
            ):
                return update_current_season_stats(
                    df=df,
                    league_id=league_id,
                    swid=swid,
                    espn_s2=espn_s2,
                )
            else:
                print("Exiting process without updating the dataframe.")

    # Re-build the dataframe for the new season
    return scrape_team_stats(
        league_id, new_season, new_season, swid, espn_s2, df_prev=df
    )