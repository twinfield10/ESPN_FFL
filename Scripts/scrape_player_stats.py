from typing import Dict, List, Optional, Sequence
import warnings

import pandas as pd
import requests
from espn_api.football import League, Team, Player
from espn_api.requests.constant import FANTASY_BASE_ENDPOINT
from Scripts.fetch_utils import fetch_league


#: ESPN's lineup-slot id for a D/ST unit. Scoring rules carry a
#: ``pointsOverrides`` map keyed by slot id, and this is the only key that
#: appears in any of the configured leagues -- verified live for 2026 across all
#: nine. See ``docs/plans/11-per-slot-scoring.md``.
SLOT_DST = "16"

#: Pseudo-slot for a rule's configured base value, which is what every non-D/ST
#: slot scores -- including individual defensive players.
SLOT_BASE = "base"

#: The synthetic ``team_owner`` this module stamps on every unrostered player.
#:
#: ``build_fa_market`` returns the free-agent pool as extra rows carrying this
#: string rather than as a separate frame, and ``Scripts.equivalence`` concatenates
#: it straight onto the lineups -- which is why ``lineups.parquet`` holds the pool,
#: why the app's Free Agents tab is a filter rather than a second ingest, and why
#: every owner picker and coverage denominator has to know the name.
#:
#: Defined here, at the point the value is produced, because the import graph
#: already runs this way: ``Scripts.projection_utils`` imports its constants from
#: this module. It had been re-declared independently in four places --
#: ``app/session.py``, ``app/draft_view.py``, ``Scripts/outcomes/weekly.py`` and as
#: three bare literals below -- with ``Scripts.season_projections`` adding two more.
FREE_AGENT_OWNER = "Free Agent"

#: Volume stats carried through the pipeline even where no league scores them.
#:
#: **Everything else in this pipeline is selected by the scoring table**, and for
#: scored stats that is right: a stat nobody prices does not need a projection.
#: Volume is the exception, and the reason is that it is not an output of the
#: model -- it is the *input* every other number is built from. TOMCAT predicts
#: per-game volume and multiplies it by a shrunken rate
#: (:data:`Scripts.usage.season.STAT_TERMS`); the books price attempts, carries
#: and completions as their own markets; and
#: :data:`Scripts.lab.persistence` measures carries per game persisting year over
#: year at +0.895 against +0.260 for the rate they are multiplied by.
#:
#: Dropping it at the blend cost three things that are not cosmetic. There was no
#: way to ask whether a blended line was *coherent* -- no ``TRUE_passingYards /
#: TRUE_passingAttempts`` to check against a plausible yards per attempt. There was
#: no way to express a team's attempt budget, which
#: ``docs/plans/31-team-coherent-tomcat.md`` identifies as the cause of TOMCAT's
#: team-identity drift. And three of the five sources publish volume as a real
#: market line, which the blend was discarding.
#:
#: Two of these are scoring rules in some leagues (``passingCompletions`` and
#: ``rushingAttempts`` each appear eight times in the registry), so callers must
#: deduplicate against the scoring table rather than concatenating.
#:
#: They are named as ESPN names them, because that is the key
#: ``projected_breakdown`` is read with.
VOLUME_STATS = (
    "passingAttempts",
    "passingCompletions",
    "rushingAttempts",
    "receivingTargets",
)

#: Scored stats that are **derived** from a blended line rather than projected by
#: any source, so they are computed after the blend and never inside it.
#:
#: The six yardage-milestone bonuses. A milestone is a step function of a *weekly*
#: quantity -- "3 points for a 100-199 yard rushing game" -- so it is not a rate on
#: a season total and ``proj_to_score`` cannot express it: 1,400 rushing yards buys
#: a different number of 100-yard games depending how they are distributed.
#:
#: Measured over 2016-2025, pricing the ladder at the season mean recovers only
#: **13-18% of the first tier and none of the second** -- 117 rushing games against
#: 690 realised, 0 against 18 in the tier above -- because a mean can award a band
#: in every game or in none, and almost no player's mean sits above an edge. A back
#: averaging 80+ yards a game hits 100 in 41.5% of them, worth ~21 points a season
#: at 3 points a game. :mod:`Scripts.usage.milestones` computes the expectation from
#: a fitted weekly distribution; the names here are the registry's, so whatever it
#: writes is priced with no mapping in between.
#:
#: Listed in this module rather than beside the model because
#: :func:`Scripts.projection_utils.blended_stats` has to *exclude* them, and the
#: blend layer must not import the usage stack to find that out.
DERIVED_STATS = (
    "passingYards300to399Game",
    "passingYards400PlusGame",
    "rushingYards100-199Game",
    "rushingYards200+Game",
    "receivingYards100-199Game",
    "receivingYards200+Game",
)


class ScoringCoverageWarning(UserWarning):
    """A league scores a stat this pipeline cannot model.

    Raised as a warning rather than an error because the resulting table is
    still usable -- it is just missing one rule's contribution.
    """


class UnmappedScoringRuleError(ValueError):
    """Strict-mode counterpart to :class:`ScoringCoverageWarning`."""


# Scoring rules ESPN expresses as "every N yards" rather than as a rate on the
# underlying yardage stat. Each is rewritten onto the stat it actually counts,
# with an equivalent per-yard rate, because ``proj_to_score`` can only multiply
# a stat column by a constant.
REPL_SCORING = {
    8: {'abbr': 'PY', 'label': 'Passing Yards', 'id': 3, 'points': 0.04},
    27: {'abbr': 'RY', 'label': 'Rushing Yards', 'id': 24, 'points': 0.1},
    28: {'abbr': 'RY', 'label': 'Rushing Yards', 'id': 24, 'points': 0.1},
    47: {'abbr': 'REY', 'label': 'Receiving Yards', 'id': 42, 'points': 0.1},
    48: {'abbr': 'REY', 'label': 'Receiving Yards', 'id': 42, 'points': 0.1},
    # FGY50 ("Every 50 FG Made yards"), new to GOP_Degenerates in 2026, where it
    # replaced the flat 0.1/yd rule on stat 214.
    #
    # The rate here is NOT the naive 5.0 / 50 = 0.1. ESPN awards this per game,
    # on the floor of the yardage: stat 221 == floor(stat 214 / 50) held on
    # 14/14 sampled player-weeks. The sub-50 remainder is discarded every game,
    # so the realised per-yard rate is well below 0.1. Measured across the 21
    # kickers with >=300 FG made yards in 2025: 0.0642 pts/yd.
    #
    # A single linear rate cannot capture a floor exactly -- high-volume kickers
    # waste proportionally less remainder (0.073/yd) than low-volume ones
    # (0.050/yd) -- but it is unbiased at the observed yardage distribution,
    # where 0.1/yd overstates a starting kicker by ~2.4 pts/week.
    221: {'abbr': 'FGY', 'label': 'FG Yards', 'id': 214, 'points': 0.064},
}

# Rules deliberately excluded: FG 60+ (201), 2-pt return (206), 1-pt safety
# (209). These are scored by ESPN but not modelled here.
IGNORED_SCORING_IDS = [201, 206, 209]


def injury_status(player) -> Optional[str]:
    """ESPN's injury designation for a player, or None when it has none.

    espn_api's ``json_parsing`` returns ``[]`` rather than None for a missing
    key -- every D/ST and some players -- and a list in a string column fails
    the parquet write.
    """
    value = getattr(player, "injuryStatus", None)
    return value if isinstance(value, str) and value else None


def fetch_scoring_overrides(league: League) -> Dict[int, Dict[str, float]]:
    """Read each scoring rule's per-slot point values straight from ESPN.

    ``espn_api`` 0.45.1 cannot express this. It collapses the whole override map
    to a single number, reading only slot 16 and doing it with a falsy-or::

        points_override = scoring_item.get('pointsOverrides', {}).get('16')
        scoring_type['points'] = points_override or scoring_item.get('points', 0)

    So an override of exactly ``0.0`` -- a rule the commissioner deliberately
    zeroed for D/ST -- falls through to the base value, which is the value that
    applies to *individual* defensive players. The resulting table is neither the
    D/ST table nor the IDP one but a mix of both. This reads the raw
    ``mSettings`` payload instead and keys on ``is None``.

    Args:
        league: A league carrying ``endpoint`` and ``cookies``, as
            :func:`Scripts.fetch_utils.fetch_league` leaves it.

    Returns:
        dict: ``{stat_id: {'base': float, '16': float, ...}}``. Every rule has a
        ``'base'`` entry; slot keys appear only where ESPN sets an override.

    Raises:
        AttributeError: If ``league`` has no ``endpoint``/``cookies``.
    """
    endpoint = f"{league.endpoint}view=mSettings"
    r = requests.get(endpoint, cookies=league.cookies)
    r.raise_for_status()
    payload = r.json()
    # A completed season is served from the leagueHistory endpoint, which wraps
    # the league in a single-element list rather than returning it bare. Missing
    # this made every pre-2026 season fall back silently.
    if isinstance(payload, list):
        if not payload:
            raise ValueError(f"Empty leagueHistory payload from {endpoint}")
        payload = payload[0]
    items = payload["settings"]["scoringSettings"]["scoringItems"]

    overrides: Dict[int, Dict[str, float]] = {}
    for item in items:
        by_slot = {SLOT_BASE: float(item.get("points", 0) or 0)}
        for slot, value in (item.get("pointsOverrides") or {}).items():
            # `is None`, not falsy: 0.0 is a meaningful override.
            if value is not None:
                by_slot[str(slot)] = float(value)
        overrides[int(item["statId"])] = by_slot
    return overrides


def resolve_slot_points(by_slot: Dict[str, float], slot: str) -> float:
    """Pick the points value that applies to one lineup slot.

    A player in slot ``slot`` scores that slot's override where ESPN sets one,
    and the rule's base value otherwise.

    Args:
        by_slot: One rule's per-slot values, as
            :func:`fetch_scoring_overrides` returns them.
        slot: Slot id, or :data:`SLOT_BASE` to force the base value.

    Returns:
        float: The applicable points.
    """
    if slot != SLOT_BASE and by_slot.get(slot) is not None:
        return by_slot[slot]
    return by_slot.get(SLOT_BASE, 0.0)


def scoring_slots(overrides: Dict[int, Dict[str, float]]) -> List[str]:
    """Every slot a league prices differently, base first.

    Args:
        overrides: As :func:`fetch_scoring_overrides` returns.

    Returns:
        list[str]: ``[SLOT_BASE]`` plus each overridden slot id, sorted. In
        practice this is ``['base', '16']``, but nothing here assumes that.
    """
    slots = {s for by_slot in overrides.values() for s in by_slot} - {SLOT_BASE}
    return [SLOT_BASE] + sorted(slots)


def scored_columns(scores_df: pd.DataFrame) -> List[str]:
    """The stat columns a scoring table names, without its unmapped rules.

    A rule the pipeline cannot model keeps its row with a null ``colName`` --
    that is what lets :func:`_check_scoring_coverage` and the registry report it
    -- so ``scores_df['colName'].to_list()`` carries a ``None`` (registry path) or
    a ``NaN`` (live path) for each one. Used as column names, those became real
    ``None`` columns, and ``impute_columns`` failed on ``None.startswith`` for
    every league with an unmapped rule. Nothing hit it until 2026-09-23, when the
    registry first recorded such rules for ``john_pc_league`` and
    ``fields_league``, and the nightly lost both leagues' lineups the next morning.

    Args:
        scores_df: Output of :func:`build_scoring_table` or
            :func:`Scripts.scoring.get_scoring_table`.

    Returns:
        list: ``colName`` values that are strings, in table order, deduplicated.
    """
    out: List[str] = []
    for col in scores_df["colName"].to_list():
        if isinstance(col, str) and col not in out:
            out.append(col)
    return out


def build_scoring_table(
    league: League,
    strict: bool = False,
    slot: str = SLOT_DST,
    overrides: Optional[Dict[int, Dict[str, float]]] = None,
    check_coverage: bool = True,
) -> pd.DataFrame:
    """Translate a league's ESPN scoring settings into stat->points rows.

    Args:
        league: ESPN ``League``. Reads ``league.settings.scoring_format``.
        strict: Raise instead of warning when a scoring rule cannot be mapped
            to a stat column.
        slot: Which lineup slot's scoring to resolve. Defaults to
            :data:`SLOT_DST`, which reproduces what ``espn_api`` intends -- and
            what every league except an IDP one wants -- but gets the zeroed
            overrides right. Pass :data:`SLOT_BASE` for individual defensive
            players. Ignored unless per-slot values are available.
        overrides: Per-slot values from :func:`fetch_scoring_overrides`. Falls
            back to ``league.scoring_overrides``, which
            :func:`Scripts.fetch_utils.fetch_league` attaches. When neither is
            available the collapsed ``espn_api`` value is used unchanged, so a
            bare ``League`` still works -- at the cost of the slot bug.
        check_coverage: Run the unmapped-rule check. Off when building several
            slots of the same league, so the warning is emitted once.

    Returns:
        pd.DataFrame: One row per scoring rule with ``id``, ``abbr``, ``label``,
        ``points``, ``source_id`` and ``colName``. ``colName`` is the key to look
        up in a player's ``points_breakdown`` / ``projected_breakdown``. ``id`` is
        the stat the rule is scored against, which for an "every N yards" rule is
        not the id the commissioner configured -- ``source_id`` keeps that, for
        auditing.

    Raises:
        UnmappedScoringRuleError: Only when ``strict=True`` and the league
            scores a stat with no ``colName``.

    Warns:
        ScoringCoverageWarning: The league scores a stat with no ``colName``,
            so that rule contributes nothing to projections. This used to pass
            silently: an unrecognised id produced a NaN ``colName``, which
            ``proj_to_score`` turned into the column name ``"TRUE_nan"``, found
            missing, and skipped -- yielding normal-looking but wrong points.
    """

    # League Scoring DataFrame
    league_scoring = pd.DataFrame(league.settings.scoring_format)

    # Filter Stuffs + FGs 60+
    league_scoring = league_scoring[~league_scoring['id'].isin(IGNORED_SCORING_IDS)]

    # Preserve the commissioner-configured rule id before REPL_SCORING rewrites
    # `id` to the stat the rule actually counts. Without this an audit cannot
    # distinguish "rule 214 was repriced" from "rule 214 was replaced by rule
    # 221, and we chose to model it at 0.064/yd" -- the second is a scoring
    # change, the first is not.
    league_scoring = league_scoring.assign(source_id=league_scoring['id'])

    # Re-point `points` at the requested slot. Keyed on source_id because that is
    # the id ESPN's override map uses, and REPL_SCORING below is about to rewrite
    # `id`. Rules REPL_SCORING touches carry no overrides -- they are offensive
    # and kicking rules -- so its explicit rates still win, which is intended:
    # those are modelled rates, not configured ones.
    if overrides is None:
        overrides = getattr(league, 'scoring_overrides', None)
    if overrides:
        league_scoring['points'] = [
            resolve_slot_points(overrides[sid], slot) if sid in overrides else pts
            for sid, pts in zip(league_scoring['source_id'], league_scoring['points'])
        ]

    # Convert "Every" Stats To Decimals
    for key, changes in REPL_SCORING.items():
        league_scoring.loc[league_scoring['id'] == key, ['abbr', 'label', 'id', 'points']] = [
            changes['abbr'], changes['label'], changes['id'], changes['points']
        ]

    score_to_lab_dict = {
        1: 'passingCompletions',
        3: 'passingYards',
        4: 'passingTouchdowns',
        17: 'passingYards300to399Game',
        18: 'passingYards400PlusGame',
        19: 'passing2PtConversions',
        20: 'passingInterceptions',
        23: 'rushingAttempts',
        24: 'rushingYards',
        25: 'rushingTouchdowns',
        26: 'rushing2PtConversions',
        37: 'rushingYards100-199Game',
        38: 'rushingYards200+Game',
        42: 'receivingYards',
        43: 'receivingTouchdowns',
        44: 'receiving2PtConversions',
        53: 'receivingReceptions',
        56: 'receivingYards100-199Game',
        57: 'receivingYards200+Game',
        63: 'fumbleRecoveredForTD',
        72: 'fumbles',
        # ESPN's older id for FG made 50+; 198 below is the modern one. Scored by
        # Winfield_Football 2016-2019 and Weenieless_Wanderers 2017-2019 at
        # 5.0 pts, and silently dropped from those seasons until now. No
        # league-season scores both 74 and 198, so this cannot double-count.
        74: 'madeFieldGoalsFrom50Plus',
        77: 'madeFieldGoalsFrom40To49',
        # FGM40, new to GOP_Degenerates in 2026.
        79: 'missedFieldGoalsFrom40To49',
        80: 'madeFieldGoalsFromUnder40',
        82: 'missedFieldGoalsFromUnder40',
        85: 'missedFieldGoals',
        86: 'madeExtraPoints',
        88: 'missedExtraPoints',
        89: 'defensive0PointsAllowed',
        90: 'defensive1To6PointsAllowed',
        91: 'defensive7To13PointsAllowed',
        92: 'defensive14To17PointsAllowed',
        93: 'defensiveBlockedKickTD',
        95: 'defensiveInterceptions',
        96: 'defensiveFumbles',
        97: 'blockedKick',
        98: 'defensiveSafeties',
        99: 'defensiveSacks',
        109: 'defensiveTotalTackles',
        101: 'kickoffReturnTouchdowns',
        102: 'puntReturnTouchdowns',
        103: 'interceptionReturnTouchdowns',
        104: 'fumbleReturnTouchdowns',
        106: 'defensiveForcedFumbles',
        107: 'defensiveAssistedTackles',
        108: 'defensiveSoloTackles',
        111: '111',
        112: 'defensiveStuffs',
        113: 'defensivePassesDefensed',
        114: 'kickoffReturnYards',
        115: 'puntReturnYards',
        121: 'defensive18To21PointsAllowed',
        122: 'defensive22To27PointsAllowed',
        123: 'defensive28To34PointsAllowed',
        124: 'defensive35To45PointsAllowed',
        125: 'defensive45PlusPointsAllowed',
        128: 'defensive0To99YardsAllowed',
        129: 'defensive100To199YardsAllowed',
        130: 'defensive200To299YardsAllowed',
        131: 'defensive300To349YardsAllowed',
        132: 'defensive350To399YardsAllowed',
        133: 'defensive400To449YardsAllowed',
        134: 'defensive450To499YardsAllowed',
        135: 'defensive500To549YardsAllowed',
        136: 'defensive550PlusYardsAllowed',
        198: 'madeFieldGoalsFrom50Plus',
        210: '210',
        214: '214'
    }

    score_df = pd.DataFrame(score_to_lab_dict.items(), columns=['id', 'colName'])


    scores_df = league_scoring.merge(score_df, on='id', how='left')
    scores_df = scores_df.sort_values(['id'])

    if check_coverage:
        _check_scoring_coverage(league, scores_df, strict=strict)

    return scores_df


def build_scoring_rows(
    league: League, strict: bool = False
) -> pd.DataFrame:
    """One scoring table per priced slot, stacked, for the registry.

    Args:
        league: ESPN ``League``, ideally carrying ``scoring_overrides``.
        strict: Raise instead of warning on an unmapped rule.

    Returns:
        pd.DataFrame: :func:`build_scoring_table`'s columns plus ``slot``. A
        league with no per-slot values yields a single ``SLOT_DST`` block, which
        keeps the registry shape constant.
    """
    overrides = getattr(league, 'scoring_overrides', None)
    if not overrides:
        return build_scoring_table(league, strict=strict).assign(slot=SLOT_DST)

    frames = []
    for i, slot in enumerate(scoring_slots(overrides)):
        table = build_scoring_table(
            league, strict=strict, slot=slot, overrides=overrides,
            # Coverage is a property of the rule set, not of a slot, so checking
            # it once avoids N identical warnings per league.
            check_coverage=(i == 0),
        )
        frames.append(table.assign(slot=slot))
    return pd.concat(frames, ignore_index=True)


def _check_scoring_coverage(
    league: League, scores_df: pd.DataFrame, strict: bool = False
) -> pd.DataFrame:
    """Flag scoring rules that will contribute nothing to projections.

    A rule with a NaN ``colName`` and non-zero ``points`` is a rule the league
    scores and this pipeline drops. Rules worth zero points are ignored -- they
    are inert either way, and every league carries a long tail of them.

    Args:
        league: The league the table was built from, for the message.
        scores_df: Output of :func:`build_scoring_table` before returning.
        strict: Raise rather than warn.

    Returns:
        pd.DataFrame: The offending rows, empty when coverage is complete.

    Raises:
        UnmappedScoringRuleError: When ``strict`` and there are offending rows.
    """
    unmapped = scores_df[scores_df['colName'].isna() & (scores_df['points'] != 0)]
    if unmapped.empty:
        return unmapped

    rules = ", ".join(
        f"id={int(row.id)} {row.abbr} ({row.label!r}) pts={row.points}"
        for row in unmapped.itertuples()
    )
    msg = (
        f"{getattr(league, 'name', league.league_id)} {league.year}: "
        f"{len(unmapped)} scoring rule(s) are not modelled, so they contribute "
        f"nothing to projections: {rules}. Map the stat id in "
        f"score_to_lab_dict (or REPL_SCORING, for an 'every N yards' rule) in "
        f"Scripts/scrape_player_stats.py, or add it to IGNORED_SCORING_IDS if "
        f"it genuinely cannot be modelled."
    )

    if strict:
        raise UnmappedScoringRuleError(msg)

    # Emitted inside catch_warnings so that Scripts/fetch_utils.py's module-level
    # warnings.filterwarnings("ignore") cannot swallow it. Filtering here rather
    # than narrowing that global filter keeps this independent of import order,
    # and of docs/plans/06-performance.md, which removes it properly.
    with warnings.catch_warnings():
        warnings.simplefilter("always", ScoringCoverageWarning)
        warnings.warn(msg, ScoringCoverageWarning, stacklevel=3)

    return unmapped


def extract_player_stats(
    team: Team, team_lineup: List[Player], week: int, score_cols: List[None], curr_week: int
) -> pd.DataFrame:
    df = pd.DataFrame()
    for i, player in enumerate(team_lineup):
        pp_bd = player.__dict__['projected_breakdown']
        # `breakdown`, not `points_breakdown`. In espn-api 0.45.1 the attribute
        # named points_breakdown was assigned the raw stat breakdown
        # (box_player.py:33, `stats.get('breakdown', 0)`) -- a misnomer this code
        # relied on. 0.46.0 fixed the naming and added a genuinely new
        # points_breakdown holding *applied points*. Reading the old name under
        # 0.46.0 silently swapped yards for points: Puka Nacua's week 16 went
        # from 225.0 receiving yards to 22.5, the same number at 0.1 pts/yd.
        # Requires espn-api >= 0.46.0, where `breakdown` exists on BoxPlayer.
        p_bd = player.__dict__['breakdown']

        if player.active_status == 'bye' and pp_bd != {}:
            status = 'active'
        else:
            status = player.active_status

        player_data = {
            "week": week,
            "team_owner": team.owner,
            "team_name": team.team_name,
            "team_division": team.division_name,
            "player_name": player.name,
            "player_id": player.playerId,
            "points": player.__dict__['points'],
            "projPoints": player.__dict__['projected_points'],
            "slotPosition": player.lineupSlot,
            "primaryPosition": player.position,
            "eligiblePositions": player.eligibleSlots,
            "pro_team": player.proTeam,
            "current_team_id": player.onTeamId,
            "player_position": player.position,
            "player_active_status": status,
            # ESPN's fantasy designation (ACTIVE, QUESTIONABLE, OUT,
            # INJURY_RESERVE, ...): what decides IR-slot eligibility, which
            # `player_active_status` does not carry. See app/lineup.py.
            "injury_status": injury_status(player)
        }


        # Volume is appended rather than left to the scoring table, which is what
        # selects everything else. See VOLUME_STATS: it is the input the rest of
        # the line is built from, and the books price it directly. Deduplicated
        # because two of the four are scoring rules in some leagues.
        bd_stats = list(score_cols) + [stat for stat in VOLUME_STATS
                                       if stat not in set(score_cols)]

        if status != "bye":
            for bd_stat in bd_stats:
                # Actual
                try:
                    player_data[bd_stat] = p_bd.get(bd_stat)
                except:
                    player_data[bd_stat] = 0
                # Projections    
                try:
                    player_data[f"proj_{bd_stat}"] = pp_bd.get(bd_stat)
                except:
                    player_data[f"proj_{bd_stat}"] = 0
                

        if 0 in player.stats.keys():
            player_data["player_points_season"] = player.stats[0]["points"]
        else:
            player_data["player_points_season"] = 0

        df = pd.concat([df, pd.DataFrame([player_data])], ignore_index=True)
        

    return df


def current_scoring_week(league: League) -> int:
    """The scoring week in progress, which bounds every week loop over box scores.

    **A scoring week, not a matchup period.** ``League.box_scores(n)`` and
    ``load_roster_week(n)`` both read ``n`` as a scoring week and find the period
    themselves. The loops used to walk matchup periods instead, which is the same
    number until a period spans two weeks: Winfield_Football's playoff periods are
    14 = weeks 14-15 and 15 = weeks 16-17, so in week 16 the loop stopped at 15 and the
    week being played was never fetched. A ``league_id == 521152`` special case
    patched weeks 15 and 17 and missed 16 (docs/plans/04-matchup-periods.md).

    Args:
        league: A fetched ESPN ``League``.

    Returns:
        int: The current scoring week, at least 1.
    """
    return max(int(league.current_week or 0), 1)


def rostered_sides(matchup) -> List[tuple]:
    """The teams in one box score that exist, each with its lineup.

    **A bye is a matchup with one side, not a matchup to skip.** ESPN serves a team on
    a playoff bye as a home side with its full roster and no away side at all. Both
    readers used to require two teams, so a bye team had no roster in ``lineups`` for
    the week: its Roster, Matchup and Home views were empty, and the playoff odds
    simulated the top seed as scoring zero.

    Args:
        matchup: An ``espn_api`` ``BoxScore``.

    Returns:
        list: ``(team, lineup)``, home before away.
    """
    return [(team, lineup)
            for team, lineup in ((matchup.home_team, matchup.home_lineup),
                                 (matchup.away_team, matchup.away_lineup))
            if isinstance(team, Team)]


def get_ply_stats_by_matchup(
    league_id: int, year: int, swid: str, espn_s2: str,
    weeks: Optional[Sequence[int]] = None, league: Optional[League] = None,
) -> pd.DataFrame:
    """This function creates a historical dataframe for the league in a given year.
    The data is based on player-level stats, and is organized by week and matchup.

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
        weeks (Sequence[int], optional): Scoring weeks to fetch. None fetches every
            one from 1 to the current week, which is the full rebuild and grows each
            week; two weeks of one matchup period are two entries. The intraday
            re-blend passes the current week alone
            (docs/plans/56-intraday-reblend.md): a current-week blend needs no earlier
            week's rows, and ESPN is 93% of a rebuild's time.
        league (League, optional): An already-fetched league, so the caller's fetch
            is not repeated here (1-2 seconds a league).

    Returns:
        pd.DataFrame: Historical player stats dataframe

    Raises:
        ValueError: A requested week is outside 1 to the current scoring week.
    """
    # Deferred: Scripts.scoring imports this module, so a top-level import cycles.
    from Scripts.scoring import get_scoring_table

    # Fetch league for year, unless the caller already has
    if league is None:
        league = fetch_league(league_id=league_id,
                        year=year,
                        espn_s2=espn_s2,
                        swid=swid)

    score_settings = get_scoring_table(league)


    # Instantiate data frame
    df = pd.DataFrame()

    # Loop through each scoring week that has happened
    current = current_scoring_week(league)

    print(f"Current Week: {current}")

    wanted = range(1, current + 1) if weeks is None else [int(w) for w in weeks]
    outside = [w for w in wanted if not 1 <= w <= current]
    if outside:
        raise ValueError(f"weeks {outside} are outside 1..{current}, the scoring "
                         f"weeks ESPN has box scores for")

    for week in (w - 1 for w in wanted):
        league.load_roster_week(week + 1)
        box_scores = league.box_scores(week + 1)

        # Instantiate week data frame
        df_week = pd.DataFrame()
        for i, matchup in enumerate(box_scores):
            # One side on a bye, two otherwise
            for team, lineup in rostered_sides(matchup):
                df_team = extract_player_stats(
                    team, lineup, week + 1, score_cols=scored_columns(score_settings), curr_week=current
                )
                df_week = pd.concat([df_week, pd.DataFrame(df_team)])

        df = pd.concat([df, pd.DataFrame(df_week)])

    df["league_id"] = league_id
    df["year"] = year

    return df

def get_free_agent_stats(
        league: League, 
) -> pd.DataFrame:
    
    # Build FA Market
    def build_fa_market(qbs=10, rbs=20, wrs=20, tes=10, ks=10):
        return [league.free_agents(size = qbs, position = 'QB') +
                league.free_agents(size = rbs, position = 'RB') +
                league.free_agents(size = wrs, position = 'WR') +
                league.free_agents(size = tes, position = 'TE') +
                league.free_agents(size = ks, position = 'K') +
                league.free_agents(position = 'D/ST')]
    
    fas = build_fa_market()

    fa_df = extract_player_stats(None, fas, week=league.current_week)

    return fa_df

def extract_fa_stats(
    team_lineup: List[Player], score_cols: List[None], league: League
) -> pd.DataFrame:
    df = pd.DataFrame()
    for i, player in enumerate(team_lineup):
        pp_bd = player.__dict__['projected_breakdown']
        # `breakdown`, not `points_breakdown`. In espn-api 0.45.1 the attribute
        # named points_breakdown was assigned the raw stat breakdown
        # (box_player.py:33, `stats.get('breakdown', 0)`) -- a misnomer this code
        # relied on. 0.46.0 fixed the naming and added a genuinely new
        # points_breakdown holding *applied points*. Reading the old name under
        # 0.46.0 silently swapped yards for points: Puka Nacua's week 16 went
        # from 225.0 receiving yards to 22.5, the same number at 0.1 pts/yd.
        # Requires espn-api >= 0.46.0, where `breakdown` exists on BoxPlayer.
        p_bd = player.__dict__['breakdown']

        if player.active_status == 'bye' and pp_bd != {}:
            status = 'active'
        else:
            status = player.active_status

        player_data = {
            "week": league.current_week,
            "team_owner": FREE_AGENT_OWNER,
            "team_name": FREE_AGENT_OWNER,
            "team_division": FREE_AGENT_OWNER,
            "player_name": player.name,
            "player_id": player.playerId,
            "points": player.__dict__['points'],
            "projPoints": player.__dict__['projected_points'],
            "slotPosition": player.position,
            "primaryPosition": player.position,
            "eligiblePositions": player.eligibleSlots,
            "pro_team": player.proTeam,
            "current_team_id": player.onTeamId,
            "player_position": player.position,
            "player_active_status": status,
            # ESPN's fantasy designation (ACTIVE, QUESTIONABLE, OUT,
            # INJURY_RESERVE, ...): what decides IR-slot eligibility, which
            # `player_active_status` does not carry. See app/lineup.py.
            "injury_status": injury_status(player)
        }


        bd_stats = score_cols


        if status != "bye":
            for bd_stat in bd_stats:
                # Actual
                try:
                    player_data[bd_stat] = p_bd.get(bd_stat)
                except:
                    player_data[bd_stat] = 0
                # Projections    
                try:
                    player_data[f"proj_{bd_stat}"] = pp_bd.get(bd_stat)
                except:
                    player_data[f"proj_{bd_stat}"] = 0
                

        if 0 in player.stats.keys():
            player_data["player_points_season"] = player.stats[0]["points"]
        else:
            player_data["player_points_season"] = 0

        df = pd.concat([df, pd.DataFrame([player_data])], ignore_index=True)

        df["league_id"] = league.league_id
        df["year"] = league.year
        

    return df

def build_fa_market(league:League, qbs=20, rbs=30, wrs=30, tes=20, ks=20):
    fa_list = [league.free_agents(size = qbs, position = 'QB') +
               league.free_agents(size = rbs, position = 'RB') +
               league.free_agents(size = wrs, position = 'WR') +
               league.free_agents(size = tes, position = 'TE') +
               league.free_agents(size = ks, position = 'K') +
               league.free_agents(size = wrs, position = 'DT') +
               league.free_agents(size = wrs, position = 'CB') +
               league.free_agents(size = wrs, position = 'S') +
               league.free_agents(size = wrs, position = 'LB') +
               league.free_agents(size = wrs, position = 'DE') +
               league.free_agents(position = 'D/ST')][0]
    
    # Deferred: Scripts.scoring imports this module, so a top-level import cycles.
    from Scripts.scoring import get_scoring_table

    score_settings = get_scoring_table(league)

    fa = extract_fa_stats(team_lineup = fa_list, score_cols=scored_columns(score_settings), league=league)

    return fa

    