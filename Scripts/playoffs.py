"""Playoff seeding and the bracket it produces, "if the season ended today".

Pure functions over a table of played games -- no ESPN client, no store reads -- so the
app can call them in a render path and the tests can call them on six-row frames.

**The rules come from ESPN, not from us.** ``mSettings.scheduleSettings`` carries every
league's playoff team count, seeding tiebreaker (``playoffSeedingRule``), reseeding flag
and the matchup periods the rounds are played in. :func:`settings_from_espn` reduces it
to the dict ``meta.json`` stores as ``playoff_settings``. ``Scripts.simulation_utils``
used to *assume* total points because "the API doesn't seem to get this data
correctly" -- it does; ``espn_api`` just never read it.

**Division winners are seeded first.** ESPN has no setting for it and no flag says so,
but every 2026 division league shows it: GOP_Degenerates' 6-5 division leaders sit
above a 7-3-1 wildcard, John_ATL's 7-4 two seed above an 8-3 team. Within each group
(division winners, then wildcards) teams order by win percentage, then the league's
tiebreaker, then points for.

**Head-to-head among three or more teams** uses each team's win percentage in the
games the tied teams played against one another. Where that separates some teams but
not others, the still-tied subset is broken again on its own games, and anything H2H
cannot separate falls to points for. Checked against ESPN's live ``playoffSeed`` in
every league that has a tie under the rule -- see ``tests/test_playoffs.py``.

**Jeffs_League is why the input is a games table rather than ESPN's standings.** The
league was recreated after week 9, so ESPN's records -- and its ``playoffSeed`` -- cover
weeks 10 onward only. The stitched ``team_stats`` (``Scripts.prior_league``) carries
the whole season with both owners pinned, which is everything head-to-head needs.

**Ineligible teams.** A league can bar teams from the playoffs by a rule of its own
that ESPN cannot enforce -- Jeffs_League bars anyone who started a quarterback in
week 9. ``config.yaml`` lists them under ``playoff_ineligible``, the nightly copies
that to ``meta["playoff_ineligible"]``, and :func:`order` seeds them below every
eligible team, so the next team down takes the spot. ESPN's own bracket knows
nothing of this; the commissioner has to fix it by hand.

See ``docs/plans/57-playoff-bracket.md``.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, FrozenSet, List, NamedTuple, Optional, Sequence, Tuple

import polars as pl

#: ESPN ``playoffSeedingRule`` values this module can apply, and their labels.
TIEBREAK_LABELS = {
    "H2H_RECORD": "Head-to-head record",
    "TOTAL_POINTS_SCORED": "Total points for",
    "INTRA_DIVISION_RECORD": "Division record",
    "TOTAL_POINTS_AGAINST": "Total points against",
}

#: Scores are floats summed over a season; two teams "level on points" are level to
#: the hundredth ESPN displays, not to the last bit.
POINTS_DECIMALS = 2


# --- settings -------------------------------------------------------------

def settings_from_espn(schedule_settings: Dict[str, Any],
                       team_count: Optional[int] = None) -> Dict[str, Any]:
    """Reduce ESPN's ``scheduleSettings`` to what seeding and the bracket need.

    Args:
        schedule_settings: ``settings.scheduleSettings`` from ``view=mSettings``.
        team_count: Teams in the league, recorded for display.

    Returns:
        dict: ``playoff_team_count``, ``seeding_rule``, ``reseed``,
        ``regular_season_periods``, ``divisions`` (``{id: name}``) and
        ``playoff_periods`` -- ``[[matchup_period, [scoring weeks]], ...]`` for every
        matchup period after the regular season, in order. JSON-safe.
    """
    regular = int(schedule_settings.get("matchupPeriodCount") or 0)
    periods = schedule_settings.get("matchupPeriods") or {}
    playoff_periods = sorted(
        [int(mp), [int(w) for w in weeks]]
        for mp, weeks in periods.items() if int(mp) > regular
    )
    return {
        "playoff_team_count": int(schedule_settings.get("playoffTeamCount") or 0),
        "seeding_rule": schedule_settings.get("playoffSeedingRule") or "TOTAL_POINTS_SCORED",
        "reseed": bool(schedule_settings.get("playoffReseed")),
        "regular_season_periods": regular,
        "divisions": {str(d["id"]): d.get("name") or f"Division {d['id']}"
                      for d in schedule_settings.get("divisions") or []},
        "playoff_periods": playoff_periods,
        "team_count": team_count,
    }


# --- standings table ------------------------------------------------------

@dataclass
class Table:
    """Standings with everything a tiebreak can ask for, in plain Python.

    Plain dicts rather than a polars frame because the odds simulation seeds tens of
    thousands of simulated seasons; :func:`seed` is the frame-shaped wrapper over the
    same ordering, so there is one implementation of ESPN's rules, not two.

    Attributes:
        teams: Every team key, sorted.
        divisions: ``{team: division name}``.
        w, l, t: Wins, losses, ties.
        pf, pa: Points for and against.
        vs: ``{(team, opp): [score, games]}`` -- ``score`` counts a win as 1 and a
            tie as 0.5, from ``team``'s side.
    """

    teams: List[str]
    divisions: Dict[str, str]
    w: Dict[str, int] = field(default_factory=dict)
    l: Dict[str, int] = field(default_factory=dict)
    t: Dict[str, int] = field(default_factory=dict)
    pf: Dict[str, float] = field(default_factory=dict)
    pa: Dict[str, float] = field(default_factory=dict)
    vs: Dict[Tuple[str, str], List[float]] = field(default_factory=dict)

    @classmethod
    def empty(cls, divisions: Dict[str, str]) -> "Table":
        teams = sorted(divisions)
        z = {x: 0 for x in teams}
        return cls(teams, dict(divisions), dict(z), dict(z), dict(z),
                   {x: 0.0 for x in teams}, {x: 0.0 for x in teams}, {})

    def copy(self) -> "Table":
        return Table(self.teams, self.divisions, dict(self.w), dict(self.l), dict(self.t),
                     dict(self.pf), dict(self.pa), {k: list(v) for k, v in self.vs.items()})

    def add(self, a: str, b: str, sa: float, sb: float) -> None:
        """Record one game between ``a`` and ``b``."""
        for x, y, sx, sy in ((a, b, sa, sb), (b, a, sb, sa)):
            if x not in self.w:
                continue
            res = 1.0 if sx > sy else 0.0 if sx < sy else 0.5
            self.w[x] += res == 1.0
            self.l[x] += res == 0.0
            self.t[x] += res == 0.5
            self.pf[x] += sx
            self.pa[x] += sy
            cell = self.vs.setdefault((x, y), [0.0, 0])
            cell[0] += res
            cell[1] += 1

    def pct(self, x: str) -> float:
        games = self.w[x] + self.l[x] + self.t[x]
        return (self.w[x] + 0.5 * self.t[x]) / games if games else 0.0

    def points(self, x: str) -> float:
        return round(self.pf[x], POINTS_DECIMALS)

    def played_all(self, group: Sequence[str]) -> bool:
        """Whether every pair in ``group`` has met at least once."""
        return all(self.vs.get((a, b), (0, 0))[1] > 0
                   for i, a in enumerate(group) for b in group[i + 1:])

    def among(self, x: str, group: Sequence[str]) -> Tuple[float, int]:
        """``x``'s ``(score, games)`` against the rest of ``group``."""
        score, games = 0.0, 0
        for y in group:
            if y != x:
                s, g = self.vs.get((x, y), (0.0, 0))
                score += s
                games += g
        return score, games


def table_from_games(games: pl.DataFrame, divisions: Dict[str, str]) -> Table:
    """Build a :class:`Table` from one row per team per game.

    Args:
        games: ``team``, ``opp``, ``team_score``, ``opp_score`` -- both rows of each
            game, as :func:`games_from_team_stats` returns them.
        divisions: ``{team: division}`` for every team.
    """
    table = Table.empty(divisions)
    if games.is_empty():
        return table
    for a, b, sa, sb in games.select("team", "opp", "team_score", "opp_score").iter_rows():
        # Each game arrives twice; record it from the lexically first side only.
        if (a < b) or (b not in table.w):
            table.add(a, b, float(sa), float(sb))
    return table


def records(games: pl.DataFrame) -> pl.DataFrame:
    """Win-loss-tie, win percentage and points for/against per team.

    Args:
        games: One row per team per played game: ``team``, ``opp``, ``team_score``,
            ``opp_score``.

    Returns:
        pl.DataFrame: ``team``, ``wins``, ``losses``, ``ties``, ``games``, ``win_pct``,
        ``points_for``, ``points_against``.
    """
    won = pl.col("team_score") > pl.col("opp_score")
    lost = pl.col("team_score") < pl.col("opp_score")
    return (
        games.group_by("team")
        .agg(wins=won.sum().cast(pl.Int64), losses=lost.sum().cast(pl.Int64),
             ties=(~won & ~lost).sum().cast(pl.Int64), games=pl.len().cast(pl.Int64),
             points_for=pl.col("team_score").sum(),
             points_against=pl.col("opp_score").sum())
        .with_columns(win_pct=(pl.col("wins") + 0.5 * pl.col("ties")) / pl.col("games"))
    )


# --- ordering ---------------------------------------------------------------

def _tiers(group: List[str], key) -> List[List[str]]:
    """Split ``group`` into tiers of equal ``key(team)``, best (largest) first."""
    values = {x: key(x) for x in group}
    return [[x for x in group if values[x] == v]
            for v in sorted(set(values.values()), reverse=True)]


def _h2h_best(group: List[str], table: Table) -> str:
    """The team that takes the next seed out of a group level on win percentage.

    Head-to-head counts only when every pair in the group has played; otherwise, and
    when head-to-head leaves everyone level, the most points for takes it. A smaller
    group still level at the top is settled the same way on its own games.
    """
    by_points = sorted(group, key=lambda x: (-table.points(x), x))
    if len(group) == 1 or not table.played_all(group):
        return by_points[0]

    def h2h(x: str) -> float:
        score, games = table.among(x, group)
        return score / games if games else 0.0

    top = _tiers(group, h2h)[0]
    if len(top) == len(group):
        return by_points[0]
    return _h2h_best(top, table)


def _break_tie(group: List[str], table: Table, rule: str) -> List[str]:
    """Order a group of teams level on win percentage, by the league's rule.

    Never leaves a tie: points for, then team key, settle whatever the rule cannot.
    """
    if len(group) == 1:
        return group

    def by_points(teams: List[str]) -> List[str]:
        return sorted(teams, key=lambda x: (-table.points(x), x))

    if rule == "H2H_RECORD":
        # One seed at a time: find the best of what is left, take it, and start over
        # with the rest -- a three-way circle broken on points leaves two teams who
        # *did* settle it between them.
        out: List[str] = []
        remaining = list(group)
        while remaining:
            best = _h2h_best(remaining, table)
            out.append(best)
            remaining.remove(best)
        return out

    if rule == "TOTAL_POINTS_AGAINST":
        return [x for tier in _tiers(group, lambda x: round(table.pa[x], POINTS_DECIMALS))
                for x in by_points(tier)]

    if rule == "INTRA_DIVISION_RECORD":
        def div_pct(x: str) -> float:
            mates = [y for y in table.teams
                     if y != x and table.divisions[y] == table.divisions[x]]
            score, games = table.among(x, [x, *mates])
            return score / games if games else -1.0
        return [x for tier in _tiers(group, div_pct) for x in by_points(tier)]

    return by_points(group)


def rank(teams: Sequence[str], table: Table, rule: str) -> List[str]:
    """Order ``teams`` by win percentage, breaking ties by ``rule``."""
    return [x for tier in _tiers(list(teams), table.pct)
            for x in _break_tie(tier, table, rule)]


def order(table: Table, rule: str,
          ineligible: Sequence[str] = ()) -> Tuple[List[str], List[str]]:
    """Every team in seed order, and the division winners.

    Division winners are seeded first when the league has more than one division.
    Teams in ``ineligible`` are seeded after every eligible team, whatever their
    record, so each eligible team below them moves up a place; a division is won by
    its best *eligible* team.

    Args:
        table: Standings.
        rule: ESPN ``playoffSeedingRule``.
        ineligible: Team keys barred from the playoffs by a league rule ESPN does not
            know about -- ``meta["playoff_ineligible"]``.

    Returns:
        tuple: ``(order, division_winners)``.
    """
    barred = set(ineligible)
    eligible = [x for x in table.teams if x not in barred]
    names = sorted(set(table.divisions.values()))
    winners: List[str] = []
    if len(names) > 1:
        for name in names:
            members = [x for x in eligible if table.divisions[x] == name]
            if members:
                winners.append(rank(members, table, rule)[0])
    rest = [x for x in eligible if x not in winners]
    out = (rank(winners, table, rule) + rank(rest, table, rule)
           + rank([x for x in table.teams if x in barred], table, rule))
    return out, winners


def seed(games: pl.DataFrame, divisions: Dict[str, str], settings: Dict[str, Any],
         ineligible: Sequence[str] = ()) -> pl.DataFrame:
    """Seed every team as if the regular season ended after the games given.

    Args:
        games: One row per team per **played regular-season** game: ``team``,
            ``opp``, ``team_score``, ``opp_score``.
        divisions: ``{team: division name}`` for every team, including any that have
            not played.
        settings: From :func:`settings_from_espn`.
        ineligible: Teams barred from the playoffs; see :func:`order`.

    Returns:
        pl.DataFrame: One row per team in seed order -- ``seed``, ``team``,
        ``division``, ``division_winner``, ``eligible``, ``in_playoffs``, ``wins``,
        ``losses``, ``ties``, ``win_pct``, ``points_for``, ``points_against``,
        ``tiebreak``.
    """
    table = table_from_games(games, divisions)
    rule = settings.get("seeding_rule") or "TOTAL_POINTS_SCORED"
    barred = set(ineligible)
    seeded, winners = order(table, rule, barred)
    n = int(settings.get("playoff_team_count") or 0)
    return pl.DataFrame({
        "seed": list(range(1, len(seeded) + 1)),
        "team": seeded,
        "division": [table.divisions[x] for x in seeded],
        "division_winner": [x in winners for x in seeded],
        "eligible": [x not in barred for x in seeded],
        "in_playoffs": [i < n and x not in barred for i, x in enumerate(seeded)],
        "wins": [table.w[x] for x in seeded],
        "losses": [table.l[x] for x in seeded],
        "ties": [table.t[x] for x in seeded],
        "win_pct": [table.pct(x) for x in seeded],
        "points_for": [table.points(x) for x in seeded],
        "points_against": [round(table.pa[x], POINTS_DECIMALS) for x in seeded],
        "tiebreak": _tiebreak_notes(seeded, winners, table, rule, barred),
    }, schema_overrides={"wins": pl.Int64, "losses": pl.Int64, "ties": pl.Int64})


def _tiebreak_notes(seeded: List[str], winners: List[str], table: Table,
                    rule: str, barred: Sequence[str] = ()) -> List[str]:
    """One line per team saying which tie it was in and what settled it.

    Empty for a team level with nobody in its group (division winners and wildcards
    are ranked separately, so a 7-4 division winner is not "tied" with a 7-4
    wildcard). Ineligible teams are ranked apart from everyone else for the same
    reason. The wording names the rule that applied, not every step of it.
    """
    barred = set(barred)
    out = []
    for x in seeded:
        if x in winners:
            pool = winners
        else:
            pool = [y for y in seeded if y not in winners and (y in barred) == (x in barred)]
        level = [y for y in pool if table.pct(y) == table.pct(x)]
        if len(level) == 1:
            out.append("")
            continue
        record = f"{table.w[x]}-{table.l[x]}" + (f"-{table.t[x]}" if table.t[x] else "")
        how = TIEBREAK_LABELS.get(rule, "Total points for")
        if rule == "H2H_RECORD":
            if not table.played_all(level):
                how = "Total points for (not every pair has played)"
            else:
                wins = sum(table.vs.get((x, y), (0, 0))[0] for y in level if y != x)
                games = sum(table.vs.get((x, y), (0, 0))[1] for y in level if y != x)
                how = f"Head-to-head, {wins:g}-{games - wins:g} vs the tied teams"
        out.append(f"{len(level)}-way tie at {record}: {how}")
    return out


# --- bracket --------------------------------------------------------------

@dataclass(frozen=True)
class Slot:
    """One side of a bracket game: a seed, or the winner of an earlier game."""

    seed: Optional[int] = None
    winner_of: Optional[int] = None  # index into the previous round's games

    @property
    def is_bye(self) -> bool:
        return self.seed is None and self.winner_of is None


@dataclass(frozen=True)
class Game:
    """One bracket game. ``high`` is the better seed's side, ``low`` the other."""

    round: int
    index: int
    high: Slot
    low: Slot


def byes(playoff_teams: int) -> int:
    """First-round byes: the gap to the next power of two, given to the top seeds."""
    if playoff_teams < 2:
        return 0
    size = 1
    while size < playoff_teams:
        size *= 2
    return size - playoff_teams


def _bracket_order(size: int) -> List[int]:
    """Seeds in bracket order: 1 v size, then the half that meets them, and so on.

    ``[1, 8, 4, 5, 2, 7, 3, 6]`` for 8 -- adjacent pairs are first-round games, and
    adjacent winners meet next, so 1 and 2 can only meet in the final.
    """
    order = [1]
    while len(order) < size:
        n = len(order) * 2
        order = [s for x in order for s in (x, n + 1 - x)]
    return order


def bracket(playoff_teams: int) -> List[List[Game]]:
    """The fixed (non-reseeding) bracket for ``playoff_teams`` seeds.

    The field rounds up to a power of two and the missing seeds are byes, which go to
    the top seeds: a 6-team bracket is 3 v 6 and 4 v 5, with 1 and 2 waiting.

    A bye is not represented as a game: round 1 lists only the games actually played,
    and a team on a bye enters round 2 as a seeded :class:`Slot`.

    Args:
        playoff_teams: ``playoff_team_count``.

    Returns:
        list: One list of :class:`Game` per round. Empty for fewer than two teams.
    """
    if playoff_teams < 2:
        return []
    size = 1
    while size < playoff_teams:
        size *= 2
    order = _bracket_order(size)

    # Each entry is what advances out of that position in the bracket.
    current: List[Slot] = [Slot(seed=s) if s <= playoff_teams else Slot() for s in order]
    rounds: List[List[Game]] = []
    r = 0
    while len(current) > 1:
        r += 1
        games: List[Game] = []
        nxt: List[Slot] = []
        for a, b in zip(current[0::2], current[1::2]):
            if a.is_bye or b.is_bye:
                nxt.append(b if a.is_bye else a)
                continue
            high, low = (a, b) if _rank_key(a) <= _rank_key(b) else (b, a)
            games.append(Game(round=r, index=len(games), high=high, low=low))
            nxt.append(Slot(winner_of=len(games) - 1))
        rounds.append(games)
        current = nxt
    return rounds


def _rank_key(slot: Slot) -> float:
    """Seeds sort first, by seed; a winner-of slot after them."""
    return float(slot.seed) if slot.seed is not None else float("inf")


def round_names(n_rounds: int) -> List[str]:
    """``["Quarterfinals", "Semifinals", "Final"]`` and so on, ending at the final."""
    tail = ["Final", "Semifinals", "Quarterfinals"]
    return [tail[n_rounds - 1 - i] if n_rounds - 1 - i < len(tail)
            else f"Round {i + 1}" for i in range(n_rounds)]


def round_weeks(settings: Dict[str, Any], n_rounds: int) -> List[List[int]]:
    """Scoring weeks each round is played in, from ``playoff_periods``.

    One matchup period per round in every league here, two scoring weeks long in
    Winfield_Football. Missing periods come back as empty lists rather than a guess.
    """
    periods = [weeks for _, weeks in settings.get("playoff_periods") or []]
    return [periods[i] if i < len(periods) else [] for i in range(n_rounds)]


# --- from the store -------------------------------------------------------

def games_from_team_stats(team_stats: pl.DataFrame, season: int,
                          through_week: Optional[int] = None) -> pl.DataFrame:
    """Played regular-season games from a ``team_stats`` artifact.

    Args:
        team_stats: The stitched artifact (every season the league has).
        season: The season to keep.
        through_week: Last completed week. Games after it are dropped even when
            they carry points, so a week in progress never counts as a result.

    Returns:
        pl.DataFrame: ``week``, ``team``, ``opp``, ``team_score``, ``opp_score``.
    """
    df = team_stats.filter(pl.col("year") == season)
    if "is_regular_season" in df.columns:
        df = df.filter(pl.col("is_regular_season").fill_null(True))
    if through_week is not None:
        df = df.filter(pl.col("week") <= through_week)
    # ESPN reports an unplayed fixture as 0-0; see app/home.py `played`.
    df = df.filter((pl.col("team_score").fill_null(0) > 0) | (pl.col("opp_score").fill_null(0) > 0))
    return df.select(
        pl.col("week").cast(pl.Int64),
        pl.col("team_owner").alias("team"), pl.col("opp_owner").alias("opp"),
        pl.col("team_score").cast(pl.Float64), pl.col("opp_score").cast(pl.Float64))


def divisions_from_team_stats(team_stats: pl.DataFrame, season: int) -> Dict[str, str]:
    """``{team_owner: division}`` for the season, from each team's latest row."""
    df = team_stats.filter(pl.col("year") == season).sort("week")
    return {r["team_owner"]: r["team_division"] or ""
            for r in df.group_by("team_owner").agg(pl.col("team_division").last())
            .iter_rows(named=True)}


def fixtures_from_league(league: Any, regular_season_periods: int) -> List[List[Any]]:
    """Every regular-season fixture, as ``[matchup_period, owner, owner]``.

    ``team_stats`` stops at the current week, so the weeks still to be played exist
    only on the live league; the nightly records them in ``meta.json`` for the odds
    simulation. Owners rather than team ids, because ``team_stats`` keys on
    ``team_owner`` -- and for Jeffs_League those are the names pinned across the
    recreation (``fetch_utils.pin_owner_names`` runs before this is read).

    Args:
        league: An ``espn_api`` League whose teams carry ``owner`` and ``schedule``.
        regular_season_periods: ``matchupPeriodCount``.

    Returns:
        list: One entry per game, each listed once.
    """
    out: List[List[Any]] = []
    for team in getattr(league, "teams", []) or []:
        for period, opp in enumerate(getattr(team, "schedule", []) or [], start=1):
            if period > regular_season_periods:
                break
            if opp is None or getattr(opp, "team_id", None) is None:
                continue
            if team.team_id < opp.team_id:
                out.append([period, team.owner, opp.owner])
    return sorted(out)


def week_scores(team_stats: pl.DataFrame, season: int) -> Dict[Tuple[str, int], float]:
    """``{(team_owner, scoring_week): points}`` for one season of ``team_stats``.

    One row per scoring week, so a two-week round (Winfield_Football) is the sum of
    two entries rather than one period total recorded twice.
    """
    if team_stats is None or team_stats.is_empty():
        return {}
    rows = (team_stats.filter(pl.col("year") == season)
            .select(pl.col("team_owner"), pl.col("week").cast(pl.Int64),
                    pl.col("team_score").cast(pl.Float64)))
    return {(t, int(w)): float(p) for t, w, p in rows.iter_rows() if p is not None}


def bracket_results(rounds: List[List[Game]], weeks: List[List[int]],
                    by_seed: Dict[int, str], scores: Dict[Tuple[str, int], float],
                    current_week: int, losers_advance: bool = False,
                    ) -> List[List[Dict[str, Any]]]:
    """The bracket as it has actually been played, round by round.

    A round has started once its first scoring week has, and is decided once its last
    is over -- so a two-week round shows a running score through both weeks and names
    no winner until the second is done. A winner fills the next round's slot; a tie
    goes to the better seed, as in :func:`Scripts.playoff_odds.simulate`.

    Args:
        rounds: :func:`bracket`.
        weeks: :func:`round_weeks`.
        by_seed: ``{seed: team}``.
        scores: :func:`week_scores`.
        current_week: The scoring week in progress.
        losers_advance: The Sacko bracket (:func:`sacko_seed`): the loser of each game
            fills the next round's slot, and the loser of the last game is the Sacko.
            A tie still goes to the better seed, which here is the worse team, so the
            worse team advances.

    Returns:
        list: Per round, per game: ``high``/``low`` (team, or None while the game
        feeding the slot is undecided), ``high_score``/``low_score`` (None before the
        round starts), ``winner`` (None until decided), ``advances`` (the team that
        fills the next round's slot: the winner, or with ``losers_advance`` the loser).
    """
    out: List[List[Dict[str, Any]]] = []
    previous: List[Optional[str]] = []
    for r, games in enumerate(rounds):
        rw = weeks[r] if r < len(weeks) else []
        started = bool(rw) and rw[0] <= current_week
        decided = bool(rw) and rw[-1] < current_week
        results, winners = [], []
        for g in games:
            teams = []
            for slot in (g.high, g.low):
                if slot.seed is not None:
                    teams.append(by_seed.get(slot.seed))
                else:
                    teams.append(previous[slot.winner_of]
                                 if slot.winner_of is not None
                                 and slot.winner_of < len(previous) else None)
            hi, lo = teams
            sc = [round(sum(scores.get((t, w), 0.0) for w in rw if w <= current_week), 2)
                  if started and t is not None else None for t in teams]
            winner = advances = None
            if decided and hi is not None and lo is not None:
                winner = hi if sc[0] >= sc[1] else lo
                advances = winner
                if losers_advance:
                    winner = hi if sc[0] > sc[1] else lo
                    advances = lo if winner == hi else hi
            results.append({"high": hi, "low": lo, "high_score": sc[0],
                            "low_score": sc[1], "winner": winner, "advances": advances})
            winners.append(advances)
        out.append(results)
        previous = winners
    return out


# --- the Sacko ------------------------------------------------------------

def sacko_seed(games: pl.DataFrame, divisions: Dict[str, str], settings: Dict[str, Any],
               ineligible: Sequence[str] = ()) -> pl.DataFrame:
    """Seed the Sacko tournament: every team that missed the playoffs, worst first.

    The Sacko is a losers' bracket. Each game's loser moves on, and the loser of the
    last game is the Sacko. It is :func:`bracket` with the seeds turned upside down:
    Sacko seed 1 is the worst record, and the byes go to the top Sacko seeds, which
    are the worst teams. In a losers-advance bracket a bye is a penalty, because it
    takes away a game the team could have won to get out.

    Knights_FFL 2026 confirms it. Six teams missed, Robert Cooleen (13th) and Sam
    Boxley (14th) got the byes, and ESPN's own week-16 consolation games are
    exactly the two round-2 games this bracket draws: Cooleen v Andrew Blair and
    Boxley v Patrick Ryan.

    Teams are ordered by record and the league's tiebreaker only, with no division
    preference and no ineligibility. A team barred from the playoffs by a league
    rule (:func:`order`) still has its own record, and that record places it here.

    Args:
        games: Played regular-season games, as for :func:`seed`.
        divisions: ``{team: division}``.
        settings: From :func:`settings_from_espn`.
        ineligible: Teams barred from the playoffs.

    Returns:
        pl.DataFrame: ``seed`` (the Sacko seed, 1 = worst), ``team``, ``playoff_seed``
        (the team's place in the full standings), ``wins``, ``losses``, ``ties``,
        ``points_for``. Empty when nobody missed the playoffs.
    """
    full = seed(games, divisions, settings, ineligible)
    out = full.filter(~pl.col("in_playoffs"))
    if out.is_empty():
        return out.select("seed", "team").with_columns(
            playoff_seed=pl.col("seed"), wins=pl.lit(0, pl.Int64),
            losses=pl.lit(0, pl.Int64), ties=pl.lit(0, pl.Int64),
            points_for=pl.lit(0.0))
    table = table_from_games(games, divisions)
    rule = settings.get("seeding_rule") or "TOTAL_POINTS_SCORED"
    worst_first = list(reversed(rank(out["team"].to_list(), table, rule)))
    return (pl.DataFrame({"team": worst_first})
            .with_row_index("seed", offset=1)
            .with_columns(pl.col("seed").cast(pl.Int64))
            .join(full.select("team", pl.col("seed").alias("playoff_seed"), "wins",
                              "losses", "ties", "points_for"), on="team", how="left"))


def sacko_round_names(n_rounds: int) -> List[str]:
    """``["Round 1", "Round 2", "Sacko Game"]``: numbered rounds, then the last game."""
    return [f"Round {i + 1}" for i in range(n_rounds - 1)] + (["Sacko Game"] if n_rounds else [])


# --- where one team's season stands ----------------------------------------

#: :attr:`SeasonStatus.state` values. The first three are live, the rest are over.
STATE_REGULAR = "regular_season"
STATE_PLAYOFFS = "playoffs"            # in the winners' bracket, not yet beaten
STATE_SACKO_ALIVE = "sacko_bracket"    # in the Sacko, not yet won a game
STATE_CHAMPION = "champion"
STATE_ELIMINATED = "eliminated"        # lost a winners' bracket game
STATE_ESCAPED = "escaped_sacko"        # won a Sacko game
STATE_SACKO = "sacko"                  # lost the Sacko Game
STATE_OVER = "season_over"             # past the last week, by any other route

LIVE_STATES = (STATE_REGULAR, STATE_PLAYOFFS, STATE_SACKO_ALIVE)


class SeasonStatus(NamedTuple):
    """Where one team's season stands, and whether there is anything left to play for.

    Attributes:
        state: One of the ``STATE_*`` values.
        live: Still has a game that matters. A team is live in the winners' bracket
            until it loses, and in the Sacko until it wins.
        headline: One line, e.g. ``"Final · week 1 of 2"`` or ``"Champion"``.
        detail: The opponent or the result that settled it. Empty when there is none.
    """
    state: str
    live: bool
    headline: str
    detail: str = ""


def games_by_week(settings: Dict[str, Any], seeds: pl.DataFrame, sacko: pl.DataFrame,
                  scores: Dict[Tuple[str, int], float],
                  current_week: int) -> Dict[int, FrozenSet[str]]:
    """Who had a bracket game to play in each playoff week.

    That is the teams still in the winners' bracket or the Sacko, minus any on a bye.
    A bye team is alive (:attr:`SeasonStatus.live`), but its score that week decides
    nothing. The game that knocks a team out is one it played, so it is included.

    Args:
        settings: ``meta["playoff_settings"]``.
        seeds: :func:`seed` on the completed regular season.
        sacko: :func:`sacko_seed` on the same games.
        scores: :func:`week_scores`.
        current_week: ``meta["current_week"]``. A round is decided once it is past, and
            only then does the next one have teams in it.

    Returns:
        dict: ``{scoring_week: teams}`` for every playoff week; an empty set for a
        week with no game drawn. Regular-season weeks are not in it.

    Raises:
        ValueError: A finished playoff week has no scores, so nobody can be ruled out.
    """
    weeks = [w for _, period in settings.get("playoff_periods") or [] for w in period]
    scored = {w for (_, w), points in scores.items() if points}
    missing = [w for w in weeks if w < current_week and w not in scored]
    if missing:
        raise ValueError(f"team_stats has no scores for finished playoff week(s) {missing}")

    playing: Dict[int, set] = {w: set() for w in weeks}
    for pool, losers in ((seeds.filter(pl.col("in_playoffs")), False), (sacko, True)):
        if pool.height < 2:
            continue
        by_seed = {int(r["seed"]): r["team"] for r in pool.iter_rows(named=True)}
        rounds = bracket(pool.height)
        round_wks = round_weeks(settings, len(rounds))
        results = bracket_results(rounds, round_wks, by_seed, scores, current_week,
                                  losers_advance=losers)
        for rw, games in zip(round_wks, results):
            teams = {t for g in games for t in (g["high"], g["low"]) if t is not None}
            for w in rw:
                playing[w] |= teams
    return {w: frozenset(teams) for w, teams in playing.items()}


def _round_week_text(rw: List[int], week: int) -> str:
    """``"week 16"``, or ``"week 1 of 2"`` for a two-week round."""
    if not rw:
        return "no week scheduled"
    if len(rw) == 1:
        return f"week {rw[0]}"
    at = min(max(week, rw[0]), rw[-1])
    return f"week {rw.index(at) + 1} of {len(rw)}"


def _score_text(game: Dict[str, Any], owner: str) -> str:
    mine, theirs = ((game["high_score"], game["low_score"]) if game["high"] == owner
                    else (game["low_score"], game["high_score"]))
    if mine is None or theirs is None:
        return ""
    fmt = lambda x: f"{x:.1f}".replace("-", "−")              # noqa: E731
    sep = " – " if min(mine, theirs) < 0 else "–"   # "131.6 – −3.0", never "131.6–-3.0"
    return f"{fmt(mine)}{sep}{fmt(theirs)}"


def _walk(owner: str, results: List[List[Dict[str, Any]]]) -> Tuple[str, int, Optional[Dict[str, Any]], bool]:
    """Follow ``owner`` through a played bracket.

    Returns:
        tuple: ``(outcome, round, game, had_bye)``. ``outcome`` is ``"pending"`` (a
        game not yet decided, or not yet drawn), ``"out"`` (``owner`` did not
        advance from ``game``) or ``"through"`` (advanced from the last game).
    """
    had_bye = False
    for r, games in enumerate(results):
        mine = [g for g in games if owner in (g["high"], g["low"])]
        if not mine:
            if r == 0:
                had_bye = True
                continue
            return "pending", r, None, had_bye
        game = mine[0]
        if game["advances"] is None:
            return "pending", r, game, had_bye and r == 1
        if game["advances"] != owner:
            return "out", r, game, False
        had_bye = False
    return "through", len(results) - 1, (results[-1][0] if results and results[-1] else None), False


def season_status(owner: str, settings: Dict[str, Any], seeds: pl.DataFrame,
                  sacko: pl.DataFrame, scores: Dict[Tuple[str, int], float],
                  current_week: int, week_over: bool) -> Optional[SeasonStatus]:
    """Classify ``owner``'s season: still playing for something, or done.

    Live while the regular season runs, then while ``owner`` is unbeaten in the
    winners' bracket or still without a win in the Sacko. Over once it loses in the
    winners' bracket, wins in the Sacko, wins the title, loses the Sacko Game, or the
    last playoff week is over.

    Args:
        owner: The team to classify (``team_owner``).
        settings: ``meta["playoff_settings"]``.
        seeds: :func:`seed` on the completed regular season.
        sacko: :func:`sacko_seed` on the same games.
        scores: :func:`week_scores`.
        current_week: ``meta["current_week"]``, the scoring week ESPN is on.
        week_over: Every game of ``current_week`` is final. ESPN stays on the last
            week once the season ends, so this is what says the final is decided.

    Returns:
        SeasonStatus, or None without playoff settings.
    """
    if not settings:
        return None
    periods = [w for _, w in settings.get("playoff_periods") or [] if w]
    week = current_week + (1 if week_over else 0)   # the next week anything happens in
    if not periods:
        regular = int(settings.get("regular_season_periods") or 0)
        if regular and week > regular:
            return SeasonStatus(STATE_OVER, False, "Season over")
        return SeasonStatus(STATE_REGULAR, True, f"Regular season · week {current_week}")
    first, last = periods[0][0], periods[-1][-1]
    if week < first:
        return SeasonStatus(STATE_REGULAR, True,
                            f"Regular season · week {current_week} of {first - 1}")
    ended = week > last

    in_playoffs = seeds.filter((pl.col("team") == owner) & pl.col("in_playoffs"))
    if not in_playoffs.is_empty():
        pool, losers, names = seeds.filter(pl.col("in_playoffs")), False, None
    elif owner in set(sacko["team"].to_list()):
        pool, losers, names = sacko, True, None
    else:
        return SeasonStatus(STATE_OVER, False, "Season over") if ended else None

    n = pool.height
    rounds = bracket(n)
    weeks = round_weeks(settings, len(rounds))
    names = (sacko_round_names if losers else round_names)(len(rounds))
    by_seed = {int(r["seed"]): r["team"] for r in pool.iter_rows(named=True)}
    results = bracket_results(rounds, weeks, by_seed, scores, week, losers_advance=losers)
    outcome, r, game, had_bye = _walk(owner, results)
    opp = (None if game is None else game["low"] if game["high"] == owner else game["high"])
    score = _score_text(game, owner) if game else ""
    the = "the " if names[r] in ("Final", "Semifinals", "Quarterfinals") else ""

    if outcome == "through":
        if losers:
            return SeasonStatus(STATE_SACKO, False, "The Sacko",
                                f"Lost the Sacko Game to {opp}, {score}")
        return SeasonStatus(STATE_CHAMPION, False, "Champion",
                            f"Beat {opp} in the Final, {score}")
    if outcome == "out":
        if losers:
            return SeasonStatus(STATE_ESCAPED, False, f"Out of the Sacko after {names[r]}",
                                f"Beat {opp}, {score}")
        return SeasonStatus(STATE_ELIMINATED, False, f"Eliminated in {the}{names[r]}",
                            f"Lost to {opp}, {score}")
    if ended:
        return SeasonStatus(STATE_OVER, False, "Season over",
                            "The Sacko bracket ran out of playoff weeks." if losers else "")

    rw = weeks[r] if r < len(weeks) else []
    label = f"Sacko {names[r]}" if losers and not names[r].startswith("Sacko") else names[r]
    head = f"{label} · {_round_week_text(rw, week)}"
    if had_bye and rw and week < rw[0]:
        head = f"First-round bye · {label} {_round_week_text(rw, week)}"
    stake = (" — the loser is the Sacko" if losers and r == len(rounds) - 1
             else " — win and you're out" if losers else "")
    detail = (f"vs {opp}{stake}" if opp else "Opponent not decided yet")
    if game and game["high_score"] is not None and rw and week > rw[0]:
        detail += f" · {score} so far"
    return SeasonStatus(STATE_SACKO_ALIVE if losers else STATE_PLAYOFFS, True, head, detail)
