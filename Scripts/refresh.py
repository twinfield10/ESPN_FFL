"""Build the local data store. The slow, explicit half of the app.

Everything expensive happens here so that nothing expensive happens in a render
path. One league is roughly 8s pre-season and rises toward 23s once a full season
of box scores exists; reading the result back from parquet is 0.01s. That gap is
the whole reason the store exists -- see
``docs/plans/07-frontend-foundation.md``.

    python -m Scripts.refresh --league Knights_FFL
    python -m Scripts.refresh --all
    python -m Scripts.refresh --all --what board            # draft boards
    python -m Scripts.refresh --all --what draft            # picks + tendencies
    python -m Scripts.refresh --all --what lineups,team_stats
    python -m Scripts.refresh --all --what live              # in-week live scoring
    python -m Scripts.refresh --league Knights_FFL --season 2025

Ingest is not reimplemented here. :func:`Scripts.equivalence.build_league_frame`
is the single path from ESPN to a blended frame, and it is what the equivalence
harness snapshots -- so the store cannot drift from what that harness verifies.

``team_stats`` **rebuilds the season in progress and carries the stored seasons
forward**, which is what lets the nightly run it at all. It used to re-derive a
league's whole history on every call -- for Winfield_Football that is 2016-2026,
eleven seasons of box scores -- so it was kept out of any schedule, and the artifact
then only advanced when somebody remembered to run it by hand. That cost the Matchup
tab its fixture every Tuesday: ESPN caps the scrape at ``currentMatchupPeriod``, so
next week's fixture is unreachable until the counter turns over, and once it had
turned over nothing went to fetch it. Measured 2026-09-16 -- full sweep 218.91s
across eight leagues (Winfield alone 58.87s), current season only ~16s.

``--rebuild-history`` forces the old behaviour. It is the right call after changing
how a past season is scraped and the wrong one otherwise, because the prior seasons
are not merely cached -- ``scrape_team_stats`` normalises each season against the
median of ``end_year - 1`` and reads that baseline off the frame it is handed, so
they have to be passed in for ``team_score_adj`` to keep its meaning.
"""

import argparse
import sys
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional, Sequence, Tuple

import pandas as pd

from Scripts import http_timeout, store
from Scripts.config_utils import build_lg_vars, get_season, resolve_league
from Scripts.paths import REPO_ROOT

#: Artifacts ``--what`` accepts. ``draft`` builds two of them -- the pick history
#: and the owner tendencies read off it. ``results`` is the only one that can be
#: built for a season in the past; see the block that builds it.
#:
#: ``live`` is not a new artifact -- it rewrites ``lineups`` -- but it is a
#: ``--what`` value because it is a different *cost*. It patches this week's actuals
#: and roster onto the frame already in the store and touches no projection column,
#: and reads no source file, so it can run at a frequency the full build cannot --
#: it cannot go stale and it cannot move what the blend voted with. It is what runs
#: every ten minutes on a Sunday; ``lineups`` is what runs at 06:00.
WHAT_CHOICES = ("lineups", "team_stats", "board", "draft", "results", "live",
                "pool", "reblend", "playoff_odds")

#: Built unless ``--what`` says otherwise. ``team_stats`` stays out even now that it
#: is cheap, because this default is what a bare ``--league X`` builds and that is
#: most often someone after the weekly frame; the nightly names its stages
#: explicitly and asks for it there. ``board`` is excluded because it is a
#: pre-season artifact: nothing about week 9 changes your draft. ``draft`` is
#: excluded for a stronger version of the same reason: a finished draft never
#: changes at all, so rebuilding it weekly re-reads ten seasons to write the same
#: bytes.
DEFAULT_WHAT = ("lineups",)

#: Which store artifacts each ``--what`` value actually writes, for ``--push``.
#:
#: A push scoped to what a run built is the difference between one object and eight.
#: That matters more than it sounds: the bucket is versioned with a 90-day
#: non-current expiry, so re-sending an unchanged artifact does not overwrite, it
#: mints a retained version -- 156 copies of one frozen board, measured 2026-09-16.
#: :func:`Scripts.s3_store.push_league_store` skips identical bytes as well, and the
#: two guards are deliberately both present: this one avoids listing and hashing
#: files the run never touched, and that one catches the case where it did touch
#: them and produced the same bytes anyway.
#:
#: ``live`` maps to ``lineups`` because that is the file it rewrites; ``draft``
#: writes two artifacts.
PUSH_ARTIFACTS: Dict[str, Tuple[str, ...]] = {
    "lineups": ("lineups",),
    "live": ("lineups",),
    "reblend": ("lineups",),
    "board": ("board",),
    "draft": ("draft", "tendencies"),
    "team_stats": ("team_stats",),
    "results": ("results",),
    "pool": ("pool",),
    "playoff_odds": ("playoff_odds",),
}

#: ``--what pool`` needs a lineups frame to snapshot from, and takes the one this
#: run just built rather than re-reading the store. Requesting it alone reads the
#: stored frame instead, which is right for a backfill and wrong for a nightly --
#: the nightly should build and capture in one pass so the two cannot disagree
#: about which week is current.

#: The columns kept in ``results.parquet``. Deliberately narrow: the box-score
#: frame arrives ~104 columns wide and the rest are per-stat detail the
#: acquisition split does not read. ``slotPosition`` is load-bearing rather than
#: descriptive -- ``BE`` and ``IR`` points were scored by nobody, and dropping it
#: would silently answer a different question.
RESULTS_COLUMNS = ("week", "team_owner", "team_name", "player_id", "player_name",
                   "slotPosition", "primaryPosition", "points")


def _log(msg: str) -> None:
    """Print a progress line, flushed.

    The app streams this from a subprocess, and Python buffers stdout when it is
    not a terminal -- without the flush the user watches an empty box for the
    whole run.

    Args:
        msg: Line to print.
    """
    print(msg, flush=True)


def _weeks_from(segment, cfg: Dict, season: int) -> Optional[List[int]]:
    """Scoring weeks to fetch for a whole-season artifact.

    Args:
        segment: The league's :class:`Scripts.prior_league.PriorSegment`, or None.
        cfg: The league's ``build_lg_vars`` entry.
        season: Season being built.

    Returns:
        list | None: None, meaning "every week", for an ordinary league.
    """
    if segment is None:
        return None
    from Scripts.fetch_utils import fetch_league
    from Scripts.scrape_player_stats import current_scoring_week

    league = fetch_league(league_id=cfg["ID"], year=season, swid=cfg["SWID"],
                          espn_s2=cfg["ESPN_S2"])
    current = current_scoring_week(league)
    return list(range(min(segment.first_week, current), current + 1))


def _stitch(fresh: pd.DataFrame, artifact: str, season: int, league_key: str,
            segment) -> pd.DataFrame:
    """Put the frozen weeks in front of a freshly built weekly artifact.

    Args:
        fresh: What the current league produced.
        artifact: Store artifact name.
        season: Season year.
        league_key: ``config.yaml`` league key.
        segment: The league's prior segment.

    Returns:
        pd.DataFrame: The joined season. When nothing was frozen for ``artifact``
        the fresh weeks are returned alone, and the gap is logged.
    """
    from Scripts import prior_league

    frozen = prior_league.read_prior(season, league_key, artifact)
    if frozen is None:
        _log(f"  prior       no frozen {artifact}; weeks 1-{segment.through_week} "
             "are absent from it")
    joined = prior_league.stitch_weeks(fresh, frozen, segment.through_week)
    _log(f"  prior       {artifact}: {0 if frozen is None else len(frozen)} frozen + "
         f"{len(joined) - (0 if frozen is None else len(frozen))} fresh rows")
    return joined


def _draft_with_prior(cfg: Dict, seasons, season: int, league_key: str, segment,
                      fetch_draft_history):
    """Draft history whose replacement season comes from the frozen draft.

    The new league's "draft" is the offline entry of rosters already in hand -- 128
    picks in pick order, none of them a decision -- so reading it would hand
    ``tendencies`` a draft nobody made.

    Args:
        cfg: The league's ``build_lg_vars`` entry.
        seasons: Every season to cover.
        season: Season being built.
        league_key: ``config.yaml`` league key.
        segment: The league's prior segment.
        fetch_draft_history: Injected so the import stays deferred at the caller.

    Returns:
        pl.DataFrame: Draft history, frozen season included.
    """
    import polars as pl
    from Scripts import prior_league

    frozen = prior_league.read_prior(season, league_key, "draft")
    if frozen is None:
        raise FileNotFoundError(
            f"{league_key} {season} has a prior segment but no frozen draft; "
            f"run `python -m Scripts.prior_league --freeze {league_key}`.")
    frozen = pl.from_pandas(frozen)
    others = [yr for yr in seasons if yr != segment.season]
    if not others:
        return frozen
    fetched = fetch_draft_history(cfg["ID"], others, swid=cfg["SWID"],
                                  espn_s2=cfg["ESPN_S2"], current_season=season)
    return pl.concat([fetched, frozen], how="diagonal_relaxed")


def _build_playoff_odds(season: int, league_key: str,
                        lineups: Optional[pd.DataFrame],
                        team_stats: Optional[pd.DataFrame],
                        ineligible: Sequence[str] = ()) -> Optional[pd.DataFrame]:
    """Simulate the rest of the season for one league. None, logged, when it cannot.

    Reads the frames this run built, else the stored ones, and the stored
    ``meta.json`` for the playoff settings and fixtures the lineups build records.
    ROS ranks and bye weeks are local files the nightly already maintains; without
    them it still runs, ordering lineups by projection and ignoring byes, and says so.

    ``ineligible`` comes from ``config.yaml`` rather than the stored meta, which this
    same run has not written yet -- a change to the list counts tonight, not tomorrow.
    """
    import polars as pl

    from Scripts import playoff_odds as odds_mod
    from Scripts import ros
    from Scripts.draft.board import bye_weeks

    def frame(built, what):
        if built is not None:
            return pl.from_pandas(built)
        path = store.artifact_path(season, league_key, what)
        return pl.read_parquet(path) if path.exists() else None

    meta = store.read_meta(season, league_key, missing_ok=True) or {}
    meta = {**meta, "playoff_ineligible": list(ineligible)}
    lu, ts = frame(lineups, "lineups"), frame(team_stats, "team_stats")
    if lu is None or ts is None or not meta.get("playoff_settings") or not meta.get("fixtures"):
        _log("  playoff_odds needs lineups, team_stats and meta playoff_settings/fixtures "
             "(written by --what lineups); skipped")
        return None

    ros_frame = ros.load_ros(season)
    byes = bye_weeks(season)
    if ros_frame is None:
        _log("  playoff_odds no ROS ranks captured; lineups ordered by projection")
    if not byes:
        _log("  playoff_odds no bye weeks; nobody is treated as on bye")
    start = time.time()
    try:
        out = odds_mod.build(lu, ts, meta, season, ros_frame=ros_frame, byes=byes)
    except Exception as exc:                        # noqa: BLE001 - one league only
        _log(f"  playoff_odds failed: {type(exc).__name__}: {exc}")
        return None
    elapsed = time.time() - start
    _log(f"  playoff_odds {out.shape[0]:>5} teams, {int(out['n_sims'][0])} sims through "
         f"week {int(out['through_week'][0])}   {elapsed:.2f}s")
    result = out.to_pandas()
    result.attrs["elapsed"] = elapsed
    return result


def refresh_league(
    name: str,
    season: int,
    what: Sequence[str] = DEFAULT_WHAT,
    rebuild_history: bool = False,
) -> Dict[str, float]:
    """Build one league-season's store.

    Args:
        name: League display name or config key.
        season: Season year.
        rebuild_history: Re-derive every season of ``team_stats`` rather than only
            the one in progress. The default carries the stored prior seasons
            forward, which is both far cheaper and what keeps ``team_score_adj``
            comparable; force this after changing how a past season is scraped.
            Ignored when the store has no prior seasons to carry.
        what: Artifacts to build, from :data:`WHAT_CHOICES`.

    Returns:
        dict: Per-step elapsed seconds, for the summary table.

    Raises:
        ValueError: On an unknown league or an unknown artifact name.
        Exception: Whatever ingest raises -- ``ESPNAccessDenied`` for expired
            cookies, ``FileNotFoundError`` for a missing schedule, and so on.
            Callers doing more than one league should catch per league.
    """
    unknown = [w for w in what if w not in WHAT_CHOICES]
    if unknown:
        raise ValueError(
            f"Unknown --what value(s) {unknown}. Known: {list(WHAT_CHOICES)}."
        )

    cfg = resolve_league(name)
    league_key = cfg["key"]
    timings: Dict[str, float] = {}

    _log(f"\n===== {cfg['display_name']} ({league_key}) {season} =====")

    # A league recreated mid-season under a new ESPN id: weeks up to the cutover
    # come from the frozen copy, the rest from ESPN. See Scripts/prior_league.py.
    from Scripts import prior_league
    segment = prior_league.segment_for(cfg, season)
    if segment is not None:
        _log(f"  prior       weeks 1-{segment.through_week} frozen from league "
             f"{segment.league_id}; weeks {segment.first_week}+ from {cfg['ID']}")

    lineups = None
    team_stats = None
    board = None
    draft = None
    tendencies = None
    results = None
    pool_history = None
    playoff_odds = None
    league = None

    def _league():
        """Fetch the league once, however many artifacts end up needing it."""
        nonlocal league
        if league is None:
            from Scripts.fetch_utils import fetch_league
            league = fetch_league(league_id=cfg["ID"], year=season,
                                  swid=cfg["SWID"], espn_s2=cfg["ESPN_S2"])
        return league

    if "lineups" in what:
        # Deferred: the ESPN and blend stack is several seconds of imports, and a
        # --what team_stats run does not need it.
        from Scripts.equivalence import build_league_frame

        start = time.time()
        lineups, league = build_league_frame(name, season, return_league=True)
        timings["lineups"] = time.time() - start
        _log(f"  lineups     {lineups.shape[0]:>6} rows x {lineups.shape[1]:>3} cols "
             f"  {timings['lineups']:.2f}s")

        # A projection stops being writable when its own game kicks off. Here rather
        # than inside `clean_lineups`, which is the pure blend path the equivalence
        # harness snapshots and `populateGoogleSheet` runs -- the freeze is about what
        # gets published, so it belongs at the store boundary. See
        # `Scripts/kickoff_freeze.py` for the measurement that motivated it.
        #
        # **Degrades rather than stops**, on the same reasoning `clean_lineups` uses
        # for the live columns: a store that cannot be read is a reason to publish a
        # rebuilt projection, not a reason to publish nothing. The warning is the
        # record that a played week moved.
        try:
            from Scripts import kickoff_freeze
            prior = None
            if store.has_store(season, league_key):
                try:
                    prior = store.read_league_store(season, league_key, "lineups")
                except FileNotFoundError:
                    prior = None            # --what board built the store, no lineups
            lineups, frozen = kickoff_freeze.apply(lineups, prior)
            _log(f"  freeze      {kickoff_freeze.summary(frozen)}")
        except Exception as e:              # noqa: BLE001 - reported, not hidden
            _log(f"  freeze      FAILED ({type(e).__name__}: {e}) -- every "
                 f"projection was rebuilt, including for games already played.")

        if segment is not None:
            lineups = _stitch(lineups, "lineups", season, league_key, segment)

    reblended_at = None
    if "reblend" in what and "lineups" not in what:
        # The intraday re-blend (docs/plans/56-intraday-reblend.md). Skipped when
        # `lineups` is also requested, which rebuilds the same week and every other.
        # It rewrites only the current week's rows, behind the kickoff freeze, and
        # writes nothing at all when no pre-game number or roster fact moved -- the
        # bucket keeps every PUT for 90 days.
        from Scripts import kickoff_freeze, reblend
        from Scripts.equivalence import build_week_frame

        start = time.time()
        stored = store.read_league_store(season, league_key, "lineups")
        fresh, league = build_week_frame(name, season, return_league=True)
        week = int(pd.to_numeric(fresh["week"]).max())
        in_week = pd.to_numeric(stored["week"]).astype("Int64") == week
        fresh, frozen = kickoff_freeze.apply(fresh, stored[in_week])
        material, counts = reblend.material_change(stored[in_week], fresh)
        timings["reblend"] = time.time() - start
        _log(f"  reblend     week {week}: {reblend.summary(counts)}   "
             f"{timings['reblend']:.2f}s")
        _log(f"  freeze      {kickoff_freeze.summary(frozen)}")
        if material:
            lineups = reblend.splice(stored, fresh, week)
            reblended_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        else:
            _log("  reblend     nothing material moved; not written")

    if "live" in what and "lineups" not in what and "reblend" not in what:
        # Skipped when `lineups` is also requested: the full build resolves the same
        # columns from fresher inputs, so patching its output would be a second
        # ESPN round-trip to arrive at the same numbers.
        from Scripts.live import refresh_live

        start = time.time()
        lineups, counts = refresh_live(name, season, league=_league())
        timings["live"] = time.time() - start
        _log(f"  live        week {counts['week']}: {counts['patched']} patched, "
             f"{counts['added']} added, {counts['uncovered']} not covered   "
             f"{timings['live']:.2f}s")
        _log(f"  live        {counts['states']}"
             f"{'  <- games in progress' if counts['live'] else ''}")

    if "board" in what:
        from Scripts.draft.adp import fetch_draft_market, market_summary
        from Scripts.draft.board import board_summary, build_board
        from Scripts.season_projections import build_season_projections

        start = time.time()
        # One request per league, not one per run: the pool ESPN returns reflects
        # that league's roster slots, so the IDP league's response carries
        # individual defenders and nobody else's does. See adp._MARKET_CACHE.
        market = fetch_draft_market(_league(), season)
        _log(f"  market      {market_summary(market)}")

        projections = build_season_projections(_league(), season=season,
                                               market=market)
        board = build_board(_league(), projections, market, season=season)
        timings["board"] = time.time() - start
        _log(f"  board       {board_summary(board)}")
        _log(f"  board       {board.shape[0]:>6} rows x {board.shape[1]:>4} cols "
             f"  {timings['board']:.2f}s")

    if "results" in what:
        # What was scored, with no projections anywhere near it. That is the whole
        # reason this artifact exists: `lineups` carries FP_/PINNY_/BOL_ columns,
        # FantasyPros serves no season parameter, and so a past season's blend
        # inputs are simply gone -- `--what lineups --season 2024` fails on a
        # missing FantasyPros file and always will. Box scores have no such
        # problem, and espn_api serves them from 2019.
        from Scripts.scrape_player_stats import get_ply_stats_by_matchup

        start = time.time()
        actuals = get_ply_stats_by_matchup(
            cfg["ID"], season, cfg["SWID"], cfg["ESPN_S2"],
            weeks=_weeks_from(segment, cfg, season))
        missing = [column for column in RESULTS_COLUMNS
                   if column not in actuals.columns]
        if missing:
            raise RuntimeError(
                f"results is missing {missing} for {season}; the box-score shape "
                "changed and the acquisition split reads these columns."
            )
        results = actuals[list(RESULTS_COLUMNS)].copy()
        if segment is not None:
            results = _stitch(results, "results", season, league_key, segment)
        timings["results"] = time.time() - start
        _log(f"  results     {results.shape[0]:>6} rows x {results.shape[1]:>3} "
             f"cols   {timings['results']:.2f}s")

    if "draft" in what:
        from Scripts.draft.history import fetch_draft_history, history_summary
        from Scripts.draft.tendencies import build_tendencies, tendencies_summary

        start = time.time()
        # Every season the league has existed, not just this one: a tendency is
        # the whole point and one draft is not a tendency. No League object is
        # needed -- this is one JSON request per season.
        seasons = range(int(cfg["start"]), season + 1)
        if segment is None:
            history = fetch_draft_history(cfg["ID"], seasons, swid=cfg["SWID"],
                                          espn_s2=cfg["ESPN_S2"],
                                          current_season=season)
        else:
            history = _draft_with_prior(cfg, seasons, season, league_key, segment,
                                        fetch_draft_history)
        timings["draft"] = time.time() - start
        _log(f"  draft       {history_summary(history)}   {timings['draft']:.2f}s")

        if history.is_empty():
            # Pre-draft in a league's first season. Writing an empty artifact
            # would make the page offer a tendencies table with nothing in it.
            _log("  draft       no drafts on record yet; nothing written")
        else:
            owners = build_tendencies(history)
            _log(f"  tendencies  {tendencies_summary(owners)}")
            # Pandas at the store boundary: write_league_store's contract is
            # pandas, and one conversion here is cheaper than a second write path.
            draft = history.to_pandas()
            tendencies = owners.to_pandas()

    if "team_stats" in what:
        from Scripts.scrape_team_stats import scrape_team_stats

        # **A league in its first season builds like any other, and used to be
        # skipped here.** The skip landed 2026-08-06 with the store itself, against a
        # real failure: `scrape_team_stats` normalised every season's scores against
        # the median of `end_year - 1`, and with one season in the frame there was
        # nothing to divide by. It was fixed at the source on 2026-09-07 -- see
        # `_multiplier` there, which resolves an absent, NaN or non-positive baseline
        # to 1.0 and names this exact case -- but the skip was not removed with it, so
        # `jeffs_league` (2026-only) silently had no `team_stats` for a month. That
        # cost the Matchup tab its fixture and Home its standings and win probability,
        # in a league where the data was there the whole time.
        #
        # Standings never needed the adjustment at all: `home.records` reads raw
        # `team_score`/`opp_score`, so the normalisation is not on that path.
        # **Only the season in progress is re-scraped, and that is what makes this
        # affordable to run nightly.** The full sweep is priced by history rather
        # than by league size and grows every year: measured 2026-09-16, Winfield
        # (2016-2026) 58.87s, Knights (2022-) 40.84s, GOP (2023-) 33.35s, the three
        # 2024- leagues ~21s each, and Jeffs -- 2026 alone -- **1.95s**. 218.91s for
        # eight leagues, against ~16s if each rebuilds only the current season.
        #
        # That cost is the whole reason `team_stats` sat outside the nightly, and
        # the whole reason the Matchup tab broke every Tuesday: ESPN caps the scrape
        # at `currentMatchupPeriod`, so week N+1's fixture is unreachable until the
        # counter turns over and then nothing goes to fetch it. Week 2 of 2026 was
        # available from ~03:30 and still missing twelve hours later.
        #
        # `df_prev` is not an optimisation, it is the correctness condition.
        # `scrape_team_stats` normalises each season against the median of
        # `end_year - 1`, and it reads that baseline off the frame it is handed --
        # so the stored prior seasons must go in, or `team_score_adj` silently
        # changes meaning. Passing the year explicitly rather than inferring it from
        # `df.year.max()` is what makes January work: at a season rollover the
        # stored max is still last season, and inferring would re-scrape that one
        # instead of starting the new one.
        start_year = int(cfg["start"])
        previous = None
        if not rebuild_history:
            try:
                stored = store.read_league_store(season, league_key, "team_stats")
            except FileNotFoundError:
                stored = None
            # A league with no store, or one whose store holds only the season we
            # are about to rebuild, has no history to carry -- so there is nothing
            # to be incremental about and the full sweep is the only correct answer.
            # This is how a first-season league bootstraps (`jeffs_league`, 2026)
            # and how a new league joins.
            if stored is not None and "year" in stored.columns:
                kept = stored[stored["year"].astype(int) != int(season)]
                if not kept.empty:
                    previous = kept

        # The replaced league's weeks, recomputed into this season's records rather
        # than appended after them, so standings run 1..N without restarting.
        carried = {}
        if segment is not None:
            frozen = prior_league.read_prior(season, league_key, "team_stats")
            if frozen is None:
                raise FileNotFoundError(
                    f"{league_key} {season} has a prior segment but no frozen "
                    f"team_stats; run `python -m Scripts.prior_league --freeze "
                    f"{league_key}` against a store the old league built.")
            carried = {"first_week": segment.first_week, "carried": frozen}

        start = time.time()
        if previous is None:
            team_stats = scrape_team_stats(
                league_id=cfg["ID"], start_year=start_year, end_year=season,
                swid=cfg["SWID"], espn_s2=cfg["ESPN_S2"], **carried,
            )
            span = f"{start_year}-{season}, full"
        else:
            team_stats = scrape_team_stats(
                league_id=cfg["ID"], start_year=season, end_year=season,
                swid=cfg["SWID"], espn_s2=cfg["ESPN_S2"], df_prev=previous,
                **carried,
            )
            span = (f"{season} only, {int(previous['year'].min())}-"
                    f"{int(previous['year'].max())} carried")
        timings["team_stats"] = time.time() - start
        _log(f"  team_stats  {team_stats.shape[0]:>6} rows x "
             f"{team_stats.shape[1]:>3} cols   {timings['team_stats']:.2f}s "
             f"({span})")

    if "pool" in what:
        from Scripts import pool as pool_mod

        # The frame this run built, or the stored one on a `--what pool` backfill.
        source = lineups
        if source is None and store.has_store(season, league_key):
            try:
                source = pd.read_parquet(
                    store.artifact_path(season, league_key, "lineups"))
            except (OSError, ValueError) as exc:
                _log(f"  pool        cannot read stored lineups: {exc}")
                source = None

        week = getattr(_league() if source is None else league, "current_week", None)
        if week is None and source is not None and "week" in source.columns:
            week = int(source["week"].max())

        if source is None or week is None:
            _log("  pool        no lineups to snapshot")
        else:
            start = time.time()
            board_frame = None
            if store.has_store(season, league_key):
                board_path = store.artifact_path(season, league_key, "board")
                if board_path.exists():
                    board_frame = pd.read_parquet(board_path)
            fresh = pool_mod.snapshot(source, int(week), board_frame)
            if fresh.empty:
                # Loud, not silent: an empty pull here means ESPN served no wire,
                # and quietly writing nothing would look identical next week to
                # having captured it.
                _log(f"  pool        week {week}: EMPTY -- nothing captured")
            else:
                existing = None
                existing_path = store.artifact_path(season, league_key, "pool")
                if existing_path.exists():
                    existing = pd.read_parquet(existing_path)
                pool_history = pool_mod.accumulate(existing, fresh)
                timings["pool"] = time.time() - start
                _log(f"  pool        {fresh.shape[0]:>6} available in week {week}; "
                     f"history {pool_history.shape[0]} rows over weeks "
                     f"{pool_mod.weeks_present(pool_history)}   "
                     f"{timings['pool']:.2f}s")

    if "playoff_odds" in what:
        playoff_odds = _build_playoff_odds(season, league_key, lineups, team_stats,
                                           cfg.get("playoff_ineligible") or [])
        if playoff_odds is not None:
            timings["playoff_odds"] = playoff_odds.attrs.pop("elapsed", 0.0)

    if all(artifact is None for artifact in
           (lineups, team_stats, board, draft, tendencies, results, pool_history,
            playoff_odds)):
        _log("  nothing to write")
        return timings

    # Deferred for the same reason as build_league_frame above.
    from Scripts.projection_utils import weekly_sources_present

    start = time.time()
    directory = store.write_league_store(
        season, league_key,
        lineups=lineups, team_stats=team_stats, board=board, draft=draft,
        tendencies=tendencies, results=results, pool=pool_history,
        playoff_odds=playoff_odds, league=league,
        # A re-blend is not a build: `built_at` is what the app's stale badge reads
        # to say "the nightly was missed", and a re-blend every 30 minutes would hide
        # exactly that. It records `reblended_at` instead.
        preserve_built_at=reblended_at is not None,
        meta_extra={
            **({"reblended_at": reblended_at} if reblended_at else {}),
            "display_name": cfg["display_name"],
            "primary_owner": cfg["primary_own"],
            "league_id": int(cfg["ID"]),
            # Written every run, so removing an owner from config clears it.
            "playoff_ineligible": cfg.get("playoff_ineligible") or [],
            # The week matters: "present" now means the file also carries rows for
            # the week being built, because a 60-row file from three weeks ago was
            # reporting FantasyPros as live. `league` is None on a run that built
            # no artifact needing it (`--what team_stats`), and None week means
            # "any week", which is the old meaning.
            "weekly_sources_present": weekly_sources_present(
                season, week=getattr(league, "current_week", None)),
        },
    )
    timings["write"] = time.time() - start
    try:
        shown = directory.relative_to(REPO_ROOT)
    except ValueError:
        # A redirected store (tests) lives outside the repo.
        shown = directory
    _log(f"  wrote       {shown}   {timings['write']:.2f}s")
    return timings


def push_built(names: Sequence[str], season: int, what: Sequence[str]) -> int:
    """Publish what this run built, for the leagues that succeeded.

    **Only the artifacts named in ``what``, only these leagues, and never a dated
    snapshot.** The snapshot prefix is the one part of the bucket with an unbounded
    slope -- one board per league per night, no expiry rule -- and a dated board means
    "the market as it stood on date D". An ad-hoc refresh has no business minting one:
    the nightly already does it, and a second copy on the same date would silently
    replace the morning's.

    Args:
        names: Display names or config keys that built successfully.
        season: Season year.
        what: The ``--what`` values that ran, mapped through
            :data:`PUSH_ARTIFACTS`.

    Returns:
        int: Objects uploaded. Zero is the common and correct answer when nothing
        moved -- see :func:`Scripts.s3_store.push_league_store`.
    """
    from Scripts import sync

    artifacts = sorted({a for w in what for a in PUSH_ARTIFACTS.get(w, ())})
    keys = [resolve_league(name)["key"] for name in names]
    count, failures = sync.push(["store"], season, snapshot_date=None,
                                leagues=keys, only=artifacts or None)
    for detail in failures:
        _log(f"  push        FAILED  {detail}")
    return count


def refresh(
    leagues: Optional[Sequence[str]] = None,
    season: Optional[int] = None,
    what: Sequence[str] = DEFAULT_WHAT,
    rebuild_history: bool = False,
    push: bool = False,
) -> Tuple[Dict[str, str], Dict[str, Dict[str, float]]]:
    """Build stores for several leagues, isolating failures.

    One league failing must not abort the rest -- expired cookies on a leaguemate's
    league should not cost you your own store. A failing league's existing store is
    left untouched, so the app keeps showing the older build time rather than
    nothing, which is the honest outcome.

    Args:
        leagues: Display names or config keys. Defaults to every configured league.
        season: Season year. Defaults to the configured season.
        what: Artifacts to build.
        rebuild_history: Passed to :func:`refresh_league`.
        push: Publish the leagues that succeeded to S3. **Only those** -- a league
            that raised has an untouched store on disk, and pushing it would send
            the previous build's bytes wearing this run's intent. The dedup in
            ``push_league_store`` would skip them anyway; excluding them is so the
            log does not claim to have published a league that failed.

    Returns:
        tuple: ``({league: "ok" | error string}, {league: timings})``.
    """
    season = get_season() if season is None else int(season)
    targets = list(build_lg_vars()) if leagues is None else list(leagues)

    results: Dict[str, str] = {}
    timings: Dict[str, Dict[str, float]] = {}

    for name in targets:
        try:
            timings[name] = refresh_league(name, season, what,
                                           rebuild_history=rebuild_history)
            results[name] = "ok"
        except Exception as e:                      # noqa: BLE001 - reported, not hidden
            results[name] = f"{type(e).__name__}: {e}"
            _log(f"  FAILED  {type(e).__name__}: {e}")
            _log("  previous store left in place")

    _summarise(results, timings, season)

    if push:
        built = [n for n, s in results.items() if s == "ok"]
        if built:
            _log(f"\n===== publish: {len(built)} league(s) =====")
            _log(f"  push        {push_built(built, season, what)} objects uploaded")
    return results, timings


def _summarise(
    results: Dict[str, str],
    timings: Dict[str, Dict[str, float]],
    season: int,
) -> None:
    """Print the per-league outcome and elapsed time.

    Args:
        results: League to status.
        timings: League to per-step seconds.
        season: Season year, for the header.
    """
    _log(f"\n===== store: {season} =====")
    total = 0.0
    for name, status in results.items():
        elapsed = sum(timings.get(name, {}).values())
        total += elapsed
        mark = "ok    " if status == "ok" else "FAILED"
        detail = "" if status == "ok" else f"  {status}"
        _log(f"  {name:<28} {mark} {elapsed:>6.2f}s{detail}")
    _log(f"  {'TOTAL':<28}        {total:>6.2f}s")

    failed = [n for n, s in results.items() if s != "ok"]
    if failed:
        _log(f"\n{len(failed)} league(s) failed: {failed}")


def main(argv: Optional[List[str]] = None) -> int:
    """Command-line entry point. See ``python -m Scripts.refresh --help``."""
    p = argparse.ArgumentParser(
        prog="python -m Scripts.refresh",
        description="Build the local data store the app reads from.",
    )
    target = p.add_mutually_exclusive_group(required=True)
    target.add_argument("--league", action="append", dest="leagues", metavar="NAME",
                        help="repeatable; display name or config key")
    target.add_argument("--all", action="store_true",
                        help="every league in config.yaml")
    p.add_argument("--season", type=int, help="defaults to config.yaml season")
    p.add_argument("--what", default=",".join(DEFAULT_WHAT),
                   help=f"comma-separated, from {list(WHAT_CHOICES)} "
                        f"(default: {','.join(DEFAULT_WHAT)}). team_stats rebuilds "
                        f"the season in progress and carries stored seasons "
                        f"forward; board is the pre-season draft board.")
    p.add_argument("--rebuild-history", action="store_true",
                   help="team_stats: re-derive every season instead of only the "
                        "one in progress. Slow, and only needed after changing how "
                        "a past season is scraped.")
    p.add_argument("--push", action="store_true",
                   help="publish the leagues that succeeded to S3, scoped to the "
                        "artifacts --what built. Never writes a dated board "
                        "snapshot; unchanged bytes are skipped.")
    args = p.parse_args(argv)

    what = [w.strip() for w in args.what.split(",") if w.strip()]
    unknown = [w for w in what if w not in WHAT_CHOICES]
    if unknown:
        p.error(f"unknown --what value(s) {unknown}; known: {list(WHAT_CHOICES)}")

    http_timeout.install()
    results, _ = refresh(
        leagues=None if args.all else args.leagues,
        season=args.season,
        what=what,
        rebuild_history=args.rebuild_history,
        push=args.push,
    )
    return 0 if all(v == "ok" for v in results.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
