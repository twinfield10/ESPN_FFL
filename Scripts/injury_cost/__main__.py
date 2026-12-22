"""CLI: build the injury-cost page for one backed-up league-season.

    python -m Scripts.backup_league --league knights_ffl --season 2026
    python -m Scripts.injury_cost --backup Data/Backups/Knights_FFL_2026_backup_2026-11-30

Pass ``--backup`` once per season for one page with a season switcher and an
all-seasons view. Writes ``Data/exports/injury_cost_<league>.html`` (gitignored) and
a JSON copy of the page data beside it, and prints each season's leaderboard.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import List, Optional

from Scripts import paths
from Scripts.injury_cost import raw, report


def main(argv: Optional[List[str]] = None) -> int:
    """Build and write the report.

    Args:
        argv: Command-line arguments; ``sys.argv`` when None.

    Returns:
        int: Exit code.
    """
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--backup", required=True, type=Path, action="append",
                    help="Data/Backups/<name> written by Scripts.backup_league; repeat per season")
    ap.add_argument("--snapshots", type=Path, default=None,
                    help="injury snapshot dir for the latest season "
                         "(default Data/Injuries/<season>/snapshots)")
    ap.add_argument("--through-week", type=int, default=None,
                    help="last week to cost (default: last fully final week)")
    ap.add_argument("--out", type=Path, default=None, help="HTML path to write")
    args = ap.parse_args(argv)

    # Order by the season each backup is for, not its folder name: --snapshots and
    # --through-week belong to the latest season only.
    season_of = {b: raw.settings(raw.espn_raw_dir(b))["season"] for b in args.backup}
    backups = sorted(args.backup, key=season_of.get)
    seasons = []
    for backup in backups:
        latest = season_of[backup] == max(season_of.values())
        data = report.build(backup, snapshot_dir=args.snapshots if latest else None,
                            through_week=args.through_week if latest else None)
        seasons.append(data)
        if data["designations"] == "ir_slot_only":
            print(f"WARNING: {data['season']}: no injury report found -- only league IR-slot "
                  f"weeks count as injuries.", file=sys.stderr)
        print(f"\n{data['league']} {data['season']}, weeks 1-{data['through_week']} "
              f"({data['designations']}): {data['totals']['episodes']} injuries, "
              f"{data['totals']['flips']} matchups flipped")
        print(f"{'team':22s} {'lineup':>7s} {'draft':>7s} {'missed':>6s}  record  healthy")
        for t in data["teams"]:
            print(f"{t['owner']:22s} {t['lineup_lost']:7.1f} {t['dc_lost']:7.1f} "
                  f"{t['games_missed']:6d}  {t['record']:6s}  {t['healthy_record']}")

    slug = re.sub(r"[^a-z0-9]+", "_", seasons[-1]["league"].lower()).strip("_")
    out = args.out or paths.DATA_DIR / "exports" / f"injury_cost_{slug}.html"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(report.render(seasons))
    out.with_suffix(".json").write_text(json.dumps(seasons, indent=1))
    print(f"\nwrote {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
