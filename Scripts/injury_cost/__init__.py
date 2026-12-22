"""Value lost to injury, per fantasy team, for one league-season.

A one-off report, built so it can be rerun for any season ``Scripts.backup_league``
can snapshot. Two measures of what an injury cost a team, side by side:

1. **Draft capital** -- what the pick was worth. A curve fitted to this league's
   draft says how many points per week a pick at each slot returns when healthy;
   each game missed costs the curve's value at the injured player's slot.
2. **Lineup value** -- what the team actually lost. The injured player is put back
   on the roster at his healthy average, the best lineup is rebuilt, and the gain
   over the best lineup the team really had is the loss. A benched backup costs
   nothing; a stud replaced by a waiver-wire flex costs the gap.

Lineup losses are then replayed through the schedule to find **matchups flipped**:
games whose result changes when both teams have their injured players back.

Modules:
    raw          -- parse a ``backup_league`` ``espn_raw`` directory into frames.
    availability -- weekly injury designations, byes, and injury episodes.
    value        -- baselines, the draft-capital curve, lineup losses, flips.
    report       -- assemble the per-team summary and render the HTML page.

Usage::

    python -m Scripts.backup_league --league knights_ffl --season 2026
    python -m Scripts.injury_cost --backup Data/Backups/Knights_FFL_2026_backup_2026-11-30

The methodology, and the rules for who carries an injury, are in
``docs/plans/58-injury-cost.md``.
"""
