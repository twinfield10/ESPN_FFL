# ESPN Fantasy Football Analytics

Pulls league data from the ESPN Fantasy API for eight leagues, blends six
independent projection sources into each league's **own** scoring settings, and
publishes weekly lineup and free-agent boards to a local app and to Google
Sheets.

Everything is league-agnostic: scoring rules and roster slots are read from each
league via the API, so the same code handles a 6-team standard league, a 16-team
IDP league, and a superflex league without special-casing.

- **[docs/STATE_OF_THE_REPO.md](docs/STATE_OF_THE_REPO.md)** — what works, what
  is broken, and the prioritised backlog. Start here.
- **[docs/projection_pipeline.html](docs/projection_pipeline.html)** — how the blend
  works: stat lines in, one equal vote per source with an opinion, `TRUE_Points` out.
  The narrative. Hand-written, and its figures are stamped 2026-08-24.
- **[docs/projection_sources.html](docs/projection_sources.html)** — what each source
  *is*: how it is fetched, whether it is available at the draft or week to week, what
  it depends on, and which way it is biased by stat and position. Generated from the
  live board by `python -m Scripts.lab.sources`; open either in a browser, no build
  step.
- **[docs/DRAFT_READINESS.md](docs/DRAFT_READINESS.md)** — the 2026 draft countdown:
  the dates ESPN has, what is verified working, and what to do on which day.
  Temporary — retire it after the last draft.
- **[docs/DATA_CATALOGUE.md](docs/DATA_CATALOGUE.md)** — what every dataset *is*: the
  grain of a row, what the columns mean, and **how the tiers join**. For how much of
  it there is right now, `python -m Scripts.catalogue`.
- **[docs/SEASON_ROLLOVER.md](docs/SEASON_ROLLOVER.md)** — the weekly and annual
  runbooks.
- **[docs/guides/](docs/guides/)** — what to send somebody whose league is not
  in `config.yaml` yet: an illustrated walkthrough of collecting their league
  id, `SWID` and `espn_s2`, rendered as a PDF to hand over. Rebuild both the
  HTML and the PDF with `python -m Scripts.guide_credentials`.
- **[docs/plans/](docs/plans/)** — small, self-contained upgrade plans.

---

## Setup

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp config.example.yaml config.yaml   # then fill in your ESPN cookies
aws configure                        # then check: aws sts get-caller-identity
```

`config.yaml` holds live ESPN session cookies and is gitignored — never commit
it. `config.example.yaml` documents how to obtain each value.

**AWS credentials are not optional for the app.** S3 is the system of record and
the app reads it *by default*, so a fresh clone with no `~/.aws/credentials`
fails at the first store read with `Unable to locate credentials`. Any of the
standard boto3 sources work — `aws configure`, an `AWS_PROFILE`, or
`AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` in the environment; there is no
project-specific variable and nothing is read from `config.yaml`. The bucket is
`espn-ffl-data` in `us-east-2`, and the principal needs read plus
`s3:PutObject` under it to run the nightly push.

To work without AWS at all, run `ESPN_FFL_STORE_SOURCE=local` against a `Data/`
you already have — but note a fresh clone's `Data/` is *empty*, since nothing
under it is tracked in git, and populating it is itself a `--pull` from S3. So
local-only is an offline escape hatch for a machine that has synced once, not a
way to skip the setup.

Google Sheets output additionally needs a GCP service-account key at
`gs4creds.json` (also gitignored), with the target spreadsheets shared to the
service account's email. Skip it if you only want the local app — the
`gspread`/`oauth2client` dependencies are then optional too.

The R scripts need `tidyverse`, `nflfastR`, and `nflreadr`.

**Run everything from the repo root.** Modules import as `Scripts.<name>`, so
scrapers are invoked with `-m`:

```bash
python -m Scripts.scrape_FP        # not: python Scripts/scrape_FP.py
```

Tests need no network or credentials:

```bash
pytest
```

---

## Layout

```
config.yaml                  # leagues + credentials (gitignored)
populateGoogleSheet.py       # weekly entry point -> Google Sheets
FF Analysis Notebook.ipynb   # interactive analysis
Scripts/
  paths.py                   # repo-root-relative, season-scoped path helpers
  config_utils.py            # config.yaml loader -> lg_vars, resolve_league()
  nfl_utils.py               # schedule; current season + week
  fetch_utils.py             # fetch_league(): the single ESPN entry point
  scrape_player_stats.py     # ESPN player stats + build_scoring_table()
  scrape_team_stats.py       # ESPN team/matchup history
  scrape_FP.py               # FantasyPros projections
  scrape_pinnacle_season.py  # Pinnacle season props (guest API)
  books/engine.py            # weekly props from the sportsbook engine; Bet105 live (plan 54)
  scrape_BOL.py              # BetOnline weekly props  [BROKEN - see docs]
  books/weekly_props.py      # FanDuel, DraftKings, Novig, 4Casters weekly props (plan 52)
  projection_utils.py        # the projection blend pipeline
  scoring.py                 # the scoring registry (one source of truth)
  equivalence.py             # build_league_frame(): the single ingest path
  refresh.py                 # builds the store  <- the app's only writer
  store.py                   # the local store's read/write contract
  s3_store.py                # the S3 boundary: keys, checksums, ETag-cached reads
  sync.py                    # --push / --pull / --verify between disk and S3
  catalogue.py               # what data do we have? -> docs/DATA_CATALOGUE.md
  crosswalk.py               # gsis_id <-> espn_id <-> fantasypros_id
  draft/adp.py               # ADP, auction values, ESPN season projections
  draft/board.py             # replacement level, VOR, tiers, value
  draft/history.py           # every pick the league has ever made
  draft/tendencies.py        # what each manager does that the room does not
  analytic_utils.py          # lineup efficiency, records, SOS
  luck_index.py              # 7-factor weekly luck index
  simulation_utils.py        # Monte Carlo season sim + playoff odds
  tidbit_utils.py            # report formatters
app/                         # local Streamlit app; reads the store, never ESPN
  main.py                    # entry: st.navigation
  store.py                   # cached, Polars-native reads + staleness
  auth.py                    # who is looking, and which leagues they may open
  draft_view.py              # the draft board's derivations, testable without Streamlit
  components/header.py       # league/season/week picker, freshness, refresh
  routes/                    # one file per tab, registered with st.Page
R/
  GetNFL.R                   # schedule + season stats via nflfastR
  GetPlayerIDs.R             # the cross-provider player id table
  GetSeasonProps.R           # BetOnline season-long futures
Data/                        # local: a writer's scratch pad + a read cache.
  NFL/<season>/              #   Not tracked in git -- S3 is the record.
  NFL_Schedules.csv          # current season schedule (drives season + week)
  Projections/<source>/Season/<season>/
  Projections/<source>/Landing/<season>/
  Scoring/scoring.csv        # the scoring registry
  NFL/player_ids.parquet     # the id crosswalk
  G2/<season>/               # the one thing that cannot be rebuilt
  Store/<season>/<league>/   #   lineups.parquet, board.parquet, meta.json
  .s3cache/                  # downloaded objects, keyed by ETag; safe to delete
  Backups/                   # league backups, local only -- never committed
```

Data paths are **season-scoped**. Before 2026 they were not, so a new season's
scrape merged into the previous season's files.

### The data lives in S3

`s3://espn-ffl-data` (`us-east-2`, versioned) is the system of record; `Data/` is
local scratch and is **not tracked in git**. Keys are Hive-partitioned so a query
engine can prune on them:

```
store/season=2026/league=knights_ffl/board.parquet        # what the app reads
snapshots/board/season=2026/league=knights_ffl/date=.../  # one board per night
archive/g2/season=2026/                                   # irreproducible
nfl/season=2026/  projections/  scoring/  injuries/       # inputs and cache
```

```bash
python -m Scripts.sync --push       # after any refresh; the nightly job does it
python -m Scripts.sync --verify     # SHA-256 both sides, exits 1 on a difference
python -m Scripts.sync --pull       # rebuild Data/ on a fresh machine
python -m Scripts.catalogue --both  # what is actually there, disk and bucket
python -m Scripts.backup_league --league Jeffs_League  # raw ESPN backup, zip to ~/Downloads
python -m Scripts.prior_league jeffs_league --show     # a league recreated mid-season: its frozen weeks
```

The app reads S3 by default. `ESPN_FFL_STORE_SOURCE=local` reads disk instead
(offline, and the draft-morning escape hatch); `auto` prefers S3 and falls back.
See [plan 24](docs/plans/24-s3-data-flow.md).

---

## Local app

The app reads the store and nothing else — no page talks to ESPN. That separation is
not stylistic: rebuilding one league's blended frame is ~8s pre-season and rises
toward ~23s with a full season of box scores, against 11ms to read the same frame
back from parquet. A UI that recomputed on a dropdown change would be unusable, so
refresh is an explicit step.

```bash
python -m Scripts.refresh --all      # build the store (slow, hits ESPN)
python -m Scripts.sync --push        # publish it -- the app reads S3
streamlit run app/main.py            # read it (one list call, then cached)
```

Refresh options:

```bash
python -m Scripts.refresh --league Knights_FFL
python -m Scripts.refresh --league Knights_FFL --season 2025
python -m Scripts.refresh --all --what lineups,team_stats
```

`--what` defaults to `lineups`. `team_stats` is opt-in because it re-derives a
league's entire history — 2016-2026 for Winfield_Football — and nothing about
this week changes 2019. `board` is opt-in for the mirror-image reason: it is the
pre-season draft board, and nothing about week 9 changes your draft.

```bash
python -m Scripts.refresh --all --what board      # ten draft boards, ~16s
python -m Scripts.refresh --all --what draft      # pick history + owner tendencies, ~10s
```

The board is **league-aware**, which is the whole point of building one: replacement
level comes from each league's real starting slots, so the same player is ranked
differently across your ten. Josh Allen is VOR rank 9 in the 10-team superflex and
21 in 14-team Knights_FFL, because a superflex `OP` slot pushes QB replacement from
QB14 to QB20.

### Six tabs

**Home**, **Roster**, **Matchup**, **Free Agents**, **Playoffs**, **Draft** — Home first
because it is the question you actually arrive with, then a single week in the order you
work it, then **Playoffs** (seeds and bracket under each league's own ESPN tiebreaker, plus
nightly-simulated seed, division, title and first-opponent odds — see
[plan 57](docs/plans/57-playoff-bracket.md)), then Draft, which for all but one weekend of the year is history. **Player Shares is a
section of Home** rather than a tab of its own: it is the only other view that ignores
the League selector, so the two are one cross-league sweep and it draws between the
cards and Standings. The **League** and **Week** selectors sit in the sidebar, under
the identity block; **Week** governs every tab and **League** governs the four that are
about one league — they are *drawn from the entrypoint* rather than from the pages,
which is what removes a Streamlit behaviour that had twice rendered the wrong league
silently. The
season is **pinned, not selected**: every tab answers a question about the season in
progress, and a control nobody moves is one that eventually gets moved by accident. See
[plan 40](docs/plans/40-frontend-restructure.md).

**Home** is the landing page, and the only tab that is not about the selected league.
It draws one card per league you are in — record and rank, who you play, the win
probability, and the decisions each team needs — ordered worst first, so the page reads
in the order you should act. A card's highlighted button opens the tab that can act on
it *and* points the League selector at that league, which is the whole ergonomic gain:
finding the league with a ruled-out starter in it used to mean opening every one. Every
number on a card is computed by the same function the deep tab computes it with, so a
card cannot disagree with the page it sends you to. Underneath, one standings table per
league carries the record over **weeks that were actually played** — ESPN reports an
unplayed fixture as a 0-0 tie, and believing it had every team reading 0-0-1 before the
season started — beside what this week has scored and what it projects. Ranking is win
percentage, then points for, then the projection, which breaks a tie in the first two
and before week 1 is the only thing separating anybody. **Your own row is banded and
bold** — whoever the store names as that league's primary owner, which is the same
team Roster and Matchup open on, and correctly someone else's name in a league that is
theirs. `Rk` cannot do that job: you have to know your rank before you can look it up,
which is the thing you came to the table for. The band is a grey rather than a colour
on purpose — on Knights the primary owner is tenth of fourteen, which is the row that
most needs finding and least wants a hue with an opinion about it.

The sidebar's freshness line says **whether the nightly build ran**, not whether you
should refresh. It is a plain caption inside 25 hours and an error past it, because the
store is rebuilt once a night: the old one-hour threshold painted a red badge over a
6am build for the rest of the day, every day, with nothing wrong — and an alarm that
fires daily is one nobody reads. The refresh button is directly beneath it for the
case the short threshold was really about.

**Draft** holds six sub-tabs over one board read — the two you drive a draft from first:

**Board** is the working surface and 45 columns, and it is where you go *before* a
draft to decide whether you believe the numbers. **Board** is the working surface — player
search, filters for position, NFL team and bye week, an auction budget, and the table,
sorted by VOR. **Values** is where the room and our valuation disagree. **League** is
what does not change during a draft: the positional cliff, the tier runway, and who you
are drafting against. **Calibration** is where *we* disagree with ESPN, and whether
that disagreement is a player or the model.

**Sheet** is the on-the-clock view: four position panels in a 2x2 grid, banded by
tier, seven columns each — `Tier · Player · TM/BYE · PTS · VALUE · PS · ADP`. Click a
row to cross a player off; click again to put him back. Its organisation is lifted from
`DraftSheets_2026.xlsx`, the BeerSheets replacement, which is a good draft-day interface
over a weak engine — so the layout is taken and the numbers are ours. See
[plan 37](docs/plans/37-draft-sheet.md), including the two column-drift bugs in the
workbook that made this a reimplementation rather than a port.

`PS` is the column worth learning. **Positional scarcity** is how much of that
position's value over replacement is still sitting *below* a player and undrafted —
high means plenty behind him and no urgency, low means the cliff is here. It decays as
you cross names off: RB1 on Knights runs from 90% to 25% as the twelve backs below him
go. Nothing else on either page answers "if I pass on him, what is actually left".

The **Availability** toggle discounts every projection by the games the model expects a
player to miss. It is **off by default on purpose**: the discount is real money (Puka
Nacua 339 → 275) and it reorders within position, but the availability head is the
weakest arm of the model that produces it — prior-season games predict next season at
r = +0.343. Look at it every time; do not assume it is the better number.

The auction budget matters more than it looks. ESPN publishes its market auction values
against **its own $200 budget**, so the `$` column was denominated in somebody else's
money — and until 2026-08-28 the fix was a straight `budget/200` rescale that never saw
**team count**, which put GOP's market total at $2,702 against the $4,000 actually on
the table while six-team Winfield read $2,083 against $1,200. Both sides of the cash
lens now go through one allocation — every roster spot reserves its $1, and what is
left is split in proportion to value — so our dollars and the market's sum to the same
pool and the difference between them means something. The budget is read from ESPN,
because it varies: GOP Degenerates plays for $250 and the others for $200. It is set on
the Board sub-tab and the Sheet reads the same frame, so the two cannot drift.

**Keeper leagues.** ESPN carries last season's rosters into a keeper league before
anyone declares, so GOP's board arrives with 252 players held against a keeper limit
of 2. A roster bigger than the limit cannot be a list of keepers, so the board treats
everyone as available and says so, and turns the filter back on by itself once
rosters shrink. `Keeper $` is what it costs the current holder to keep a player —
measured, not assumed: 130 of GOP's keeper prices are exactly their 2025 auction
bid, and a player claimed off waivers has no winning bid to record, so he keeps for
the $1 minimum. Being on a roster is what confers a price; only a free agent has none.

Every column on the board has a **Glossary** entry under the table — its source and
a one-line derivation — generated from the same list that builds the table, so the
two cannot drift.

**Two ways to measure value.** `ADP` is our VOR rank against the market's draft
position, which is the right comparison when a pick is a place in a queue. `Cash` is
our dollar valuation against ESPN's average auction price, which is the right one
when there is no queue, only a price. Auction leagues open on Cash.

**Rundown** appears once a league has drafted, and grades every roster in it under
**three independent bases side by side** — ESPN's projections, The Athletic's, and ours
— rather than averaging them into a verdict. The headline is the best *legal starting
lineup*, because a season is scored out of one and four good quarterbacks are one good
quarterback. A letter grade sits beside each rank as a pure rescaling of the percentile,
labelled as such: it adds no evidence and cannot disagree with the rank it comes from.
The row worth reading is the widest disagreement between the three, because a roster
ESPN likes and The Athletic does not is a roster whose value rests on a claim you can go
and check.

The board a rundown grades against is **frozen** once the drafts finish
(`python -m Scripts.freeze --all`), because `board.parquet` rebuilds every morning and
grading a September draft against a December board measures who got lucky. The tab says
which basis it used, every time. See [plan 41](docs/plans/41-projection-freeze.md).

### Roster, Free Agents, Matchup

**Roster** is the Sunday-morning tab: the lineup ESPN has set beside the best one
available, and **the specific swaps between them**. Knowing you left 19 points on the
table does not tell you to start Trevor Lawrence over Philip Rivers, so the swaps are
the deliverable and the efficiency score is not. The gains sum to the difference between
the two lineups exactly. Players on bye or ruled out are excluded from the optimum and
flagged loudly if one is in your starting lineup.

Slots are read from **what is actually being started** rather than from
`meta["starting_slots"]`, which is written when a board is built and can be a month out
of step with the lineups it would be applied to — GOP's metadata says its only
defensive slot is `DP`, while its lineups hold players at `CB`, `DE`, `DT`, `LB` and `S`.

**Free Agents** is the eight `FA_*` Sheets tabs collapsed into one filter. The pool is
not a separate artifact: `lineups.parquet` carries every unrostered player as extra rows
on a synthetic team called `Free Agent`, which is why this tab and Roster agree about
what a player projects. **Add/drop is scored as one decision** — the difference between
two optimal lineups — because a receiver who out-projects your worst bench player by
four points is worth nothing if he still would not start. The common answer is "none of
these would improve your lineup", and it is the answer worth trusting.

**Matchup** puts a **calibrated win probability** on the week. A projected margin is not
a decision: six points on a lineup whose weekly standard deviation is 23 is barely an
edge. The dispersion is fitted per position on 15,989 started player-weeks from 2025 and
**back-tested against four pre-committed gates** before the number was allowed on
screen — team-level interval coverage 0.802 against a nominal 0.800, every predicted
decile within 2.8pp of its realised win rate, Brier 0.2277 against 0.2500. If those
fail, the tab shows the margin and says the probability did not calibrate; a
confident-looking 63% that is really a coin flip is worse than no number.

The payoff is reading a lineup change in probability rather than in points. On
Weenieless week 1 — measured before that league was disconnected — fixing the lineup is
+19.6 projected points and **+21.8pp** of win probability, 53% to 75%. On Knights the same tab reports +1.6 points and +1.4pp. Same
week, two very different reasons to care. See
[plan 42](docs/plans/42-weekly-matchup-odds.md).

Under the headline the whole fixture is **one mirrored table**. Both sides carry the
same columns — every source's number, our blend, and `Δ` against ESPN's own
projection — and the away half draws them in reverse, so the two lineups read outward
from a shared `SLOT` column in the middle. Between them sit the two `ADV` columns:
that side's points at that slot minus the other's, filled continuously from red to
green, summing to the projected margin. Rows are a **max** over both sides and the
league's own slot definition, so a slot one manager left empty leaves a gap rather
than shifting his RB2 opposite the opponent's flex.

Both tables are hand-emitted HTML rather than `st.dataframe`, because Streamlit's grid
merges no cells and stacks no third header row — and because sorting a matchup table
by one column would leave a quarterback opposite a kicker.

**Roster is the same table without the mirroring, and it is a decision table rather
than a comparison**, so it differs in three deliberate ways. `LIVE`, `TRUE` and `Δ`
come *first*, beside the player's name, because the resolved number is what the
lineup is chosen on. `LIVE` leads on both tables — it is what the player is worth
*now*, and at kickoff it equals the blend exactly, so it costs nothing before a game
starts. `ACT` joins it once any game in the week is final. The changes are marked in the lineup rather than listed beside it: **green
`IN`** for a player to start who is currently benched, **red `OUT`** for one currently
starting who the best lineup drops, drawn directly under the man taking his place so a
swap reads as one decision. And the bench sits **below** the `TOTAL` row, because the
total is the boundary — everything above it counts, everything under it does not.

A starter dropped with *nobody* to replace him — a kicker on bye with no cover, which
is five of the 114 real 2026 team-weeks — is marked too. There is no arrival to pair
him with, so `swaps` has nothing to say about him, and he is the change you most want
flagged; `lineup.changed_ids` reports him anyway. Every mark is **printed as well as
coloured**, the same rule the draft board's `Δ` columns follow.

The Roster table also carries `Sources` — how many sources really had an opinion,
after dropping the ones imputed from the mean. The matchup table does not: that
answers a question about your own bench, and across a fixture it says nothing about
whether your receiver beats theirs. Its `TOTAL` row **does not sum it**: `Sources` is
averaged, since ten starters on one source each is not a well-corroborated lineup.

`Spread` — the standard deviation across those real sources — is composed by
`lineup_table.totals` as `√Σspread²`, which is what independent disagreements add up
to, but **is no longer drawn on either table**. At nine numeric columns a side the
disagreement *between* sources was competing with the number the table exists for.
`tail` is still a parameter, so a caller can ask for the column and it arrives
configured.

### Player Shares

On **Home**, between the league cards and Standings. Every tab answers a question about
one league; this section answers the question you actually have on the couch — **when Ja'Marr Chase catches a touchdown, is that good for
me?** — and it is not rhetorical: on week 2 of 2026, eighteen players were started in
more than one of the viewer's four leagues and **eight were on both sides**, owned in
one and faced in another. No amount of opening the Matchup tab four times says so,
because the answer is a sum and each tab holds one term.

**The currency is expected wins, and that is load-bearing rather than cosmetic.** The
data catalogue's rule — *never compare points across leagues* — is true inside this
viewer's own four: Josh Allen projects **23.27** in three of them and **31.00** in
GOP_Degenerates, which pays six for a passing touchdown. So nothing here adds a point
in one league to a point in another. Each league's points become a *probability*,
inside that league's own scoring, and probabilities are unitless. Week 2 opened at
**2.35 expected wins of 4**.

A player's **Δ Wins** is how far that total travels if he has a p90 week instead of a
p10 one. It is computed by taking him out of his side's projection **and** its spread
and putting him back at each end of his own interval — exact rather than a derivative,
because `matchup_sim.swing` moves only the mean and a superflex quarterback takes a
fifth of his lineup's variance with him. **The sign is never applied by hand**: the
perturbation lands on whichever side he actually starts on, so a player owned twice and
faced once arrives as one signed number. Beside it sits the rate, `φ(d)/σ`, which is
the weighting the tab exists for — a point in Knights_FFL at 52.7% was worth 1.20pp
and a point in Winfield_Football at 70.7% only 0.99pp.

The page is **two charts and a table**: the ten biggest reasons to root for, the ten
biggest to root against, and then the conflicts. Splitting by direction makes each
chart a single series, so neither needs a legend and both plot magnitude — the bars
compare by length and the signed value is in the tooltip. Ja'Marr Chase led week 2 at
**+0.531**, James Cook III at **−0.527**.

The Conflicts table is the part that exists nowhere else: the Seahawks defence netted
**−0.181** (yours in Jeffs, against you in Knights *and* Winfield), while Josh Allen at
+0.007 and Omarion Hampton at +0.011 read **a wash** rather than a direction. The full
ranking of all fifty-eight started players is one expander down. That
threshold came off the distribution rather than off intuition — an ordinary starter in
a single league carries 0.22 and the smallest of the 45 of them is 0.14, so 0.02 is a
tenth of the quietest real rooting interest on the page.

The summed per-point rate is the one number here that is an **index rather than a
quantity**, and the page says so *from the data*: `scoring_divergence` finds the
players whose own leagues disagree about what they project and names the worst. Δ Wins
is immune, which is why it is the headline and the sort key. Bench players are absent
by construction — they cannot score for anyone — lineups are taken as they stand, and
players in the same NFL game are treated as independent, which plan 42 measured at
*team* level and this tab does not test at its own. With no fitted dispersion it falls
back to net projected points and says so. See
[plan 50](docs/plans/50-player-shares.md).

### Whether the number is any good

14.7 points is a strong week for a running back and a poor one for a quarterback, and
until 2026-09-10 no weekly table said which. `LIVE` and `TRUE` are now **filled
against one ruler per position**, computed from the whole league-week: zero, the
median of what this league's *rostered* players at that position are worth, and the
best number anyone at that position holds. It is the Google Sheet's own
`scale_dict`, which [plan 08](docs/plans/08-frontend-weekly-views.md) always named as
the reference, with its white midpoint expressed as **alpha 0** so one pair of
colours composites correctly over both themes and no renderer needs a theme argument.

Two of the Sheet's choices carry over exactly because both are load-bearing: the pivot
**excludes** the free-agent pool — including it moves the running-back pivot by a
quarter — and the ceiling **includes** it, so a waiver-wire star still reads as one.
Only these two columns are painted. The draft board painted its levels as well as its
differences once, and at that density the table read as a heatmap and the columns
carrying a judgement stopped being the ones that caught the eye.

`LIVE` shares the ruler with `TRUE`, which is what makes one shared ruler safe: a
ruler built from projections alone puts **15–50% of realised scores above its own
ceiling** — half of all kicker and D/ST weeks — because actuals run two to three
times wider than projections. Pooling both columns makes the ceiling at least every
value either can hold, and since the two agree at kickoff the ruler widens on its own
as games finish rather than needing to know what day it is.

**The fill is blue and red, where every other fill in the repo is green and red**, and
that is the one place the rule two paragraphs above bites. `ADV` earns green/red
because every cell prints a `+` or `−`: the sign is the second channel, and a reader
who cannot separate the hues reads the number. A *level* has no sign. Measured through
the dataviz validator over both themes, green/red tops out at CVD ΔE 4.7 and never
reaches the 6–8 floor band, and below alpha 0.40 it fails the *normal-vision* floor as
well — a soft green and a soft red nobody can tell apart, which is worse than no fill
because it still looks like information. Blue/red clears outright at 12.2 and 14.2.

Matchup needs the `team_stats` artifact for the fixture list, which is opt-in:

```bash
python -m Scripts.refresh --all --what lineups,team_stats
```

**Commissioner point adjustments.** A league manager can add or remove flat points
from a team's week — a penalty for an illegal lineup, a side bet, a scoring
correction. ESPN serves it as `schedule[].home.adjustment`, `espn_api` exposes it
under no name, and **it is already inside the `totalPoints` every team score in this
repo is read from**. So the standings, `team_score` and the recorded win have always
had it; what did not was every number computed by *summing a lineup*, which is the
whole Matchup tab. In Jeffs_League week 1 the two disagreed about who won — the
lineups make it 131.06–123.30 to Jeff Wilhelm and ESPN records an 81.06–103.30 loss.

The adjustment now rides on `team_stats` as its own column and is added to the total,
the margin and the win probability, and to nothing else: it carries no variance,
because a manager's decision is not an outcome still to come. Both the headline and
the slot-by-slot table say so out loud rather than folding it in silently. Jeffs_League
is the league this happens in; the other seven have never used the feature and are
untouched.

One caveat, and it is only about history. The nightly rebuilds the season in progress
and carries stored seasons forward, so a past season reads `0.0` whether or not it was
adjusted — GOP_Degenerates 2023 week 2 really did carry +117.40. Nothing reads the
column for a finished week, and `team_score` was right the whole time, but a full
sweep is what makes the column true everywhere:

```bash
python -m Scripts.refresh --all --what team_stats --rebuild-history
```

### Who the app is for

The picker offers **your** leagues, not all eight. `config.yaml` holds eight across
four owners and the app scopes them through `app/auth.py`, which defaults to
Winfield_Football. Adding a league takes **two** edits, not one — `config.yaml` *and*
`DEFAULT_VIEWER.leagues` in that module; `jeffs_league` was configured, refreshed and
published on 2026-09-01 and stayed invisible until the tuple changed. **Removing one is
the same two edits**, and deliberately not a third: `weenieless_wanderers` came out on
2026-09-09 with its parquet left in S3, and because `store.list_leagues` reads store
prefixes rather than the config, that data is still reachable — but only under
`ESPN_FFL_ALL_LEAGUES=1`. There is **no login yet** — that module is the seam one lands in,
so identity arrives in one function rather than in every page. It is not a security
boundary; see [plan 26](docs/plans/26-user-accounts.md) for what the real thing
needs.

```bash
ESPN_FFL_ALL_LEAGUES=1 streamlit run app/main.py   # every configured league
ESPN_FFL_VIEWER=john streamlit run app/main.py     # open it as John Baizer
ESPN_FFL_VIEWER=emma streamlit run app/main.py     # open it as Emma Richardson
ESPN_FFL_OWNER_PICKER=0 streamlit run app/main.py  # hide the sidebar Owner selector
```

`ESPN_FFL_VIEWER` picks one of `auth.VIEWERS` — `tommy` (the default), `john`,
whose two leagues are `john_pc_league` and `john_atl_league`, or `emma`, whose one is
`richardson_invitational`. It is the launch flag
that replaces editing `DEFAULT_VIEWER` when you need to see what another owner sees,
and it is a **different question** from `ESPN_FFL_ALL_LEAGUES`: that one widens the
picker, this one changes who the app thinks you are, which is also the `team_owner`
it joins "my team" on. An unrecognised name raises rather than falling back to the
default, because quietly rendering the wrong owner's board is the failure the scoping
exists to prevent. A sign-in, when there is one, outranks it.

The sidebar's **Owner** selector, above League, is the same choice made at render
time rather than at launch — it applies through `auth.sign_in`, which is the seam a
real login will use, so switching owner needs no restart and the League selector
below it lands on the new owner's own league rather than holding one they cannot
open. It is **local convenience and nothing more**: `auth` is not a security
boundary with it or without it, and anyone who can open the app could already read
every league by setting `ESPN_FFL_ALL_LEAGUES`. It is on by default because a flag
to get it would cost exactly the friction it removes; `ESPN_FFL_OWNER_PICKER=0`
takes it away, which is the one thing a served deployment would set until [plan
26](docs/plans/26-user-accounts.md) replaces it.

The sidebar shows when the store was built, turns red past an hour, and lists
per-source projection coverage so a dead source is visible rather than absorbed
by imputation. Its refresh button shells out to the same CLI; a league that fails
keeps its previous store, so the badge shows an older time rather than nothing.

**ESPN reads 100% there by construction** — it is the frame every row came from,
and the other sources are read against it. It used to read 92–99.5% depending on
the league, because ESPN publishes `0.0` for an inactive or bye player and the
"real line" rule counted that as absence. Its zero is an assertion; a book's zero
on a stat it never posts is not, so only the root source counts one.

Pre-season the weekly Pinnacle and BetOnline props do not exist yet. The blend
falls back to the ESPN/FantasyPros mean for those columns, flags them imputed,
and renormalises them out of `TRUE_*` — so the numbers stay honest and the app
says so in the sidebar.

---

## How the projection blend works

> **Weekly path, from 2026-10-13:** the books enter as two pools — **`SHARP_`** (median of
> FanDuel and Novig) held at a **fixed 30%** of `TRUE_`, and **`SQUARE_`** (median of
> BetOnline, Pinnacle, DraftKings and 4Casters) at a **fixed 20%** — each abstaining where none
> of its books has a line; ESPN 10 / FantasyPros 20 / The Athletic 20 share the rest
> (`WEEKLY_WEIGHTS`). A player ESPN projects at zero with a non-Active injury status gets ESPN
> alone. The season board below is unchanged. See `docs/plans/52-more-prop-books.md`.

Five external sources — **ESPN**, **FantasyPros**, **The Athletic**, **BetOnline** and
**Pinnacle** — on **both** grains since 2026-09-09, when The Athletic began publishing a
weekly slate and joined the weekly blend it had been absent from
(`docs/plans/47-athletic-weekly.md`). Before that the draft board had five votes and the
weekly board four.
The weekly slate is fetched by `Scripts/fetch_athletic.py`: a 05:45 LaunchAgent on the
Mac mini, or `--href <copied link>` when the article page blocks the browser
(`docs/plans/53-athletic-weekly-fetch.md`). The fetch only saves the raw file, and the
nightly imports it with `Scripts/parse_athletic.py`, which refuses a slate whose stat
columns changed (`docs/plans/55-athletic-fetch-parse-split.md`).

**TOMCAT**, our own model, was the sixth from 2026-08-17 until **2026-09-07, when it was
withdrawn from the season-long blend.** It projects every position through three
backends — a usage arm for QB/RB/WR/TE, a defence arm for D/ST, a kicking arm for K —
and it was not removed for being uninformative: it beats the naive draft heuristic out
of sample at every position and is the most independent source ever registered here. It
was removed on a **level** error. Its projected league runs the ball **384 times per
team against a realised 450–465**, so every runner carried roughly a 10% haircut that
had nothing to do with the player, and nothing in the pipeline corrected it — the team
accounting identities are all passing↔receiving and there is no rushing pair. The full
argument, and what it costs, is `docs/plans/43-tomcat-out-of-season-blend.md`.

The model still runs and its `USG_` stat lines are still written to the board,
unweighted and unpriced, so it can keep being measured and the decision is one line to
reverse. Nothing about that withdrawal touches the weekly path: TOMCAT has never had a
weekly head, and the weekly blend's fifth vote is The Athletic's rather than the
model's.

**TOMCAT** is **T**ouches · **O**pportunity · **M**arket · **C**ontext ·
**A**vailability · **T**iers — its six feature families. The columns it writes are
still prefixed `USG_`; `Scripts/usage/__init__.py` says why the prefix did not move
with the name.

Each source is reduced to a **stat line**, never to points. The stat lines are blended,
and only then scored through each league's own rules. That ordering is what lets one
pipeline serve eight leagues with different scoring.

The weighting rule is **one equal vote per source that has an opinion**. Every source
carries the same nominal weight, a source with no real line for a player is flagged and
drops out, and the survivors renormalise — so four real sources weight 0.25 each, three
weight 0.333, two weight 0.5. Weights live in `WEIGHTS` in
`Scripts/projection_utils.py`, where **a source at 0.0 is dormant and a source that is
absent has been withdrawn** — TOMCAT is absent.

**A source that cannot be right is withdrawn before the vote.** Equal votes have one
failure mode: when four sources correctly abstain on a player nobody can start, the
fifth becomes 100% of the projection. Jayden Higgins went on injured reserve for the
season, ESPN priced him at 0.0, FantasyPros and Pinnacle dropped him and TOMCAT (then
still voting) was withdrawn — and he still read 36.3 points, because BetOnline was still
posting a 575-yard
season prop and a book does not take its market down. So three gates in
`_withdraw_sources_on_availability` pull every non-ESPN source where the player is out
for the season, or ESPN prices him at zero and he is out, or ESPN prices him at zero and
only one source still had a line. Two sources agreeing against an ESPN zero are left
alone — that is a disagreement, and a board that cannot disagree with ESPN is not worth
building. The board's **Withdrawn** column says which gate fired.

**Full detail, with current coverage figures and the board's column map:
[`docs/projection_pipeline.html`](docs/projection_pipeline.html)** — open it in a
browser, no build step. This paragraph is the summary; that document is the reference,
and it is kept current.

---

## Weekly run

See [docs/SEASON_ROLLOVER.md](docs/SEASON_ROLLOVER.md) for the full runbook.

```bash
Rscript R/GetNFL.R                     # refresh schedule + stats
python -m Scripts.scrape_FP            # FantasyPros
python -m Scripts.books.engine         # Bet105 weekly props, from the sportsbook engine
python -m Scripts.scrape_espn_injuries # injury report + a dated snapshot
python -m Scripts.refresh --all        # build the store, once
python populateGoogleSheet.py          # render it to Sheets
```

There is no weekly injury step. `Scripts.injury.review` and
`config/injuries/<season>.yaml` feed only the draft board, which stops rebuilding once
every league is frozen, and the weekly sources price a known absence themselves. It is
a pre-draft job; the runbook has the decision rule.

`refresh` must come first: `populateGoogleSheet.py` reads the store rather than
ESPN, so the two outputs cannot disagree.

**Knights FFL also gets a punishment log.** `Zero_Starters` lists every start from
week 2 on that finished at zero or less, as long as the game mattered: every
regular-season week, then only teams with a game in the playoff bracket or the Sacko
(a playoff or Sacko bye does not count). `Zero_Starters_Owners` totals them with
an `OPEN` count. `COMPLETE` on the log is typed into the Sheet by hand: each publish
reads the tab first and puts every mark back on its row (by week, owner and player),
and stops before clearing anything if that read fails. Open rows are yellow for the
latest week and red for older ones, as conditional formatting, so a `YES` clears its
row straight away. See `Scripts/zero_starters.py`.

**Four jobs run themselves, so they are not in that list.** `run_daily_refresh.sh` at
06:00 pulls the season's projection sources and rebuilds the boards;
`run_odds_refresh_nfl.sh` at 07:00 pulls NFL sportsbook game lines into `Data/Odds/`
and stores only what moved, so line history accumulates for free;
`ops/espn_ffl_live.sh` every ten minutes keeps the week's **actual** scores current;
and `ops/espn_ffl_reblend.sh` every 30 minutes from 08:05 to 23:35 re-blends the
current week's **projections** from the sportsbook engine and ESPN, publishing only
leagues where something moved ([plan 56](docs/plans/56-intraday-reblend.md)).
The nightly also republishes the **Knights FFL** Sheet, so the punishment log picks up
each finished week by the next morning; every other league's Sheet is still published
by hand.

That last one is why the app stops showing a projection for a game that has been
played. The store carries `LIVE_Points` — the blend before kickoff, ESPN's own total
once a game is final, and the two blended by the game clock in between — and every
weekly surface reads it. Ten minutes is affordable because the job asks first:
`python -m Scripts.game_state --if-live` exits 0 only while a game is in progress or
within six hours of a kickoff, so most of the week it is one HTTP request and nothing
else. See [docs/plans/48-live-scoring.md](docs/plans/48-live-scoring.md).

```bash
python -m Scripts.game_state                    # the week's board; the one-command check
python -m Scripts.refresh --all --what live      # patch the actuals by hand
python -m Scripts.refresh --all --what reblend   # re-blend this week's projections by hand
python -m Scripts.lab.accuracy --season 2026 --week 1   # how each source did, finished games only
```

`python -m Scripts.refresh_status` reports both, plus every projection source by name
and how old it is. That last part exists because it did not before: both books once
sat **thirteen days stale** on a live draft board while this reported everything
healthy — truthfully, in its own terms, since the nightly it watched was fine and
simply never ran them. A source is only as visible as something that names it.

`python -m Scripts.name_audit` answers the neighbouring question: a source that is
fresh, present, and joined to *nobody*. Every source is matched to ESPN by name, and
a name that fails to match does not fail loudly — the player abstains, the blend
renormalises, and the number still looks complete. The audit classifies each miss so
the handful that are spelling differences separate from the hundreds that are simply
players outside the league. It exits non-zero when anything needs a fix, reads only
the built stores, and needs no ESPN connection. Run it after a source's first scrape
of the season and whenever a book's file changes shape.

**Why both outputs exist.** The app is a service — fast, rich, and alive only
while your laptop is. The Sheet is a published artifact: readable from a phone,
away from home, with the laptop shut. That is a real capability the app cannot
have, and five of the eight published leagues belong to other owners for whom the
Sheet is their only access. See
[plan 14](docs/plans/14-thin-google-sheets.md).

## Leagues

Eight leagues across four owners, ranging from 6 to 16 teams, including one IDP
league (GOP Degenerates) and one superflex (Jeffs_League).
Configured in `config.yaml`; see `display_name` for the key used throughout the
pipeline, which must match the Google Sheet name exactly. Six are published to
Google Sheets and four are the app viewer's own — the three counts differ on purpose,
and `populateGoogleSheet.py` and `app/auth.py` are where the other two live.

Two others have been **disconnected and then purged**:

| League | Disconnected | Out of `DEFAULT_VIEWER` | Sheet cohorts | Data purged |
|---|---|---|---|---|
| `Weenieless_Wanderers` | 2026-09-09 | yes, it was in it | `all` | 2026-09-16 |
| `Big_Red_Fantasy_Football` | 2026-09-15 | not needed, never in it | `all`, `cooleen` | 2026-09-16 |

Both came out of `config.yaml` and off their Google Sheet cohorts, and their parquet was
at first deliberately left in S3 on the reasoning that kept data you cannot read is data
you cannot check. **That turned out to be the expensive choice, and for a reason nothing
about the league list would have shown you.** `Scripts.sync` fanned out over *store
prefixes* rather than the config, so both leagues went on being published every night —
and went on minting a dated board snapshot from a board nothing rebuilt. Seven of
Weenieless's snapshots are byte-identical copies of 2026-09-09's. Between them they held
**2,583 object versions and 1.26 GB**.

So the store *is* the third edit, and `Scripts.sync._league_seasons` now filters the
prefix scan against `config.yaml` so a fourth league cannot repeat it. Reads are
deliberately still a scan: `app/auth.py` scopes the app by filtering one, and
`--verify` has to see everything on disk to do its job.

**What survives is their `archive/g2/` parquet**, with every version, exempt from the
purge and from every lifecycle rule. It is the pre-season counterfactual behind the
published fit in `Scripts/lab/results.json` and cannot be rebuilt at any price.
Existing Sheet tabs stop being refreshed but are not deleted.

Big Red was disconnected while **playing**: it has a real week 1 in the store, 10 owners
and 2105 live points. What it does not have is a week 2 — ESPN reports it at
`scoringPeriodId: 0` with `isActive: false` and a last waiver run of 2026-03-25, so the
nightly was rebuilding a store that could not advance. `Scripts/fetch_utils.py` floors
that 0 to 1, which is the only reason it ever read as "week 1" rather than as nothing.
Removing `cooleen` matters more than removing a cohort usually does: it was Robert
Cooleen's only league, so that Sheet now has no owner cohort at all.
