# CLAUDE.md — pannadata

Data repository for the pannaverse ecosystem. Stores cached match data managed via GitHub Releases (not git-tracked).

## Data Sources

| Source | Scraper | Environment | Schedule | Release Tag |
|--------|---------|-------------|----------|-------------|
| **Opta** ⭐ | Python (`scripts/opta/`) | GitHub Actions | 5 AM UTC daily (tiers 1-2; Mondays every tier) | `opta-latest` |

As of 2026-04-18 the project consolidated on Opta. The retired Understat/FBref scrapers and their
disabled workflows were removed from the repo 2026-07-14 (git history is the archive); their last
published data remains on the `understat-latest` / `fbref-latest` releases. Build new features
against Opta only.

## Directory Structure

`ls data/opta/` shows the current layout — it is not listed here, because the
listing that used to sit in this file had already fallen two directories behind
what is on disk. What `ls` does **not** tell you, and you need:

- **`events/` vs `match_events/` are not the same thing.** `events/` holds
  goal/sub/card events with `event_type` set and is what defines **splint
  boundaries**. `match_events/` holds ALL raw events with `type_id` — used for
  SPADL conversion *and* for the `type_id == 30` period-end markers that panna's
  `extract_period_end_times()` consumes.
- **`models/` is a legacy copy.** The canonical source is the `pannamodels`
  package.
- Local `data/fbref/` and `data/understat/` trees may linger from old downloads
  — retired, safe to delete.

**Data is NOT in git** — the `data/` directory is gitignored. All data is stored in GitHub Releases and downloaded via `panna::pb_download_opta()`.

## Scripts

### Scraping

```bash
# Opta (Python — usually runs via GHA)
cd scripts/opta && pip install -r requirements.txt
python scrape_opta.py
```

Understat/FBref scrapers were removed 2026-07-14 (retired 2026-04-18; recover from git history if ever needed).

### Blog Data

```r
# Build blog data (triggered by panna predictions pipeline via repository_dispatch)
source("scripts/build_blog_data.R")     # Ratings parquet from xRAPM + SPM
source("scripts/build_player_meta.R")   # Player details (player-details.parquet)
source("scripts/build_shot_data.R")     # Shot data for visualizations
source("scripts/build_chains_ci.R")     # Possession chains with EPV equity
```

**Blog deliverables on R2** (`inthegame-data/football/`):

| File | Source | Purpose |
|------|--------|---------|
| `ratings.parquet` | `build_blog_data.R` | Seasonal player ratings. `team`/`league`: from `squads.parquet` when the player is in it, else his latest domestic league appearance if within 180 days, else last season's value; club names are the newest Opta name per team_id (`scripts/current_club.R`, pannadata#234). `panna_returning`: Panna keeping (1 - 0.25 x rust) of the lead over replacement, rust from club matches missed (S-curve centred at 4; an unused-sub game counts 0.75) draining over 1,800 minutes back, no cliffs; `returning` = tag when that discount is 20%+; `days_out` / `club_matches_missed` describe the absence; team page only (`scripts/returning.R`, a port of panna's `returner_rust()`; panna#497). `in_club_squad`: in a current club squads feed; `squads_last3`: of that club's last 3 matches (all competitions), how many had him in the match-day squad, started or bench (NA if not in a squad, or if the club has fewer than 3 matches in the lineup feed; the build logs how many such clubs; pannadata#232, #240). Injured versus dropped is not knowable from this data |
| `ratings-by-season.parquet` | `build_blog_data.R` via `build_ratings_by_season()` (`scripts/ratings_by_season.R`, pannadata#135) | `xrapm`/`xrapm_offense`/`xrapm_defense`/`spm_overall`/`total_minutes` for EVERY fitted season (`season_end_year`, `player_id`, `player_name`), one row per player-season, so the blog's season selector can show the rating a player had then. Sibling of `ratings.parquet`, which stays latest-season only. Filtering to `max(season_end_year)` reproduces `ratings.parquet`'s active rows on these columns (the build checks this and drops the file with a warning if not). No `panna` (career trait), EPR/PSR or game-log columns. `max(season_end_year)` is the latest **fitted** season, early in a campaign still the previous one. Written by a failure-soft step: absence means the step warned |
| `player-details.parquet` | `build_player_meta.R` | Player bio (id, name, team, league, position), from each player's own latest season of the newest two; `season` + `is_previous_season` say which. No blog page reads it as of 2026-10-14 (ratings get team/league from `player_metadata.parquet`) |
| `game-logs.parquet` | panna step 10b → `blog-latest` pass-through | Per-match EPV+WPA+PSV value metrics (current-season alias, fast default). Row-grouped in 20,000-row groups sorted by `match_id` (pannadata#224), so a `match_id` read (football/match-chains) can skip groups; the per-season files stay league-sorted |
| `game-logs-<season>.parquet` | panna step 10b per-season → `blog-latest` pass-through | Historical per-season value metrics, fetched on-demand by the blog Value tab (kept per-season, ~6MB each — never concatenated); `scripts/by_player.R` rewrites each in place sorted by `league` in 20,000-row groups (pannadata#153) so the WC page reads one group, not the whole file |
| `chains-{CODE}.parquet` | `build_chains_ci.R` + equity join | Possession chains with per-action EPV equity. Carries `type_id` and `type_name` (Opta event name from `OPTA_EVENT_TYPE_NAMES` in `scripts/chain_seasons.R`; ids not in that table read `Type <id>`; table written from Opta's F24 list, not from a file in this repo, so spot-check names against panna's `OPTA_REFERENCE.md`; pannadata#229). Shot rows (`is_shot`) carry `xg` and `xgot` from `opta_shot_events.parquet` by exact `(match_id, event_id)` (`join_shot_xg()` in `scripts/chain_seasons.R`, inthegame-blog#336), rounded to 3 dp like `match-shots.parquet`, so a team's chains xG equals its match-shots xG (measured 27 Nov 2026 on chains-WC: 27,093 of 27,093 shot rows found, 1,798 team-matches identical). NA off shot rows, and NA on own goals and thin-feed shots (none has xG); penalties and shootout kicks are kept, the blog decides what to count. A file under 95% shot rows found (`SHOT_XG_MIN_FRAC`), or with every xG NA, is skipped and recorded (run goes red); a missing shot table ships chains without the columns and turns the run red |
| `chains-{CODE}-<YYYY>-<YY>.parquet` | `build_chains_ci.R`, additive (pannadata#229) | Past-season chains for the newest `CHAINS_SEASON_FILES` (3) seasons of each club comp, e.g. `chains-ENG-2025-26.parquet`, for the blog's Play Finder. Each season is numbered on its own (`chain_number` restarts at 1; the main file's numbering is unchanged); the newest season repeats the main file. **`epv_credit` is NA in these files** (`action_equity.parquet` is the current-season alias). Match order, not row-grouped. A file under the 80% equity/WPA coverage floor is skipped and recorded (run goes red), the main file is unaffected. Not built for World_Cup (it has the `chains-WC-<year>` shards). Roughly 3x the chains-step work per comp; set `CHAINS_SEASON_FILES <- 1L` if runtime hurts |
| `shots.parquet` | `build_shot_data.R` | Shots for the 7 tracked leagues, newest 5 seasons. Has `player_id` (first column; names collide: "E. Haaland" vs "M. Haaland"; pannadata#229), sorted by `player_id` in 10,000-row groups (was by `player_name`, #153). String statistics are not pruned by the blog reader yet |
| `chains-WC-<year>.parquet` | `build_chains_ci.R`, additive | Per-tournament shard of chains-WC (pannadata#109 — the WC monolith spans all 16 backfilled tournaments 1966-2026, 32MB/1.5M rows, crashed mobile browsers; shards measured ~1.2-4MB each and the monolith is still shipped unchanged for back-compat) |
| `predictions.parquet` | panna step 10 → `blog-latest` pass-through | Match predictions |
| `keeper-style.parquet` | panna skills step 01c, registered by predictions step 10e → `blog-latest` pass-through (panna#452) | Keeper club style + in-season shift per `team_id` x `season_end_year` x `stat` x `after_date`, for the site's live keeper PSV: `<stat>_kadj = raw - club_style - shift` from the row with the latest `after_date` before the match (first row per club-season is 1900-01-01, shift 0); no row = keep raw |
| `match-stats-{CODE}.parquet` | `rebuild_match_stats.R` (per-league, incl. `match-stats-WC.parquet`; BEL/MEX/SAU come from `MATCH_STATS_EXTRA_COMP_TO_CODE` in `league_config.R`, not `BLOG_COMP_TO_CODE`, pannadata#190) | Per-match team/player box stats for blog match pages. Club shards drop thin seasons (pannadata#136): a season under half the competition's median match count is cut unless it is the newest, because Opta's pre-2015-16 coverage is a handful of matches per season (`drop_thin_seasons()` in `league_config.R`). Tournament shards (WC/EURO/Copa_America/AFCON) are not filtered. Last three columns `xg`, `npxg`, `xa` (per player per match, 3 dp; pannadata#134) are joined from `opta_xmetrics_bymatch.parquet` on (match_id, player_id): panna's own shot model, never Opta's xG (September vintage until panna#466). NA, not 0, where that table has no row (no xMetrics for the match). The script stops if the file is missing or the join changes the row count; measured 30 Nov on ENG: 121,583 rows unchanged, xg on 99.8-100% of rows each season |
| `match-stats-{CODE}-by-player.parquet`, `game-logs-by-player.parquet` | `scripts/by_player.R` (pannadata#164) | Same rows as the originals sorted by `player_id`, in row groups of up to 5,000 rows that never split a player, so /football/player reads one group. Min/max statistics on the key column only, and the writer stops if a footer passes 900 KB (the strip step would otherwise re-chunk the file). The originals keep their order (/football/match reads them by match). **`sync-game-logs-r2.yml` does not rebuild `game-logs-by-player`**, so after a fast-path sync it lags `game-logs` until the next full build |
| `match-stats-{CODE}-by-team.parquet` | `scripts/by_player.R` (pannadata#164) | Sorted by club (`for_team` = `team_name`), both teams' rows of every match that club played, 2x the original's rows, for /football/team. Small clubs share a row group but no club is split (one group per club gave UEL a 1.5 MB footer) |
| `match-stats-by-player.parquet`, `game-logs-all-by-player-part-NNN.parquet` + `game-logs-all-by-player-index.json` | `scripts/by_player.R` `build_all_by_player()` (pannadata#193) | Files over **every league and season**, for a player search that covers every league a player has played in (the game finder otherwise reads all 20 `match-stats-<code>` shards, or one `game-logs-<season>-by-league` per season). `match-stats-by-player`: all 20 shards incl. WC/EURO/Copa_America/AFCON, `league` kept, shard columns plus `opponent` (`add_opponent()`: the other club in the match from every shard, NA unless the match has exactly two clubs; 0 NA of 1,669,332 on 2026-11-07; a one-player read cannot work it out from the other side's players) (measured 2026-11-06: 1,669,332 rows, 283 groups of ~6,000, 764 KB footer, 75 MB). `game-logs-all-by-player`: every `game-logs-<season>.parquet` (not the `game-logs.parquet` alias), union of the seasons' columns with NA where a season lacks one (2,429,073 rows). One file was 387 MB and `wrangler r2 object put` refuses over 300 MiB, so it is **split by `player_id` range into numbered parts** (no player in two parts; measured 3 parts of ~129 MB, 55 groups of ~15,000, 267 KB footer each) and `game-logs-all-by-player-index.json` lists each part's `file`, `first_player_id`, `last_player_id` so the blog opens one part. The R step **stops with an error if any file reaches 250 MB** (`ALL_BY_PLAYER_MAX_BYTES`; it first retries the split with more parts), and drops the file set with a warning if a column has different types across seasons, a shard lacks `league`/`player_id`/`match_date`/`match_id`, or **any expected source is missing** (`ALL_BY_PLAYER_MATCH_STATS` = the gate's `HARD_MATCH_STATS` codes, `ALL_BY_PLAYER_GAME_LOGS` = every `game_logs_<season>` on `blog-latest`, both set by the workflows; unset = no check), so a failed shard never ships a smaller file as "every league". That step is `continue-on-error`, so **the run goes red from the gates instead**: `match-stats-by-player.parquet` and the index are in build-blog-data's hard tier, and sync-game-logs-r2 has its own last step. R2 keeps the last complete set when they are skipped. Sorted by `player_id`, `match_date`, `match_id`; groups never split a player; `player_id` min/max statistics only. Group size comes from `write_parquet_by_player_fit()`, which writes each try to a temp path, retries with 1.5x larger groups until the footer is under 900 KB, and renames the one that fits (so a failed run leaves nothing at the final path). Named `-all-` because `game-logs-by-player.parquet` above is the current-season file /football/player already reads. `sync-game-logs-r2.yml` has no match-stats, so it writes only the game-logs parts and index. The index JSON is not matched by the workflows' `blog/*.parquet` / `blog/game-logs*.parquet` upload globs, so each workflow uploads it on its own line, after the parts. Parts left from an earlier run that the new index does not name stay on R2, unread. Peak memory ~5 GB |
| `ng-breakdown-<season>-by-league.parquet` | `scripts/by_player.R` `build_ng_breakdown_by_league_copies()` (pannadata#230) | Same rows and columns as `ng-breakdown-<season>.parquet` (panna 10b, renamed from `ng_breakdown_*` at download) sorted by `league`, one row group per league, `league` statistics only, for the Player Stats "EPV by play type" view (it filters one league; the original is 1-3 groups in no league order). Measured 2026-11-27 on 2025-26: 2,447,412 rows, 22 groups, 23.6 MB, 6.5 s; ENG 135,221 rows. Additive, fail-soft per season (warning, no copy, page falls back). Uploaded by the `blog/*.parquet` glob. `sync-game-logs-r2.yml` downloads no ng files, so makes none |
| `match-stats-players.parquet` | `scripts/by_player.R` `player_list_from_match_stats()`, written with `match-stats-by-player` from the same rows (either failing drops both) | One row per player in `match-stats-by-player`, for the blog Game Finder's "Every league" player box: `player_id`, `player_name`, `team_name`, `league` (from the latest **club** game; a World Cup / EURO / Copa / AFCON game only when the player has no club game), `first_season`, `last_season` (integer start years: a tournament season string like `2026 Canada-Mexico-USA` does not sort as text), `games`. Sorted by name. Measured 2026-11-07 on the live file: 38,428 players, 1.67 MB, games sum to all 1,669,332 rows. Exists because the site's search index lists rated players only (19,985) and the names in the 75 MB file are 1.67M rows in a browser. In build-blog-data's hard tier |
| `player-index.parquet` | `build_blog_data.R` via `write_player_index()`, rewritten by `scripts/by_player.R` | `player_id`, `player_name`, `league` for every row of `ratings.parquet` (same run, checked equal), sorted by `player_id` in 500-row groups so the player page learns name and league without reading ratings. `by_player.R` (after the skills download) rewrites it with `primary_position` from `player-skills.parquet` (NA for a rated player with no skills row; pannadata#182) so the page needs no skills read for its name→position map; if that fails the file stays without the column |
| `player-skills-pct.parquet` | `scripts/by_player.R` (pannadata#182) | `player-skills.parquet` (latest season) in long format: `player_id, player_name, stat, value, pct_all, pct_pos` (percentiles as ints) for every numeric stat column, discovered by type so new columns flow through. Same pool rule as the page: pool = non-null values of the column (all players for `pct_all`, same `primary_position` for `pct_pos`), `pct = round(100 * count(v <= x) / n)` rounding half **up** like JS `Math.round`, 50 when n = 1. Null values get no row. Sorted by `player_id` (then `stat`) in ~5,000-row groups that never split a player, so /football/player reads one group instead of the 6.5 MB skills file |
| `wc2026_*.parquet` | panna steps 11+12 → `blog-latest` pass-through | WC 2026 sim outputs: `predictions`, `simulation`, `groups`, `team_strength`, `squads`, `knockout_probs` |
| `wc_history_predictions.parquet` | panna step 12 → `blog-latest` pass-through | Every World Cup's match predictions (2014/2018/2022/2026) with a `season` column, for as-at replay of past tournaments. Separate from `wc2026_predictions` on purpose — the blog's live sim consumes that file wholesale and must see 2026 alone. **The WC download loop in `build-blog-data.yml` is an exhaustive name list, not a glob**: a new WC export added upstream but not to that list reaches `blog-latest` and stops, never landing in `blog/` and so never reaching R2 — a build that goes green and ships nothing. |

## GitHub Actions

| Workflow | Trigger | Purpose |
|----------|---------|---------|
| `daily-opta-scrape.yml` | 5 AM UTC / `workflow_dispatch` | Python Opta scraper + consolidate + coverage check → `opta-latest` release. Dispatch supports `leagues` (space-separated, underscored), `seasons`, `recent`, `tier`, `force_rescrape`, `include_future` (honour a not-yet-started season given via `seasons` — pre-season fixture pulls; the cron/`recent` paths always filter future seasons). Coverage check scopes to dispatched leagues. |
| `build-blog-data.yml` | `repository_dispatch` (`predictions-complete`) / manual dispatch | Build blog data + run `build_player_positions.R` → Cloudflare R2. **A manual dispatch from any branch uploads to live R2** unless `-f dry_run=true`, which builds and runs every gate but skips the R2 upload step (the only external write) and lists the would-be files with sizes in the run summary. Test a dev change with `gh workflow run build-blog-data.yml --ref dev -f dry_run=true` |
| `rebuild-events.yml` | Manual dispatch only | Backfill short `events_consolidated` per comp via `rebuild_events.py` (see Gotchas — this, not `force_rescrape`, is the fix for stale events) |
| `football-player-meta.yml` | Mondays 5 AM UTC / manual | Player bios (age, nationality) + face-cropped webp headshots (2 variants) → R2. Resumable: HEAD-checks R2 and only fetches new players. To re-crop all, run `node scripts/build-football-headshots.mjs --reprocess` locally — the dispatch has no inputs and never passes that flag |
| `build-tournament-timing.yml` | Manual dispatch only | Rebuild `tournament-events-timing.parquet` (WC/Euros/AFCON/Copa America/Asian Cup/Gold Cup/Club World Cup) → `blog-latest`. Deliberately manual, not cron — tournaments are bursty and a scheduled run would be almost all no-ops; run it once after a tournament finishes |
| `sync-game-logs-r2.yml` | Manual dispatch only | Fast path: copies `game-logs*.parquet` from `blog-latest` straight to R2 (~2-3 min) without the full `build-blog-data.yml` rebuild (~50 min). Use after uploading fresh game-logs from panna step 10b when nothing else (ratings/chains/predictions/shots/sims) changed |
| `python-tests.yml` | Push/PR touching `scripts/opta/**` | pytest over the Opta scraper unit tests |
| `versebus-tests.yml` | Push/PR touching `scripts/versebus.sh` or its test/consumer workflows | Bash tests for the versebus mirror (`scripts/tests/test_versebus.sh`) |

## Data Bus Pattern

GitHub Releases serve as the data bus between repos:

```
pannadata scraper → GitHub Releases (opta-latest)
    ↓
panna::pb_download_opta() syncs from the release
    ↓
panna pipelines process → upload to predictions-latest, blog-latest
    ↓
pannadata build-blog-data.yml → Cloudflare R2 (inthegame-data bucket)
    ↓
inthegame-blog reads from R2
```

## Key Files

- `DATA_DICTIONARY.md` — Column definitions for all data sources
- `BLOG_DATA_SETUP.md` — Blog delivery chain (R2 bucket setup)
- `scripts/opta/all_competitions.json` — Opta competition config
- `scripts/opta/opta_entitlement_catalog.csv` — **every competition + season our Opta outlet can actually fetch** (2,232 comps / 25,356 comp-seasons), one row per (competition, season) with `competition_id`, `season_id`, dates, and `our_key` (our short code if scraped). Regenerate with `python scripts/opta/build_entitlement_catalog.py` (no API key needed — uses the outlet token). Use this to look up correct Opta competition/season IDs before adding a league. NOTE: the IDs in `opta_scraper.py::COMPETITIONS` for MLS/Liga_MX/Argentine_Liga_Profesional/Saudi_League were wrong/stale (404'd) until 2026-06-05 — always validate a new comp's ID against this catalog, not by guessing.
- `league_strength.csv` — **consolidated league-strength reference** (committed; also on `opta-latest` as `league_strength.{parquet,csv}`). One row per league with **two independent strength metrics** (since 2026-06-11): `offset_tot` = club EPV offset vs UCL group stage ("how hard is it to produce there"; higher = stronger, 0 = UCL; EPV-rated leagues only, NA elsewhere) and `xrapm_mean`/`xrapm_rank` = minutes-weighted mean player xRAPM, latest season, 450+ min ("how good are the players"; covers every rated league incl. MLS/Liga_MX/Argentina/Saudi). Plus `confederation` + Elo prior. Built by `panna/debug/build_league_strength.R`. The metrics deliberately disagree in places (Championship: #4 club league by offset — `strength_rank` 7 incl. EURO/WC/UCL — but #14 by player quality). Small-n offsets (SCO, ENG2, and especially MLS at n_obs=5) are noisy — treat as soft; BEL/AUS have rows with NA offsets, TUN/CAF have no rows at all.
- `scripts/opta/README.md` — Opta scraper documentation

## Gotchas

**TL;DR fix matrix** (symptom → fix; details below): stale/short `events_consolidated` → `rebuild-events.yml` (NOT `force_rescrape`); scrape returns `Found 0 total, 0 new` → missing `TOURNAMENT_DATE_EXCEPTIONS` entry (NOT "Opta gap"); cron daily-opta-scrape red on non-blog leagues → backlog backfill via `rebuild-events.yml` / daily heal pass; "corrupt" chains equity → metric-mismatch, not a join bug (don't diff `epv_credit`); a player showing at their OLD club on the blog despite a real transfer → check `daily-opta-scrape.yml`'s "Build current club squads" step logs for `GUARD FAILURES` / "Refusing to write", not just Opta feed lag.

- **`build_squads.py`'s ambiguous-transfer guard used to freeze the WHOLE `squads.parquet` file, not just the ambiguous player** (fixed 2026-09-11). Now it drops just the ambiguous player(s) — they fall back to stale team data via `ratings.parquet`'s existing "uncovered league" contract — and writes everyone else. If `squads.parquet`'s `build_id` looks stale, check the run log for `GUARD FAILURES` before assuming a scrape outage. Full incident (the 12+ day freeze during a transfer window): `pannaverse/docs/reference/claude-md-detail-pannadata.md`.

- **FBref match IDs are opaque** — 8-char hex IDs (e.g., `74125d47`) cannot be guessed. Look up from `data/fbref/metadata/` or fbref.com.
- **Opta scraper is Python**, everything else is R — check Python deps separately.
- **`build_blog_data.R` smart join** — auto-detects `player_id` vs `player_name` for joins. Step 10 of panna predictions now exports `player_id`.
- **`build_player_meta.R` must include `player_name`** in output for blog data join to work (even when using `player_id` as primary key).
- **`build_player_meta.R` smart path** — reads from `source/opta_lineups.parquet` (CI) or `data/opta/opta_lineups.parquet` (local). Outputs `blog/player-details.parquet`.
- **EPV-credit join in chains** — `build_chains_ci.R` left-joins `source/action_equity.parquet` (from panna step 10c) onto chains by `match_id + event_id`, producing the **`epv_credit`** column. ~84% match rate (SPADL merges duels, drops non-gameplay). `epv_credit` is per-action **player credit** (`player_credit` ≈ `epv_delta`) — **sum it, never diff it**, and don't correlate it against `calculate_action_epv()$epv` (state vs delta is ~0 by construction; that mistake produced a false "corrupt join" alarm 2026-06-02, see `pannaverse/docs/incidents/CHAINS-EQUITY-BUG-2026-06-02.md`). **Renamed from `equity` → `epv_credit` 2026-06-03** to end the collision with the worker's `equity` = EPV *state*; the file name (`action_equity.parquet`) is unchanged, `build_chains_ci.R` reads `epv_credit ?? equity` from the source during the transition, and the blog reads `epv_credit ?? equity` from the chains. The join is now guarded: if either join inflates row count or matches < `MIN_JOIN_MATCH_FRAC` (0.80) of chain actions **in covered matches** (matches present in the lookup — uncovered seasons/comps are excluded from the floor), that comp is skipped (its prior parquet left intact) and recorded; healthy comps still build and the run **fails at the end** with the offender list (so one drifted comp doesn't block the others, but CI still goes red). A separate case — 0 overlap with the lookup — `warning()`s loudly (it ships an all-NA column) rather than failing, since it's legitimate for a comp outside the current-season alias.
- **TOURNAMENT_DATE_EXCEPTIONS is load-bearing** (`scripts/opta/scrape_opta.py`) — when a scrape dispatch returns `Found 0 total, 0 played, 0 new`, the FIRST hypothesis should be a missing date exception, not "Opta gap". Two common patterns trip the default Aug–Jul windowing:
  - **COVID-delayed tournaments** played outside their nominal year (EURO 2020 → 2021, AFCON 2021 Cameroon → Jan-Feb 2022, AFC Asian Cup 2023 Qatar → Jan-Feb 2024)
  - **Shared season names** between a main tournament and its qualifiers (e.g. `"2022 Qatar"` is used for WC 2022 itself AND for CONMEBOL/CAF/AFC WC qualifier cycles that played 2019–2022; the narrow Nov-Dec 2022 window catches main but misses all qualifiers)
  Fix is to add a `(start, end)` tuple to `TOURNAMENT_DATE_EXCEPTIONS` covering the actual play window for both senses. Pre-fix, AFC WC Qualifiers 2014 Brazil returned 12 matches; post-fix it returned 148.
- **`check_events_coverage.py` is layer-2 defense for the data bus** (`scripts/opta/`, runs in `daily-opta-scrape.yml` AFTER consolidate, BEFORE upload). Verifies every (competition, season) pair in `opta_player_stats.parquet` is also represented in `events_consolidated/events_<comp>.parquet`. Filed because Championship 265/557 silently shipped to opta-latest 2026-05-29 and downstream blog Value tab capped at GP=33. Exits 1 with an error annotation listing offenders when any league has gap > `EVENTS_COVERAGE_GAP_THRESHOLD` (default 20; settable via repo var). Threshold accepts `"Inf"` (case-insensitive) for warn-only mode. **`--leagues` scopes enforcement** to a space-separated list — workflow passes `${{ inputs.leagues }}` so `workflow_dispatch` runs only fail on their targeted leagues, not unrelated stale-coverage gaps elsewhere in opta-latest. Cron-mode (empty inputs.leagues) keeps full-catalog enforcement.
- **A stale-events backlog across non-Big5 leagues fails the cron-mode coverage check** until backfilled (see `rebuild_events.py` below) — daily Opta scrape reports `failure` for runs without an `inputs.leagues` scope until then, but this **doesn't block targeted dispatches**. **The fix is `rebuild-events.yml`, not `force_rescrape`** — dispatch it per-comp against the offenders from `check_events_coverage.py`. Point-in-time snapshot (~40 leagues, as of 2026-05-29) and a newer, different 2026-09-22 events-coverage gap: `pannaverse/docs/reference/claude-md-detail-pannadata.md`.
- **Backfilling events for a competition or onboarding a new one** — `rebuild_events.py` (per-comp backfill of stale/short `events_consolidated`, dispatched via `rebuild-events.yml`) and `discover_seasons.py` + `merge_discovered_seasons.py` (find and register a new competition's season IDs) are rare, manual, multi-step runbooks — see the `rebuild-opta-events` skill for the full sequence, exact commands/flags, and gotchas.
- **Event-less registry: `event_less_match_ids.parquet` (on `opta-latest`)** — some matches have player_stats but NO Opta event feed (cup qualifier rounds — e.g. 22 UEL, 45 UECL for 2025-2026). These can NEVER be backfilled, so `rebuild_events.py` records each empty-response match_id into this registry (cols: `match_id, competition, season, reason, detected_at`; deduped on match_id) and — crucially — treats empty-response as a DATA FACT, not a failure: `matches_failed` now counts only real API/parse errors, so a comp that is *entirely* event-less still exits 0 and its consolidate+upload (incl. the registry) runs. Both coverage gates subtract this registry from the expected-events denominator so those matches don't trip an unsatisfiable gate: panna's `check_events_coverage()` (see panna/CLAUDE.md) AND the daily cron's layer-2 `check_events_coverage.py` (via `--eventless-registry data/opta/event_less_match_ids.parquet`, downloaded + passed in `daily-opta-scrape.yml`). First registry seeded 2026-06-03 from the UEL/UECL rebuild logs (then UCL added by its rebuild).
- **Daily scrape self-heals stranded events** (`scrape_opta.py::heal_unavailable_events`, Phase-2, 2026-06-03) — root cause: `event_unavailable=True` (set at `scrape_opta.py` for any match >7 days old that fails to yield complete events) permanently skips a match, and `reconcile_events_with_manifest()` only revisits `has_match_events=True` entries — so a TRANSIENT failure (events DO exist, e.g. the 292 Championship matches) strands forever. After the normal scrape, the heal pass re-attempts up to `--heal-cap` (default **200/run**) `event_unavailable` matches for `--heal-season` (default `2025-2026`) that the registry hasn't confirmed: events found → heal (append per-(comp,season) parquets + flip manifest flags); still empty → record to the registry. **Scoped to one season on purpose** — the manifest holds ~105k genuinely-event-less HISTORICAL matches (10k+/season back to 2010) whose blind re-confirmation would waste ~500 days of API budget for zero blog value. Best-effort (wrapped; never fails the scrape), skipped on `--force`/fixtures-only. Validate selection with `--heal-dry-run` (0 API calls). This is what converges the ~37-league non-blog cron backlog to green over ~weeks without manual `rebuild-events.yml` dispatches (which remain the way to backfill a specific comp on demand or an OLD season the heal pass doesn't target).
- **`force_rescrape=true` bypasses the workflow's "zero new matches" early-exit** but does NOT make `scrape_opta.py` re-fetch matches already in the manifest. Confirmed 2026-05-29: `--force --leagues Championship --recent 1` returned `Total matches: 0` because the scraper's discovery layer treats matches in the manifest as "done." Backfilling stale `events_consolidated` is `rebuild_events.py`'s job (above), not `force_rescrape`'s — the latter won't clear the backlog.
- **Workflow `leagues` input format** — space-separated, **underscores instead of spaces** for multi-word names (e.g. `EPL La_Liga Championship`, NOT `"La Liga"`). Mirrors how Opta competition names appear in `opta_player_stats.parquet::competition` and `events_<comp>.parquet` filenames.
- **`build_player_positions.R` self-downloads `opta_player_stats.parquet`** in the workflow even though an earlier step had it in `source/`. The earlier step's cleanup hook deletes the file before this step runs; without the self-download, position derivation silently produces NA opta_position mode for every player and the parquet ships malformed. Added 2026-05-29 to fix a missing-dependency regression.
- **Release `createdAt` / `publishedAt` lie about freshness** (cross-ref `~/.claude/CLAUDE.md`) — `opta-latest`'s tag is months old; only the per-asset `updatedAt` reflects actual data age. Use `gh -R peteowen1/pannadata release view opta-latest --json assets --jq '[.assets[] | {name, updated: .updatedAt}]'`.

## Documentation convention

Deep/verse-level docs (reviews, plans, incidents, reference material, backlog TODOs) live one level
up at `pannaverse/docs/{reviews,plans,incidents,reference,backlog}/`, not in this repo — see
`pannaverse/docs/HOME.md` for the index. This repo keeps only README, CLAUDE, ARCHITECTURE,
DATA_DICTIONARY, and BLOG_DATA_SETUP at its root. `pannaverse/docs/NEXT-STEPS.md` and
`pannaverse/docs/DECISIONS.md` are the living queue/decision-log — update them at the end of a session.
Reviews under `docs/reviews/` are immutable once written (append addenda, don't rewrite historical
prose). New idea/TODO files belong in `pannaverse/docs/backlog/`, not at this repo's root.

## Agent skills

### Issue tracker

Issues live in this repo's GitHub Issues (`peteowen1/pannadata`). See `docs/agents/issue-tracker.md`.

### Triage labels

Canonical defaults (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context — one `CONTEXT.md` + `docs/adr/` at this repo's root (neither exists yet; created lazily by `/domain-modeling`). See `docs/agents/domain.md`.
