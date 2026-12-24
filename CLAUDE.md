# CLAUDE.md: pannadata

Data repository for `pannaverse`. `data/` is gitignored; everything lives in GitHub Releases (`panna::pb_download_opta()`).

## Data source & layout

**Opta only** (`scripts/opta/scrape_opta.py` via `daily-opta-scrape.yml`, 05:00 UTC -> `opta-latest` release). Understat/FBref scrapers were removed 2026-07-14; build new features against Opta only (local `data/fbref/` and `data/understat/` are safe to delete).

- **`events/` vs `match_events/` are different:** `events/` holds goal/sub/card splint boundaries (`event_type`); `match_events/` holds all raw `type_id` events for SPADL and `type_id == 30` period-end markers.
- `models/` is legacy; canonical models live in `pannamodels`.
- Reference docs: `scripts/opta/README.md`, `DATA_DICTIONARY.md`, `BLOG_DATA_SETUP.md`, and `../docs/reference/claude-md-detail-pannadata.md` (full R2 parquet table, coverage/self-heal rules, and incidents).

## Data bus & R2 deliverables (`inthegame-data/football/`)

`opta-latest` -> `panna` pipelines (`predictions-latest`, `blog-latest`) -> `build-blog-data.yml` (`build_blog_data.R`, `build_player_meta.R`, `build_shot_data.R`, `build_chains_ci.R`, `by_player.R`) -> Cloudflare R2 -> `inthegame-blog`.

- Full per-file R2 table & guards (chain hashing, `<250 MB` split parts, WC explicit download list, thin-season filtering): `../docs/reference/claude-md-detail-pannadata.md`.
- **Key lookup files:** `scripts/opta/opta_entitlement_catalog.csv` (regenerate via `build_entitlement_catalog.py`; never guess Opta IDs) and `league_strength.csv`.

## Workflows & high-impact gotchas

- **`build-blog-data.yml`:** any manual dispatch from ANY branch uploads to live R2 unless `-f dry_run=true` (`gh workflow run build-blog-data.yml --ref dev -f dry_run=true`).
- **`daily-opta-scrape.yml`:** pass `leagues` space-separated with **underscores** (`EPL La_Liga Championship`). Shares `opta-latest-writer` concurrency group with `repair-opta-events.yml`. `force_rescrape=true` does NOT re-fetch manifest matches.
- **Symptom -> fix:**
  - Stale/short `events_consolidated` or red cron coverage -> `rebuild-events.yml` (NOT `force_rescrape`; see `rebuild-opta-events` skill).
  - Scrape returns `Found 0 total, 0 new` -> missing `TOURNAMENT_DATE_EXCEPTIONS` entry.
  - "Corrupt" chains `epv_credit` -> `epv_credit` is per-action delta credit (**sum it, never diff it**; don't correlate with EPV state).
  - Player stuck at old club after transfer -> check `build_squads.py` step for `GUARD FAILURES` (ambiguous players are dropped, not the whole file).
  - Release freshness -> check per-asset `updatedAt`, never tag `publishedAt`.
- **Tests:** `python-tests.yml` (pytest `scripts/opta/**`) and `versebus-tests.yml` (`scripts/versebus.sh`). Python deps: `scripts/opta/requirements.txt`.

## Docs

Verse docs live in `pannaverse/docs/` (`HOME.md`). Keep only README, CLAUDE, ARCHITECTURE, DATA_DICTIONARY, BLOG_DATA_SETUP at root; new backlog/ideas go in `pannaverse/docs/backlog/`.
