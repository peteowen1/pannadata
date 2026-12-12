#!/usr/bin/env Rscript
# Build football chain parquets in CI — one league at a time to manage memory.
# Downloads event files from opta-latest release as needed.
# Usage: Rscript scripts/build_chains_ci.R
# Requires: source/opta_lineups.parquet (pre-downloaded)
# Outputs: blog/chains-{CODE}.parquet, plus blog/chains-{CODE}-{YYYY}-{YY}.parquet
#          for the newest seasons of each comp (pannadata#229)

library(arrow)
library(dplyr)

src_dir <- "source"
out_dir <- "blog"
dir.create(out_dir, showWarnings = FALSE)

cat("=== Chain Builder (CI) ===\n")
cat("Memory:", round(as.numeric(system("free -m | awk '/Mem:/{print $2}'", intern = TRUE)), 0), "MB total\n\n")

# Join keys drift between sources: newer scraper consolidations write event_id
# as INT64 (arrow reads it as bit64::integer64) while action_equity / action_wpa
# carry doubles — dplyr hard-errors on an integer64<->double join, which killed
# the whole loop at Championship (2026-06-12 run) and left every later comp's
# chains stale on R2 since March. Opta event ids are < 2^53, so double is exact.
normalize_keys <- function(df) {
  for (col in intersect(c("event_id"), names(df))) {
    df[[col]] <- as.numeric(df[[col]])
  }
  if ("match_id" %in% names(df)) df$match_id <- as.character(df$match_id)
  df
}

# Read one action_equity parquet into list(lookup, match_ids). `keep_match_ids`
# (optional) keeps only those matches, so a per-season file is cut to one comp
# before it is read into memory.
load_equity_lookup <- function(path, keep_match_ids = NULL) {
  ds <- open_dataset(path)
  if (!is.null(keep_match_ids)) {
    # match_id is character in every action_equity file panna writes.
    ds <- ds |> filter(match_id %in% !!as.character(keep_match_ids))
  }
  lookup <- normalize_keys(collect(ds))
  # Transition: action_equity.parquet carries `epv_credit` (panna 10c, from
  # 2026-06-03) or the legacy `equity` name. Normalise to epv_credit so the
  # join and the chains output column are name-stable regardless of which
  # snapshot we downloaded. (The blog reads `epv_credit ?? equity`.)
  if (!"epv_credit" %in% names(lookup) && "equity" %in% names(lookup)) {
    lookup <- lookup |> rename(epv_credit = equity)
  }
  list(lookup = lookup |> select(match_id, event_id, epv_credit),
       match_ids = unique(lookup$match_id))
}

# Load equity lookup (optional — from panna predictions pipeline)
equity_file <- file.path(src_dir, "action_equity.parquet")
has_equity <- file.exists(equity_file)
main_equity <- NULL
if (has_equity) {
  main_equity <- load_equity_lookup(equity_file)
  cat("Equity loaded:", nrow(main_equity$lookup), "actions across",
      length(main_equity$match_ids), "matches\n")
} else {
  cat("No equity file — chains will not include EPV credit\n")
}

# Load wpa lookup (optional — from panna's 06_calculate_wpa.R action_wpa
# shards, one parquet per league-season). When present, we join per-event
# wp/wpa/wpa_actor/wpa_receiver onto chains so the blog match page can
# render per-event WPA without a worker call for finished matches. See
# inthegame-blog memory followup_panna_chains_per_event_wp.md.
wpa_files <- list.files(src_dir,
                         pattern = "^action_wpa_.*\\.parquet$",
                         full.names = TRUE)
has_wpa <- FALSE
wpa_lookup <- NULL
wpa_match_ids <- character(0)
if (length(wpa_files) > 0) {
  cat("Loading WPA from", length(wpa_files), "shard(s)...\n")
  wpa_parts <- lapply(wpa_files, function(f) {
    d <- read_parquet(f)
    if (!"event_id" %in% names(d) && "original_event_id" %in% names(d)) {
      names(d)[names(d) == "original_event_id"] <- "event_id"
    }
    req <- c("match_id", "event_id", "wp", "wpa", "wpa_actor", "wpa_receiver")
    miss <- setdiff(req, names(d))
    if (length(miss) > 0) {
      cat("::warning::Skipping ", basename(f), " (missing columns: ",
          paste(miss, collapse = ", "), ")\n", sep = "")
      return(NULL)
    }
    d[, req, drop = FALSE]
  })
  wpa_parts <- Filter(Negate(is.null), wpa_parts)
  if (length(wpa_parts) > 0) {
    wpa_lookup <- normalize_keys(
      data.table::rbindlist(wpa_parts, use.names = TRUE, fill = TRUE))
    wpa_lookup <- unique(wpa_lookup, by = c("match_id", "event_id"))
    wpa_match_ids <- unique(wpa_lookup$match_id)
    has_wpa <- nrow(wpa_lookup) > 0
    cat("WPA loaded:", nrow(wpa_lookup), "actions across",
        length(wpa_match_ids), "matches\n")
  } else {
    cat("::warning::All action_wpa_*.parquet shards lacked required columns (event_id) - chains will not include per-action WPA\n")
  }
} else {
  cat("No action_wpa_*.parquet files - chains will not include per-action WPA\n")
}

# Per-shot model xG for chain shot rows (inthegame-blog#336). The workflow's
# "Download source data" step puts opta_shot_events.parquet in source/ for the
# shot steps before this one. Read after league_config below sets blog_comps.
shot_file <- file.path(src_dir, "opta_shot_events.parquet")

# Load lineups once (shared across all leagues)
lineup_file <- file.path(src_dir, "opta_lineups.parquet")
if (!file.exists(lineup_file)) stop("Missing: ", lineup_file)

cat("Loading lineups...\n")
lineups <- read_parquet(lineup_file,
  col_select = c("match_id", "team_id", "team_name", "team_position"))
match_teams <- lineups |>
  distinct(match_id, team_id, team_name, team_position) |>
  group_by(match_id) |>
  summarise(
    home_team = team_name[team_position == "home"][1],
    away_team = team_name[team_position == "away"][1],
    .groups = "drop"
  )
global_team_map <- lineups |> distinct(team_id, team_name) |>
  group_by(team_id) |> slice(1) |> ungroup()
rm(lineups); gc(verbose = FALSE)
cat("Lineups loaded:", nrow(match_teams), "matches\n\n")

source("scripts/league_config.R")
source("scripts/chain_numbering.R")
source("scripts/chain_seasons.R")
# World Cup shard for the blog's WC match pages (Territorial/Pass Map; #64).
# Deliberately NOT added to BLOG_COMP_TO_CODE — that map also drives
# ratings/player-details/standings steps where a tournament doesn't belong.
# Same local-extension precedent as rebuild_match_stats.R's build_shard call.
# Override-safe (config-override pattern, mirrors panna's pipeline scripts):
# callers can set `blog_comps`/`comp_to_code` before sourcing to scope a run
# to a single comp (e.g. a WC-only historical backfill) without touching
# every other league's chains file.
if (!exists("blog_comps", inherits = FALSE)) {
  blog_comps <- c(BLOG_COMPS, "World_Cup")
  comp_to_code <- c(BLOG_COMP_TO_CODE, World_Cup = "WC")
}
# Comps whose equity/wpa/shot-xg join breached a guard. Healthy comps still
# build and upload; this list is raised as a hard error after the loop.
join_failures <- character(0)

has_shot_xg <- FALSE
if (file.exists(shot_file)) {
  shot_cols <- intersect(c("match_id", "event_id", "competition", "xg", "xgot"),
                         names(arrow::open_dataset(shot_file)$schema))
  shot_xg <- tryCatch({
    shots <- read_parquet(shot_file, col_select = all_of(shot_cols))
    if ("competition" %in% names(shots)) shots <- shots[shots$competition %in% blog_comps, ]
    shot_xg_lookup(shots)
  }, error = function(e) { cat("::error::shot xG lookup failed:", conditionMessage(e), "\n"); NULL })
  if (exists("shots")) rm(shots)
  has_shot_xg <- !is.null(shot_xg)
  if (has_shot_xg) {
    cat("Shot xG loaded:", length(shot_xg$key), "shots across", length(shot_xg$match_ids),
        "matches,", sum(!is.na(shot_xg$xg)), "with xg\n\n")
  } else {
    join_failures <- c(join_failures, "shot xG lookup failed: chains shipped without xg/xgot")
  }
} else {
  cat("::warning::No", shot_file, "- chains ship without xg/xgot\n")
  join_failures <- c(join_failures, "opta_shot_events.parquet missing: chains shipped without xg/xgot")
}

dead_ball_types <- c(2L, 4L, 5L, 6L, 17L, 55L, 56L, 57L, 70L, 80L, 81L)
non_play_types <- c(18L, 19L, 24L, 27L, 28L, 30L, 32L, 34L, 37L, 40L, 43L, 65L, 68L)
shot_types <- c(13L, 14L, 15L, 16L)
# Keeper rebound touches: GK Save (10), Claim (11), Punch (41), Blocked Pass
# (50). These carry the DEFENDING team's team_id, so a shot -> save -> rebound
# sequence flips attacking->defending->attacking and the raw team-change rule
# below would split one possession into three (the 1-event save chain
# mislabelled "lost_possession"). Treat them as transparent to possession
# tracking so rebound possessions stay in one chain (pannadata#76).
keeper_rebound_types <- c(10L, 11L, 41L, 50L)

# Failed duel/contest touches from the team that does NOT currently have the
# ball must also not end the attacking team's possession. Take-On (3), Tackle
# (7), Good Skill / take-on class (42), Aerial (44), Challenge i.e. Opta's
# "dribbled past" marker (45), and Att One-On-One (83) are all logged for
# BOTH sides of a contested-ball duel. When such a row's team_id differs from
# the current possessor (prev_team) AND its outcome is a FAILURE (outcome !=
# 1), the non-possessing team's attempt to win the ball back failed, so
# possession never actually changed hands — it must not trigger the
# team-change split below. (Example: Tchouameni's "1-on-1 — Fail" (type 83)
# vs Spain, France v Spain WC 2026-07-14, shipped as its own phantom 1-event
# "lost_possession" chain even though Spain never lost the ball.) A row that
# WINS the duel (outcome == 1) is deliberately left to split normally: the
# winning team's own NEXT event still differs from prev_team and starts a new
# chain correctly, so genuine turnovers via a won tackle/take-on are
# unaffected — only the failed contest row itself is suppressed. Same
# transparency mechanism as keeper rebounds above (pannadata#76).
duel_contest_types <- c(3L, 7L, 42L, 44L, 45L, 83L)

# Equity/WPA joins land on chain events by (match_id, event_id). Only chain
# events that survive panna's SPADL conversion carry equity/wpa — SPADL drops
# non-gameplay events and merges duel pairs, so a *healthy* join matches ~84-86%
# of chain actions (see pannadata/CLAUDE.md "Equity join in chains"). A sharp
# drop below this means action_equity / action_wpa drifted out of sync with the
# events snapshot used here (different scrape, different event_id scheme), which
# would silently ship a misaligned column. A breach skips that comp (its prior
# parquet is left intact, not overwritten with a bad one) and is recorded in
# join_failures; the build fails after all healthy comps are built, so one
# drifted comp doesn't block delivery of the others while CI still goes red.
MIN_JOIN_MATCH_FRAC <- 0.80

# Comps where every scraped season is intentionally kept, even once the
# combined events file crosses the 200k-row threshold below. The guard exists
# to bound memory on 20+-season club-league files (EPL/Bundesliga/etc, where
# only the latest season is blog-relevant); World_Cup is different — after the
# 2026-07-16 historical backfill it spans 7 tournaments (~844k rows total,
# ~115-155k each) and every tournament is individually blog-relevant, not just
# the latest. Without this exemption the guard silently collapsed WC chains to
# 2026 only, discarding the 2002-2022 backfill.
KEEP_ALL_SEASONS_COMPS <- c("World_Cup")

# Comps whose chains file is ALSO sharded per tournament/season for the blog
# (pannadata#109). chains-WC.parquet crashed mobile Safari/Chrome on WC match
# pages: 32MB / 1.5M rows spanning all 7+ tournaments kept by
# KEEP_ALL_SEASONS_COMPS above, vs every OTHER league's chains file at ~3MB
# (single current season). World Cup is the only comp both exempted from the
# single-season guard AND large enough to matter today (EURO/Copa_America/AFCON
# aren't even built into chains yet — see league_config.R). Shards are
# ADDITIVE: the monolith chains-<CODE>.parquet is still written unchanged
# below, so match.qmd's existing worker-miss fallback (fetches chains-<league>
# by name) is unaffected; consumers that legitimately need a whole tournament's
# worth of matches (world-cup-team.qmd, world-cup-team-stats.qmd — both already
# hardcode themselves to the current tournament only, see inthegame-blog
# docs/plans/PERF-AUDIT-MATCH-PAGE-2026-07-19.md) can migrate to
# chains-<CODE>-<year>.parquet at their own pace. Shard key: World Cup's
# `season` column is a free-text tournament label (e.g. "2026
# Canada-Mexico-USA"); the leading 4-digit year is unique per tournament and
# filename/URL-safe, so shard on that rather than the full label.
SEASON_SHARD_COMPS <- c("World_Cup")

# Past-season chains files (pannadata#229, the blog's Football Play Finder):
# besides chains-<CODE>.parquet (unchanged), write chains-<CODE>-<YYYY>-<YY>.parquet
# for the newest CHAINS_SEASON_FILES seasons of each comp. Each season is
# numbered on its own (chain_number restarts at 1), so the main file's
# numbering is not touched. Bounded to a few seasons on purpose: the work is
# roughly CHAINS_SEASON_FILES x the events per comp, and every file is a
# download for the blog. Set to 1L to switch the extra work off in effect (the
# newest season's file then just repeats the main file) or 0L to drop it.
# Not applied to KEEP_ALL_SEASONS_COMPS (World_Cup has its own per-tournament
# shards above). A past season's epv_credit comes from its own
# action_equity_<season>.parquet (panna 10c, on blog-latest) when the workflow
# downloaded it (chain_equity_file()); without that file it falls back to the
# current-season alias, which covers no past match, so epv_credit is NA.
# The workflow downloads the newest CHAINS_SEASON_FILES season files: keep the
# two in step.
CHAINS_SEASON_FILES <- 3L

# Number the chains of one events table and join the optional EPV credit and
# WPA columns. `ev` must already be filtered to the seasons wanted in this
# file. `equity` is a load_equity_lookup() result (NULL = no epv_credit
# column). Returns list(chains = <data frame or NULL>, failure = <message or NULL>);
# a join that inflates rows or falls under MIN_JOIN_MATCH_FRAC comes back as a
# failure, never as a written file. `warn_no_overlap = FALSE` for past-season
# files, where no overlap with the current-season lookups is expected;
# `warn_no_equity_overlap = TRUE` still warns when a past season's own equity
# file matches none of its chains.
build_chain_table <- function(ev, comp, warn_no_overlap = TRUE,
                              equity = main_equity,
                              warn_no_equity_overlap = warn_no_overlap) {
  ev <- ev |>
    filter(!type_id %in% non_play_types) |>
    arrange(match_id, period_id, minute, second, event_id)

  # Build chain numbers (vectorized -- pannadata#111 / FABLE-111; was a
  # per-row loop that took ~40 minutes on World_Cup alone. Keeper rebounds
  # (save/claim/punch/block) and FAILED duel/contest touches from the
  # non-possessing team are both "transparent": they must not end the
  # attacking possession (neither force a new chain on the team-change
  # clause nor advance prev_team) -- see scripts/chain_numbering.R for the
  # full proof, the deliberate deviation from the original plan sketch, and
  # the validation record (pannadata#76 is the original motivation for both
  # transparency rules).
  ev$chain_number <- compute_chain_numbers(
    ev, dead_ball_types, keeper_rebound_types, duel_contest_types)

  chain_states <- ev |>
    group_by(chain_number) |>
    summarise(
      final_state = case_when(
        any(type_id == 16L) ~ "goal",
        any(type_id %in% c(13L, 14L, 15L)) ~ "shot_saved",
        any(type_id %in% c(5L, 6L)) ~ "out_of_play",
        any(type_id == 4L) ~ "foul",
        any(type_id %in% c(70L, 2L)) ~ "offside",
        TRUE ~ "lost_possession"
      ),
      .groups = "drop"
    )

  chains <- ev |>
    left_join(chain_states, by = "chain_number") |>
    group_by(match_id, chain_number) |>
    mutate(display_order = row_number()) |>
    ungroup() |>
    left_join(match_teams, by = "match_id") |>
    left_join(global_team_map |> rename(team_name_lookup = team_name), by = "team_id") |>
    transmute(
      match_id, chain_number = as.integer(chain_number),
      display_order = as.integer(display_order),
      event_id,
      player_id, player_name, team_id,
      x = round(x, 1), y = round(y, 1),
      end_x = round(end_x, 1), end_y = round(end_y, 1),
      type_id = as.integer(type_id),
      type_name = add_type_name(type_id),
      outcome = as.integer(outcome),
      final_state, period_id = as.integer(period_id),
      minute = as.integer(minute), second = as.integer(second),
      is_shot = type_id %in% shot_types,
      competition, season,
      team_name = coalesce(team_name_lookup, team_id),
      home_team = coalesce(home_team, "Unknown"),
      away_team = coalesce(away_team, "Unknown")
    ) |>
    select(-any_of("team_name_lookup")) |>
    arrange(match_id, chain_number, display_order)

  # Join per-action EPV credit if available. Output column is `epv_credit`
  # (per-action player credit — sum it, never diff it). Renamed from `equity`
  # 2026-06-03 to end the collision with the worker's `equity` = EPV state; the
  # blog reads `epv_credit ?? equity` so the rename is transparent.
  if (!is.null(equity)) {
    n_before <- nrow(chains)
    chains <- chains |>
      left_join(equity$lookup, by = c("match_id", "event_id"))
    # (match_id, event_id) is unique within a match, so the left join must not
    # add rows. If it ever does, action_equity has duplicate keys and the join
    # is scattering credit across rows (and corrupting display_order) — skip
    # this file rather than write a corrupted parquet.
    if (nrow(chains) != n_before) {
      cat("  SKIP ", comp, " — epv_credit join inflated rows (recorded, continuing)\n", sep = "")
      return(list(chains = NULL, failure = sprintf(
        "%s: epv_credit join inflated chains %d -> %d rows (duplicate (match_id, event_id) in action_equity)",
        comp, n_before, nrow(chains))))
    }
    # Coverage floor, scoped to matches present in action_equity (the
    # `match_id %in% equity$match_ids` filter). Uncovered matches legitimately
    # have no credit — e.g. older seasons the current-season equity alias omits
    # (low-volume comps keep all seasons; see the 200k season filter in the
    # loop) — so measure the SPADL match rate only over covered matches.
    # Healthy ~85%; a sharp drop there means the event_id scheme drifted
    # between action_equity and events_<comp>.parquet.
    n_eq <- sum(!is.na(chains$epv_credit))
    chk <- chain_coverage_check(chains$epv_credit, chains$match_id,
                                equity$match_ids, MIN_JOIN_MATCH_FRAC)
    if (chk$n_covered > 0L) {
      cat("  epv_credit: ", n_eq, "/", nrow(chains), " actions (",
          sprintf("%.1f%%", 100 * chk$frac), " of ", chk$n_covered,
          " covered)\n", sep = "")
      if (!chk$ok) {
        cat("  SKIP ", comp, " — epv_credit coverage ", sprintf("%.1f%%", 100 * chk$frac),
            " below floor (recorded, continuing)\n", sep = "")
        return(list(chains = NULL, failure = sprintf(
          "%s: epv_credit matched only %.1f%% of actions in covered matches (floor %.0f%%) — action_equity.parquet is likely stale or misaligned with events_%s.parquet",
          comp, 100 * chk$frac, 100 * MIN_JOIN_MATCH_FRAC, comp)))
      }
    } else if (warn_no_equity_overlap) {
      # No overlap at all. Legitimate for a comp out of the alias's season/comp
      # set, but also the signature of a match_id scheme drift — warn loudly
      # (not just cat) since we are shipping an all-NA epv_credit column.
      warning(sprintf(
        "%s: epv_credit join matched 0 of %d chain actions — no overlap with action_equity; shipping an all-NA epv_credit column (season/comp mismatch or match_id drift?)",
        comp, nrow(chains)), call. = FALSE, immediate. = TRUE)
    }
  }

  # Join per-action WPA if available (panna 06_calculate_wpa.R output).
  # Same join key as equity (match_id, event_id) and the same fail-fast
  # guards. When wpa is present, the blog match page can skip the worker
  # call for finished matches.
  if (has_wpa) {
    n_before <- nrow(chains)
    chains <- chains |>
      left_join(wpa_lookup |> select(match_id, event_id,
                                      wp, wpa, wpa_actor, wpa_receiver),
                by = c("match_id", "event_id"))
    if (nrow(chains) != n_before) {
      cat("  SKIP ", comp, " — wpa join inflated rows (recorded, continuing)\n", sep = "")
      return(list(chains = NULL, failure = sprintf(
        "%s: wpa join inflated chains %d -> %d rows (duplicate (match_id, event_id) in action_wpa)",
        comp, n_before, nrow(chains))))
    }
    n_wpa <- sum(!is.na(chains$wpa))
    chk <- chain_coverage_check(chains$wpa, chains$match_id,
                                wpa_match_ids, MIN_JOIN_MATCH_FRAC)
    if (chk$n_covered > 0L) {
      cat("  wpa: ", n_wpa, "/", nrow(chains), " actions (",
          sprintf("%.1f%%", 100 * chk$frac), " of ", chk$n_covered,
          " covered)\n", sep = "")
      if (!chk$ok) {
        cat("  SKIP ", comp, " — wpa coverage ", sprintf("%.1f%%", 100 * chk$frac),
            " below floor (recorded, continuing)\n", sep = "")
        return(list(chains = NULL, failure = sprintf(
          "%s: wpa matched only %.1f%% of actions in covered matches (floor %.0f%%) — action_wpa_*.parquet is likely stale or misaligned with events_%s.parquet",
          comp, 100 * chk$frac, 100 * MIN_JOIN_MATCH_FRAC, comp)))
      }
    } else if (warn_no_overlap) {
      warning(sprintf(
        "%s: wpa join matched 0 of %d chain actions — no overlap with action_wpa; shipping an all-NA wpa column (season/comp mismatch or match_id drift?)",
        comp, nrow(chains)), call. = FALSE, immediate. = TRUE)
    }
  }

  # Per-shot model xG on shot rows (inthegame-blog#336; join_shot_xg() in
  # chain_seasons.R). Exact key, so the floor is high (SHOT_XG_MIN_FRAC).
  if (has_shot_xg) {
    sx <- join_shot_xg(chains, shot_xg, comp)
    cat("  shot xg: ", sx$n_found, "/", sx$n_shots, " shot rows found (", sx$n_covered,
        " in covered matches), ", sx$n_xg, " with xg\n", sep = "")
    # A current-season file whose shots find no match in the shot table at all
    # would ship all-NA xg green (e.g. a renamed `competition` value). Past-season
    # files pass warn_no_overlap = FALSE but are covered by the same table, so
    # the rule is applied to the main file only, the one the blog reads first.
    if (is.null(sx$failure) && warn_no_overlap && sx$n_shots > 0L && sx$n_covered == 0L) {
      sx$failure <- sprintf("%s: none of %d shot rows is in a match the shot table has - shipping would leave xg all NA",
                            comp, sx$n_shots)
    }
    if (!is.null(sx$failure)) {
      cat("  SKIP ", comp, " - ", sx$failure, " (recorded, continuing)\n", sep = "")
      return(list(chains = NULL, failure = sx$failure))
    }
    chains <- sx$chains
  }

  list(chains = chains, failure = NULL)
}

# Past-season files whose inputs are unchanged are not rebuilt (see "skipping
# unchanged past-season files" in chain_seasons.R). The keys of the last
# UPLOADED copies sit beside them on R2; the workflow uploads this run's keys
# only after every parquet upload succeeded, so a key never describes a file
# that did not reach R2. CHAINS_FORCE_SEASON_REBUILD=1 ignores the stored keys.
CHAINS_R2_BASE <- Sys.getenv("CHAINS_R2_BASE", "https://data.inthegame.blog/football/")
force_season_rebuild <- identical(Sys.getenv("CHAINS_FORCE_SEASON_REBUILD"), "1")
chains_code_hash <- chain_code_hash(file.path("scripts", c(
  "build_chains_ci.R", "chain_numbering.R", "chain_seasons.R", "league_config.R",
  "strip_parquet_r_metadata.R")))
prev_season_keys <- character(0)
if (force_season_rebuild) {
  cat("Past-season keys: ignored (CHAINS_FORCE_SEASON_REBUILD=1), every season file is rebuilt\n")
} else {
  keys_tmp <- tempfile(fileext = ".json")
  # The query string defeats the CDN's 5-minute cache of the keys file.
  dl_problem <- NULL
  got <- tryCatch(
    utils::download.file(paste0(CHAINS_R2_BASE, CHAINS_KEYS_FILE, "?t=", as.integer(Sys.time())),
                         keys_tmp, quiet = TRUE, mode = "wb") == 0L,
    error = function(e) { dl_problem <<- conditionMessage(e); FALSE },
    warning = function(w) { dl_problem <<- conditionMessage(w); FALSE })
  if (got) prev_season_keys <- chain_keys_read(keys_tmp)
  cat("Past-season keys: ", length(prev_season_keys), " stored",
      if (!got) paste0(" (keys file not read, every season file is rebuilt: ", dl_problem, ")") else "", "\n", sep = "")
}
new_season_keys <- character(0)
kept_season_keys <- character(0)
n_season_built <- 0L; n_season_kept <- 0L
season_file_on_r2 <- function(file_name) {
  h <- curlGetHeaders(paste0(CHAINS_R2_BASE, file_name, "?t=", as.integer(Sys.time())), timeout = 30)
  identical(attr(h, "status"), 200L)
}
# Rows of a (match_id, ...) lookup for one set of matches, hashed. NULL lookup
# (the optional input is absent this run) hashes as "none", so a run without
# WPA never matches a key made with it.
lookup_hash <- function(df, match_ids) {
  if (is.null(df)) return("none")
  # Without match_id every cut would be empty and hash alike.
  stopifnot("match_id" %in% names(df))
  # Plain list of columns: the hash then ignores the table class (tibble,
  # data.table and its session-specific self-reference attribute).
  chain_hash(as.list(as.data.frame(df[which(df$match_id %in% match_ids), ])))
}

for (comp in blog_comps) {
  event_file <- file.path(src_dir, paste0("events_", comp, ".parquet"))

  # Download if not present (CI downloads one at a time to save disk)
  if (!file.exists(event_file)) {
    cat("Downloading events_", comp, ".parquet...\n", sep = "")
    dl <- system2("gh", c("release", "download", "opta-latest",
      "-p", paste0("events_", comp, ".parquet"), "-D", src_dir),
      stdout = TRUE, stderr = TRUE)
    if (!file.exists(event_file)) { cat("  SKIP (download failed)\n"); next }
  }

  cat(comp, ": ", sep = "")
  # One comp's failure must not starve every comp after it in the loop — that
  # failure mode left ESP..TUR chains stale on R2 for 3 months and UCL/UEL/UECL
  # never built (the loop died at Championship on a join type error while the
  # workflow step is continue-on-error). Errors are recorded in join_failures
  # and raised after all comps have had their turn.
  tryCatch({
  events <- normalize_keys(read_parquet(event_file))
  seasons <- sort(unique(events$season), decreasing = TRUE)

  # Seasons that also get their own file; their events are set aside before the
  # main table is cut down to the latest season (large comps), so the big
  # event table can be freed.
  season_file_seasons <- if (comp %in% KEEP_ALL_SEASONS_COMPS) character(0) else
    chain_newest_seasons(seasons, CHAINS_SEASON_FILES)
  season_events <- events |> filter(season %in% season_file_seasons)

  if (nrow(events) > 200000 && length(seasons) > 1 && !(comp %in% KEEP_ALL_SEASONS_COMPS)) {
    events <- events |> filter(season == seasons[1])
  }
  cat(nrow(events), " events (", seasons[1], ") ... ", sep = "")
  main_seasons <- unique(as.character(events$season))

  res <- build_chain_table(events, comp)
  if (!is.null(res$failure)) {
    join_failures <- c(join_failures, res$failure)
    next
  }
  chains <- res$chains

  league_code <- comp_to_code[comp]
  out_path <- file.path(out_dir, paste0("chains-", league_code, ".parquet"))
  write_parquet(chains, out_path)
  cat(nrow(chains), " chains -> ", out_path, "\n", sep = "")

  # Per-tournament shards (additive — see SEASON_SHARD_COMPS comment above).
  # shard_year is derived per row directly from `season`, so every row lands
  # in exactly one shard: the shards partition `chains` exactly (row counts
  # sum back to nrow(chains), verified in pannadata#109 testing).
  if (comp %in% SEASON_SHARD_COMPS) {
    shard_year <- substr(as.character(chains$season), 1, 4)
    for (yr in sort(unique(shard_year))) {
      shard <- chains[shard_year == yr, ]
      shard_path <- file.path(out_dir, paste0("chains-", league_code, "-", yr, ".parquet"))
      write_parquet(shard, shard_path)
      cat("  shard ", yr, ": ", nrow(shard), " chains -> ", shard_path, "\n", sep = "")
    }
  }

  # Per-season files (pannadata#229; see CHAINS_SEASON_FILES above). The main
  # file is already written, so a failure here is recorded (CI goes red) but
  # never costs the main file. When the main table IS exactly this one season
  # (large comps), its chains are reused instead of rebuilt.
  for (s in season_file_seasons) {
    s_path <- chain_season_file(league_code, s, out_dir)
    # NULL unless this iteration builds the file from its own events slice.
    s_key <- NULL
    tryCatch({
      if (identical(main_seasons, s)) {
        s_chains <- chains
      } else {
        s_ev <- season_events |> filter(season == s)
        # The season's own EPV credit, cut to this comp's matches; without
        # its file, the alias (covers no past match, so epv_credit is NA).
        s_eq_file <- chain_equity_file(s, src_dir)
        s_has_eq_file <- file.exists(s_eq_file)
        s_equity <- if (s_has_eq_file) load_equity_lookup(s_eq_file, unique(s_ev$match_id)) else main_equity
        # Everything this file's rows are computed from (build_chain_table()
        # reads exactly these). Unchanged since the uploaded copy: keep it.
        s_mids <- unique(s_ev$match_id)
        s_key <- tryCatch(chain_season_key(list(
          code = chains_code_hash,
          events = chain_hash(as.list(as.data.frame(s_ev))),
          equity = if (is.null(s_equity)) "none" else lookup_hash(s_equity$lookup, s_mids),
          equity_own_file = if (s_has_eq_file) "yes" else "no",
          wpa = if (has_wpa) lookup_hash(wpa_lookup, s_mids) else "none",
          shot_xg = if (has_shot_xg) {
            sx_rows <- sub("\\|.*$", "", shot_xg$key) %in% s_mids
            chain_hash(list(shot_xg$key[sx_rows], shot_xg$xg[sx_rows], shot_xg$xgot[sx_rows]))
          } else "none",
          match_teams = lookup_hash(match_teams, s_mids),
          team_names = chain_hash(as.list(as.data.frame(
            global_team_map[which(global_team_map$team_id %in% unique(s_ev$team_id)), ])))
        )), error = function(e) {
          # No key means no skip and no stored key: the file is built as before.
          message("  season ", s, ": could not compute the skip key (", conditionMessage(e), "), building the file")
          NULL
        })
        if (!is.null(s_key) && chain_season_can_skip(basename(s_path), s_key, prev_season_keys, season_file_on_r2)) {
          kept_season_keys[basename(s_path)] <- s_key
          new_season_keys[basename(s_path)] <- s_key
          n_season_kept <- n_season_kept + 1L
          cat("  season ", s, ": inputs unchanged, kept the R2 copy of ", basename(s_path), "\n", sep = "")
          rm(s_ev, s_equity)
          next
        }
        s_res <- build_chain_table(s_ev, comp, warn_no_overlap = FALSE,
                                   equity = s_equity,
                                   warn_no_equity_overlap = s_has_eq_file)
        rm(s_ev, s_equity)
        if (!is.null(s_res$failure)) {
          join_failures <- c(join_failures, sprintf("%s (season %s)", s_res$failure, s))
          next
        }
        s_chains <- s_res$chains
      }
      write_parquet(s_chains, s_path)
      cat("  season ", s, ": ", nrow(s_chains), " chains -> ", s_path, "\n", sep = "")
      # s_key is set only for a file built from its own events slice (not the
      # newest season reusing the main table, which is rebuilt every run).
      if (!is.null(s_key)) {
        new_season_keys[basename(s_path)] <- s_key
        n_season_built <- n_season_built + 1L
      }
    }, error = function(e) {
      join_failures <<- c(join_failures,
                          sprintf("%s (season %s): %s", comp, s, conditionMessage(e)))
      cat("  FAIL ", comp, " season ", s, " — ", conditionMessage(e),
          " (recorded, continuing)\n", sep = "")
    })
    if (exists("s_chains", inherits = FALSE)) rm(s_chains)
  }

  # Free memory before next league
  rm(events, season_events, chains, res); gc(verbose = FALSE)
  }, error = function(e) {
    join_failures <<- c(join_failures,
                        sprintf("%s: %s", comp, conditionMessage(e)))
    cat("  FAIL ", comp, " — ", conditionMessage(e),
        " (recorded, continuing)\n", sep = "")
    gc(verbose = FALSE)
  })

  # Delete event file to save disk space in CI
  unlink(event_file)
}

# Two keys files for the workflow's upload step. Written even when a comp
# failed: a failed file has no key here, so it is rebuilt next run.
# - chains-season-keys-kept.json (not in blog/): keys of the files KEPT this
#   run. Uploaded BEFORE any parquet, so that if the upload stops part-way a
#   rebuilt file that did reach R2 has no stored key (an old key beside a newer
#   file could match again after a revert, and skip a stale file).
# - blog/chains-season-keys.json: every key, uploaded after the parquets.
# A failed write must not stop the script before the failure marker below; with
# no files the workflow stores an empty key set and everything is rebuilt.
tryCatch({
  chain_keys_write(kept_season_keys, "chains-season-keys-kept.json")
  chain_keys_write(new_season_keys, file.path(out_dir, CHAINS_KEYS_FILE))
}, error = function(e) {
  unlink(c("chains-season-keys-kept.json", file.path(out_dir, CHAINS_KEYS_FILE)))
  cat("::warning::past-season chains keys not written (", conditionMessage(e), "): every season file is rebuilt next run\n", sep = "")
})
cat("\nPast-season files: ", n_season_built, " built, ", n_season_kept, " kept from R2 (inputs unchanged)\n", sep = "")

# Healthy comps are built and uploaded above; now fail the run if any comp's
# equity/wpa join breached a guard, so CI goes red with the full offender list.
# The workflow's chains step runs with continue-on-error (so the R2 upload
# still ships the healthy comps), which demotes this stop() to a step-level
# warning and leaves the RUN green — so also write a marker file that a final
# non-continue-on-error workflow step checks AFTER the upload; that step is
# what actually turns the run red. The ::error:: annotation surfaces the
# offender list on the run page either way.
if (length(join_failures) > 0) {
  writeLines(join_failures, "chains_failures.txt")
  cat(sprintf("::error::Chain build failed for %d comp(s): %s\n",
              length(join_failures),
              paste(join_failures, collapse = " | ")))
  stop(sprintf("Chain build failed for %d comp(s):\n%s",
               length(join_failures),
               paste0("  - ", join_failures, collapse = "\n")))
}

cat("\nDone!\n")
