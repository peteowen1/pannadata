# Rebuild match-stats per league — memory-efficient (one league at a time)
library(arrow); library(dplyr)
dir.create("blog", showWarnings = FALSE)

source("scripts/league_config.R")
comp_to_code <- BLOG_COMP_TO_CODE

# MATCH_STATS_ONLY (env, comma-separated codes, e.g. "SAU") builds just those
# shards, for a quick local check. Unset in CI, so everything is built.
only <- Sys.getenv("MATCH_STATS_ONLY", "")
if (nzchar(only)) comp_to_code <- comp_to_code[comp_to_code %in% strsplit(only, ",")[[1]]]

# Use arrow dataset for lazy evaluation — avoids loading 247MB into R memory at once
ds <- open_dataset("source/opta_player_stats.parquet", format = "parquet")

# Per-player per-match xG / npxG / xA (pannadata#134) for the blog's Scoring and
# Passing toggles. From panna's own per-match table (opta_xmetrics_bymatch, built
# by panna's EPV job with OUR shot model, never Opta's xG), joined on
# (match_id, player_id), read lazily one shard's matches at a time. A match the
# table does not cover (e.g. seasons before 2013-14) gets NA, not 0. Required:
# without it the shards would ship without the columns, so stop and let R2 keep
# the last published shards.
xm_path <- "source/opta_xmetrics_bymatch.parquet"
if (!file.exists(xm_path)) stop("missing ", xm_path, " -- match-stats needs it for xg/npxg/xa (pannadata#134)")
xm_ds <- open_dataset(xm_path, format = "parquet")
XM_COLS <- c("xg", "npxg", "xa")
XM_OPT_COLS <- intersect(c("sum_xpass", "passes_completed", "xpass_overperformance"), names(xm_ds))
XM_ALL_COLS <- c(XM_COLS, XM_OPT_COLS)
if (!all(c("match_id", "player_id", XM_COLS) %in% names(xm_ds))) {
  stop("opta_xmetrics_bymatch lacks one of: match_id, player_id, ", paste(XM_COLS, collapse = ", "))
}
# Check the keys once, BEFORE any shard is written: a stop half-way through would
# leave some shards with the columns and some without, and the upload ships
# whatever is on disk. Per-shard checks below stay as a second line.
xm_dups <- xm_ds |> count(match_id, player_id) |> filter(n > 1) |> collect()
if (nrow(xm_dups) > 0) stop("opta_xmetrics_bymatch has ", nrow(xm_dups), " duplicated (match_id, player_id) keys; no shard written")

add_xmetrics <- function(match_stats, code) {
  ids <- unique(match_stats$match_id)
  xm <- xm_ds |>
    filter(match_id %in% ids) |>
    select(match_id, player_id, all_of(XM_ALL_COLS)) |>
    collect() |>
    mutate(across(all_of(intersect(c("xg", "npxg", "xa", "sum_xpass", "xpass_overperformance"), XM_ALL_COLS)), \(v) round(v, 3)))
  if ("passes_completed" %in% names(xm)) {
    xm$passes_completed <- as.integer(round(xm$passes_completed))
  }
  n_dup <- sum(duplicated(xm[, c("match_id", "player_id")]))
  if (n_dup > 0) stop("match-stats-", code, ": opta_xmetrics_bymatch has ", n_dup, " duplicate (match_id, player_id) rows")
  n0 <- nrow(match_stats)
  out <- left_join(match_stats, xm, by = c("match_id", "player_id"))
  if (nrow(out) != n0) stop("match-stats-", code, ": xmetrics join changed the row count ", n0, " -> ", nrow(out))
  cov <- mean(!is.na(out$xg))
  cat(sprintf("  %s xg/npxg/xa: %d of %d rows (%.1f%%) have xg; %d of %d matches\n",
              code, sum(!is.na(out$xg)), n0, 100 * cov,
              length(unique(out$match_id[!is.na(out$xg)])), length(ids)))
  if (cov == 0) cat("::warning::match-stats-", code, ": xg is NA on every row (no xmetrics for its matches)\n", sep = "")
  out
}

build_shard <- function(comp, code, drop_thin = FALSE) {
  league_stats <- ds |>
    filter(competition == comp) |>
    select(match_id, season, match_date, player_id, player_name, team_id,
           team_name, team_position, position, minsPlayed, goals,
           goalAssist, totalScoringAtt, ontargetScoringAtt, totalPass,
           accuratePass, totalTackle, wonTackle, interception, totalClearance,
           fouls, wasFouled, duelWon, duelLost, aerialWon, aerialLost,
           touches, dispossessed, saves, yellowCard, redCard,
           bigChanceCreated, totalAttAssist) |>
    collect()

  if (nrow(league_stats) == 0) {
    # ::warning:: surfaces in the GHA run summary — a shard that silently
    # fails to build leaves the stale R2 object in place with no signal
    # anywhere else (upload step has no expected-file manifest).
    cat("::warning::match-stats-", code, " NOT built -- 0 rows for competition '",
        comp, "'\n", sep = "")
    return(invisible(NULL))
  }

  match_stats <- league_stats |>
    transmute(
      match_id, league = code, season, match_date,
      player_id, player_name, team_id, team_name, team_position, position,
      minsPlayed = as.integer(coalesce(minsPlayed, 0)),
      goals = as.integer(coalesce(goals, 0)),
      assists = as.integer(coalesce(goalAssist, 0)),
      shots = as.integer(coalesce(totalScoringAtt, 0)),
      shots_on_target = as.integer(coalesce(ontargetScoringAtt, 0)),
      passes = as.integer(coalesce(totalPass, 0)),
      passes_accurate = as.integer(coalesce(accuratePass, 0)),
      tackles = as.integer(coalesce(totalTackle, 0)),
      tackles_won = as.integer(coalesce(wonTackle, 0)),
      interceptions = as.integer(coalesce(interception, 0)),
      clearances = as.integer(coalesce(totalClearance, 0)),
      fouls = as.integer(coalesce(fouls, 0)),
      was_fouled = as.integer(coalesce(wasFouled, 0)),
      duels_won = as.integer(coalesce(duelWon, 0)),
      duels_lost = as.integer(coalesce(duelLost, 0)),
      aerials_won = as.integer(coalesce(aerialWon, 0)),
      aerials_lost = as.integer(coalesce(aerialLost, 0)),
      touches = as.integer(coalesce(touches, 0)),
      dispossessed = as.integer(coalesce(dispossessed, 0)),
      saves = as.integer(coalesce(saves, 0)),
      yellows = as.integer(coalesce(yellowCard, 0)),
      reds = as.integer(coalesce(redCard, 0)),
      big_chances_created = as.integer(coalesce(bigChanceCreated, 0)),
      key_passes = as.integer(coalesce(totalAttAssist, 0))
    ) |>
    filter(minsPlayed > 0) |>
    # Club shards only: a tournament's size changes edition to edition (Euros
    # 15 -> 51 matches), so "fraction of the median" says nothing there.
    (\(d) if (drop_thin) drop_thin_seasons(d, paste0("match-stats-", code)) else d)() |>
    # season leads the sort and the file is written in 20,000-row groups
    # (pannadata#153): the blog reads one league's whole file (124,548 rows for
    # ENG) and mostly keeps the current season, so per-group min/max on season
    # lets a reader that asks for one season skip the rest. Within a season the
    # order is unchanged.
    arrange(season, match_id, team_name, desc(minsPlayed))
  match_stats <- add_xmetrics(match_stats, code)

  write_parquet(match_stats, paste0("blog/match-stats-", code, ".parquet"), chunk_size = 20000)
  cat(code, ":", nrow(match_stats), "rows,", length(unique(match_stats$season)), "seasons\n")
  rm(league_stats, match_stats); gc(verbose = FALSE)
  invisible(NULL)
}

for (comp in names(comp_to_code)) {
  build_shard(comp, comp_to_code[comp], drop_thin = TRUE)
}

# Club leagues with a shard but no BLOG_COMP_TO_CODE entry (pannadata#190):
# Belgium, Mexico, Saudi Arabia. Club shards, so thin early seasons are cut as
# above.
extra <- MATCH_STATS_EXTRA_COMP_TO_CODE
if (nzchar(only)) extra <- extra[extra %in% strsplit(only, ",")[[1]]]
for (comp in names(extra)) {
  build_shard(comp, extra[[comp]], drop_thin = TRUE)
}

# World Cup shard for the blog's WC Player Stats page (R2 key
# football/match-stats-WC.parquet). Deliberately NOT in BLOG_COMP_TO_CODE —
# that map also drives standings/chains steps where a tournament doesn't
# belong. Ships all WC seasons (historical + 2026); the blog page filters
# by match_date itself, so 2026 rows light up as the tournament is played.
if (!nzchar(only)) build_shard("World_Cup", "WC")

# Sibling tournament shards (pannadata#98 follow-through; blog consumption
# tracked in inthegame-blog#451). Same all-seasons pattern as the WC shard;
# codes match the game-logs league labels (EURO / Copa_America / AFCON) so
# box-score and value rows agree on naming. Coverage in opta_player_stats:
# Euros 2000-2024 (all 7), Copa 2001-2024 (9), AFCON 2002-2025 (13).
if (!nzchar(only)) {
  build_shard("UEFA_Euros", "EURO")
  build_shard("Copa_America", "Copa_America")
  build_shard("AFCON", "AFCON")
}
