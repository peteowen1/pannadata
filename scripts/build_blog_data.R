library(arrow)
library(dplyr)

# Shared blog league config (BLOG_COMP_EXCLUDE — comps we drop from blog outputs).
source("scripts/league_config.R")
source("scripts/quality_gates.R")
source("scripts/current_club.R")
source("scripts/returning.R")
source("scripts/m7b_age_project.R")

# Player ratings - latest season xRAPM + SPM
for (f in c("source/seasonal_xrapm.parquet", "source/seasonal_spm.parquet", "source/player_metadata.parquet")) {
  if (!file.exists(f)) stop("Required file not found: ", f, ". Check the 'Download source data' step.")
}
seasonal_xrapm <- read_parquet("source/seasonal_xrapm.parquet")
seasonal_spm <- read_parquet("source/seasonal_spm.parquet")
player_meta <- read_parquet("source/player_metadata.parquet")

# Validate required columns (explicit errors instead of cryptic stopifnot)
xrapm_required <- c("season_end_year", "player_name", "total_minutes", "xrapm", "offense", "defense")
xrapm_missing <- setdiff(xrapm_required, names(seasonal_xrapm))
if (length(xrapm_missing) > 0) stop("seasonal_xrapm missing columns: ", paste(xrapm_missing, collapse = ", "))

spm_required <- c("season_end_year", "total_minutes", "spm")
spm_missing <- setdiff(spm_required, names(seasonal_spm))
if (length(spm_missing) > 0) stop("seasonal_spm missing columns: ", paste(spm_missing, collapse = ", "))

meta_required <- c("player_name")
meta_missing <- setdiff(meta_required, names(player_meta))
if (length(meta_missing) > 0) stop("player_meta missing columns: ", paste(meta_missing, collapse = ", "))

# Ranks and percentiles over the players who HAVE the value. rank()'s default
# na.last = TRUE gives a missing value the highest rank, so the 11 players with
# no career Panna read as the 100th percentile (and pushed the real top player
# to 99.9) on 2026-10-20. Missing in, missing out; the denominator counts only
# the rated.
desc_rank <- function(x) as.integer(rank(-x, ties.method = "min", na.last = "keep"))
pct_rank <- function(x) round(100 * rank(x, ties.method = "min", na.last = "keep") / sum(!is.na(x)), 1)

# Determine join key: prefer player_id, fall back to player_name
has_player_id <- "player_id" %in% names(seasonal_xrapm) &&
  "player_id" %in% names(seasonal_spm) &&
  "player_id" %in% names(player_meta)
dedup_key <- if (has_player_id) "player_id" else "player_name"
cat("Join key:", dedup_key, "\n")

# The synthetic replacement-pool row (player_id "replacement", "Replacement
# Level") is in the seasonal files too, not only career_panna (filtered below).
# Its latest-season xrapm made it an ACTIVE row of ratings.parquet: the site's
# football ratings table counted it as player 4,503 of 4,503 with no Piero
# (2026-10-20). Drop it here, once, so every reader of these tables is clean.
is_replacement_row <- function(df) {
  # A missing column reads as "not the replacement row", never as a
  # zero-length mask (which would make df[!drop, ] return no rows at all).
  col <- function(c) if (c %in% names(df)) as.character(df[[c]]) else rep(NA_character_, nrow(df))
  id <- col("player_id"); nm <- col("player_name")
  (!is.na(id) & id == "replacement") | (!is.na(nm) & nm == "Replacement Level")
}
for (nm in c("seasonal_xrapm", "seasonal_spm")) {
  df <- get(nm)
  drop <- is_replacement_row(df)
  cat(sprintf("%s: dropped %d replacement-pool rows\n", nm, sum(drop)))
  assign(nm, df[!drop, , drop = FALSE])
}

# Career-trait Panna (decay-weighted multi-season xRAPM): the HEADLINE rating, distinct
# from the per-season `xrapm` (this season's contribution). See panna/CLAUDE_TODO_CAREER_PANNA.md.
career_path <- "source/career_panna.parquet"
if (!file.exists(career_path)) stop("Required file not found: ", career_path,
  ". Add career_panna.parquet (ratings-data release) to the 'Download source data' step.")
career_panna <- read_parquet(career_path)
career_missing <- setdiff(c(dedup_key, "panna", "panna_offense", "panna_defense"), names(career_panna))
if (length(career_missing) > 0) stop("career_panna missing columns: ", paste(career_missing, collapse = ", "))
# Sign-convention guard (panna#F1, 2026-09-07/11): a career_panna.parquet built before
# the 2026-09-04 positive=good flip -- or missing the tag entirely -- must not be read
# as if it were already flipped, or panna_defense ships inverted (elite defenders as
# the worst in the game). Mirrors panna's .assert_career_panna_sign_convention(); this
# script has no panna dependency, so the check is inlined rather than shared.
CAREER_PANNA_SIGN_CONVENTION <- "defense_positive_good"
if (!"sign_convention" %in% names(career_panna)) {
  stop("career_panna.parquet has no sign_convention column -- it predates the ",
       "sign-convention tagging (panna#F1). Regenerate it with panna's ",
       "data-raw/estimated-skills/09_career_panna.R.")
}
career_tag <- unique(career_panna$sign_convention)
if (!identical(career_tag, CAREER_PANNA_SIGN_CONVENTION)) {
  stop("career_panna.parquet is tagged '", career_tag, "', expected '",
       CAREER_PANNA_SIGN_CONVENTION, "' -- reading panna_defense under the wrong ",
       "sign convention silently inverts it.")
}
# Drop the synthetic replacement-pool row. rapm_matrix.R creates
# player_id == "replacement" to pool every <200-min player; it is a model
# artefact, not a person, and panna's own blog exporter drops it
# (10_export_blog_data.R:62, and panna/CLAUDE.md "Replacement Level filter at
# export"). career_panna.parquet is NOT filtered upstream the way the
# rapm_raw files below are, so without this it reaches the published blog
# file -- confirmed live 2026-09-12: "Replacement Level" was sitting in
# football/ratings.parquet on R2 with panna = -0.1486 and a nonsense
# 364,603-minute total, inside the ratings table the site ranks players from.
# Keyed on player_id where available (the id is literally "replacement");
# dedup_key can be player_name, where the same row reads "Replacement Level".
# replacement level, kept for the returning-player adjustment (scripts/returning.R) before the row is dropped
panna_replacement_level <- if ("player_id" %in% names(career_panna)) {
  career_panna$panna[career_panna$player_id == "replacement"]
} else numeric(0)
n_before <- nrow(career_panna)
career_panna <- if ("player_id" %in% names(career_panna)) {
  career_panna[career_panna$player_id != "replacement", , drop = FALSE]
} else {
  career_panna[career_panna$player_name != "Replacement Level", , drop = FALSE]
}
n_dropped <- n_before - nrow(career_panna)
if (n_dropped != 1L) {
  message("NOTE: expected exactly 1 replacement-pool row in career_panna, dropped ", n_dropped)
}

career <- career_panna |>
  group_by(.data[[dedup_key]]) |>
  slice_max(total_minutes, n = 1, with_ties = FALSE) |>
  ungroup() |>
  select(all_of(dedup_key), panna, panna_offense, panna_defense)

latest_season <- max(seasonal_xrapm$season_end_year)

xrapm <- seasonal_xrapm |>
  filter(season_end_year == latest_season) |>
  group_by(.data[[dedup_key]]) |>
  slice_max(total_minutes, n = 1, with_ties = FALSE) |>
  ungroup()

spm <- seasonal_spm |>
  filter(season_end_year == latest_season) |>
  group_by(.data[[dedup_key]]) |>
  slice_max(total_minutes, n = 1, with_ties = FALSE) |>
  ungroup() |>
  select(all_of(dedup_key), spm_overall = spm)

# Per-player EPR + PSR — latest weekly snapshot per player, from the opta-latest
# release (opta_epr_weekly.parquet / opta_psr_weekly.parquet). These feed the
# blog's "Piero" composite player rating (panna+EPR+PSR), the player-level
# analog of the team Tiento. OPTIONAL: join defensively so a missing/failed
# download degrades to NA (Piero renormalizes onto available components) rather
# than breaking the build. EPR weekly currently refreshes manually upstream, so
# it can lag — that's acceptable; PSR weekly refreshes on schedule.
load_latest_snapshot <- function(path, value_col) {
  if (!file.exists(path)) { cat("Optional source missing:", path, "-", value_col, "will be NA\n"); return(NULL) }
  df <- read_parquet(path)
  if (!all(c(dedup_key, value_col, "snapshot_date") %in% names(df))) {
    warning(path, " missing ", dedup_key, "/", value_col, "/snapshot_date - skipping"); return(NULL)
  }
  df |>
    filter(!is.na(.data[[dedup_key]])) |>
    group_by(.data[[dedup_key]]) |>
    slice_max(snapshot_date, n = 1, with_ties = FALSE) |>
    ungroup() |>
    select(all_of(dedup_key), all_of(value_col))
}
epr <- load_latest_snapshot("source/opta_epr_weekly.parquet", c("epr", "epr_offensive", "epr_defensive"))
psr <- load_latest_snapshot("source/opta_psr_weekly.parquet", c("psr", "osr", "dsr"))

# SPMR (decay-weighted SPM) — a CAREER file, not a weekly snapshot, so it loads
# like career_panna rather than through load_latest_snapshot(). Joined the
# blog's Piero composite 2026-09-15 at weight 0.20 after a W/D/L multinomial
# holdout ranked the four traits PSR > panna > SPMR > EPR and found the ladder
# panna .4 / PSR .3 / SPMR .2 / EPR .1 beat the shipped .5/.3/.2 in 5 of 5
# held-out seasons (t = -3.89) while putting THREE defenders in the top 50
# instead of two and keeping goalkeepers out entirely.
#
# Why SPMR earns a slot despite adding almost nothing on its own: it correlates
# 0.912 with panna, so it holds the panna-like structure that keeps keepers off
# the leaderboard while PSR supplies the prediction gain. An unconstrained
# optimum (PSR 0.7) scores better still but puts SIX keepers in the top 50.
# Evidence: pannaverse docs/reviews/PIERO-WEIGHTS-WITH-SPMR-2026-09-15.md.
#
# OPTIONAL like EPR/PSR, but the degradation is NOT silent: the Piero blend
# renormalizes over present metrics, so a missing SPMR silently reweights the
# other three to .53/.40/.13 -- a different rating under the same name. Say so
# loudly rather than shipping it unannounced.
SPMR_SIGN_CONVENTION <- "defense_positive_good"
spmr_path <- "source/career_spm.parquet"
spmr <- if (!file.exists(spmr_path)) {
  cat("::warning::career_spm.parquet ABSENT — Piero drops to panna/psr/epr and\n",
      "  renormalizes to ~.53/.40/.13, NOT the intended .4/.3/.2/.1 blend.\n", sep = "")
  NULL
} else {
  df <- read_parquet(spmr_path)
  need <- c(dedup_key, "spmr")
  if (!all(need %in% names(df))) {
    stop("career_spm.parquet missing ", paste(setdiff(need, names(df)), collapse = ", "))
  }
  # Same guard as career_panna: an untagged or wrongly-tagged file would ship
  # dspmr inverted. career_rapm.parquet shipped untagged AND inverted for 12
  # days (panna#F1) precisely because nothing asserted this.
  if (!"sign_convention" %in% names(df)) {
    stop("career_spm.parquet has no sign_convention column — regenerate it with ",
         "panna's data-raw/estimated-skills/09d_spmr.R.")
  }
  spmr_tag <- unique(df$sign_convention)
  if (!identical(spmr_tag, SPMR_SIGN_CONVENTION)) {
    stop("career_spm.parquet is tagged '", spmr_tag, "', expected '",
         SPMR_SIGN_CONVENTION, "' — reading dspmr under the wrong sign ",
         "convention silently inverts it.")
  }
  df |>
    filter(!is.na(.data[[dedup_key]]), .data[[dedup_key]] != "replacement") |>
    select(all_of(dedup_key), spmr, any_of(c("ospmr", "dspmr")))
}

# Raw (prior-free) RAPM — panna#165, Pete's transparency call: publish the
# un-shrunk signal alongside the shrunk xrapm/panna, clearly labelled so it
# can't be confused with either. Two OPTIONAL sources from the ratings-data
# release (panna's 09_export_ratings.R) — both already have the
# export-boundary conventions applied upstream (replacement-pool row
# dropped, defense flipped positive = good). Absent until build-blog-data.yml
# adds a download step for them (not yet wired — see panna#165 handoff), so
# this degrades gracefully to NA columns rather than failing the build.
#   source/seasonal_rapm_raw.parquet — per-season raw RAPM (same grain as xrapm)
#   source/pooled_rapm_raw.parquet   — pooled all-history raw RAPM (career grain)
seasonal_rapm_raw_path <- "source/seasonal_rapm_raw.parquet"
rapm_raw_seasonal <- NULL
if (file.exists(seasonal_rapm_raw_path)) {
  df <- read_parquet(seasonal_rapm_raw_path)
  req <- c("season_end_year", dedup_key, "rapm_raw", "rapm_raw_offense", "rapm_raw_defense", "total_minutes")
  if (all(req %in% names(df))) {
    rapm_raw_seasonal <- df |>
      filter(season_end_year == latest_season) |>
      group_by(.data[[dedup_key]]) |>
      slice_max(total_minutes, n = 1, with_ties = FALSE) |>
      ungroup() |>
      select(all_of(dedup_key), rapm_raw, rapm_raw_offense, rapm_raw_defense)
    cat("seasonal rapm_raw:", nrow(rapm_raw_seasonal), "players\n")
  } else {
    cat("seasonal_rapm_raw.parquet missing required columns - skipping\n")
  }
} else {
  cat("Optional source missing:", seasonal_rapm_raw_path, "- rapm_raw will be NA\n")
}

pooled_rapm_raw_path <- "source/pooled_rapm_raw.parquet"
rapm_raw_pooled <- NULL
if (file.exists(pooled_rapm_raw_path)) {
  df <- read_parquet(pooled_rapm_raw_path)
  req <- c(dedup_key, "rapm_raw", "rapm_raw_offense", "rapm_raw_defense", "total_minutes")
  if (all(req %in% names(df))) {
    rapm_raw_pooled <- df |>
      group_by(.data[[dedup_key]]) |>
      slice_max(total_minutes, n = 1, with_ties = FALSE) |>
      ungroup() |>
      select(all_of(dedup_key), rapm_raw_pooled = rapm_raw,
             rapm_raw_pooled_offense = rapm_raw_offense, rapm_raw_pooled_defense = rapm_raw_defense)
    cat("pooled rapm_raw:", nrow(rapm_raw_pooled), "players\n")
  } else {
    cat("pooled_rapm_raw.parquet missing required columns - skipping\n")
  }
} else {
  cat("Optional source missing:", pooled_rapm_raw_path, "- rapm_raw_pooled will be NA\n")
}

# Aggregate per-season EPV / WPA / PSV from per-match game-logs.parquet (if present).
# game-logs.parquet is downloaded into blog/ by the workflow before this script runs.
# We produce per-90 rates (to match the scale of panna/offense/defense) and join on dedup_key.
gl_path <- "blog/game-logs.parquet"
gl_extra <- NULL
gl_modal_pos <- NULL
if (file.exists(gl_path)) {
  game_logs <- read_parquet(gl_path)
  # Modal non-Substitute position from game logs (fallback for non-Big-5
  # players whose position is NA in player_meta).
  if (all(c(dedup_key, "position") %in% names(game_logs))) {
    gp_dt <- data.table::as.data.table(game_logs)[, .(
      .k = as.character(get(dedup_key)),
      .pos = trimws(as.character(position))
    )]
    gp_dt <- gp_dt[!is.na(.k) & !is.na(.pos) & nzchar(.pos) & .pos != "Substitute"]
    if (nrow(gp_dt) > 0L) {
      gp_cnt <- gp_dt[, .N, by = .(.k, .pos)]
      data.table::setorder(gp_cnt, .k, -N, .pos)
      gl_modal_pos <- unique(gp_cnt, by = ".k")[, .(.k, gl_pos = .pos)]
    }
  }
  # Transition shim (2026-07-07): panna_value -> piero_value column rename.
  # Tolerate an old-vintage game-logs parquet (pre-rename) so the blog build
  # never breaks on ordering between the panna deploy and parquet migration.
  if ("panna_value_p90" %in% names(game_logs) &&
      !"piero_value_p90" %in% names(game_logs)) {
    names(game_logs)[names(game_logs) == "panna_value_p90"] <- "piero_value_p90"
  }
  # Only pull columns that don't already exist in xrapm/spm (to avoid collisions).
  # panna/offense/defense/spm_overall/panna_percentile are excluded (those come from xrapm+spm).
  extra_cols <- intersect(
    c("epv_total",
      "epv_total_adj", "epv_offensive_adj", "epv_defensive_adj", "opp_adj",
      "epv_passing", "epv_shooting", "epv_dribbling",
      "epv_aerial", "epv_keeping", "epv_defending",
      "net_goals", "ng_offensive", "ng_defensive",
      "wpa_total", "wpa_as_actor", "wpa_as_receiver", "wpa_neutral",
      "psv", "osv", "dsv", "piero_value_p90",
      "gsaa", "goals_minus_xgot", "placement_added",
      "aerial_woe_per90", "aerial_poss_woe_per90",
      "takeon_woe_per90", "tackle_poss_woe_per90", "containment_woe_per90"),
    names(game_logs)
  )
  if (length(extra_cols) > 0 && dedup_key %in% names(game_logs) &&
      "total_minutes" %in% names(game_logs)) {
    gl_dt <- data.table::as.data.table(game_logs)
    # Columns already expressed as per-90 rates are averaged weighted by minutes
    # (over non-NA rows). Additive per-match credit columns are summed and
    # scaled to per-90 using the minutes of non-NA games.
    already_p90 <- intersect(
      c("piero_value_p90",
        "aerial_woe_per90", "aerial_poss_woe_per90",
        "takeon_woe_per90", "tackle_poss_woe_per90", "containment_woe_per90"),
      extra_cols
    )
    rate_cols <- setdiff(extra_cols, already_p90)
    min_cols <- paste0(".min_", rate_cols)
    agg <- if (length(rate_cols) > 0) {
      gl_dt[, c(
        lapply(.SD, \(x) sum(x, na.rm = TRUE)),
        stats::setNames(lapply(.SD, \(x) sum(total_minutes[!is.na(x)], na.rm = TRUE)),
                        min_cols)
      ), by = dedup_key, .SDcols = rate_cols]
    } else {
      unique(gl_dt[, ..dedup_key])
    }
    for (pcol in already_p90) {
      p_agg <- gl_dt[!is.na(get(pcol)), .(
        val = sum(get(pcol) * total_minutes, na.rm = TRUE) /
          pmax(sum(total_minutes, na.rm = TRUE), 1)
      ), by = dedup_key]
      data.table::setnames(p_agg, "val", pcol)
      agg <- merge(agg, p_agg, by = dedup_key, all.x = TRUE)
    }
    for (i in seq_along(rate_cols)) {
      col <- rate_cols[i]
      mins <- agg[[min_cols[i]]]
      data.table::set(
        agg, j = col,
        value = ifelse(mins > 0, round(agg[[col]] / mins * 90, 4), NA_real_)
      )
    }
    for (pcol in already_p90) {
      data.table::set(agg, j = pcol, value = round(agg[[pcol]], 4))
    }
    if (length(min_cols) > 0) agg[, (min_cols) := NULL]
    gl_extra <- as.data.frame(agg)
    cat("game-logs enrichment:", nrow(gl_extra), "players,",
        length(extra_cols), "columns\n")
  } else {
    cat("game-logs found but missing required columns — skipping EPV/WPA/PSV enrichment\n")
  }
} else {
  cat("game-logs.parquet not present — ratings will lack EPV/WPA/PSV columns\n")
}

n_before <- nrow(xrapm)
n_excl <- 0L  # players dropped by BLOG_COMP_EXCLUDE (set below); keeps fan-out check honest
# Select only columns from player_meta that aren't already in xrapm (plus the join key)
meta_cols <- c(dedup_key, setdiff(names(player_meta), c(names(xrapm), "player_name")))
enriched <- xrapm |>
  left_join(spm, by = dedup_key) |>
  left_join(player_meta |> select(any_of(meta_cols)), by = dedup_key)

if (!is.null(gl_extra)) {
  enriched <- left_join(enriched, gl_extra, by = dedup_key)
}
# Join career-trait Panna onto this season's players (each current player carries
# their career rating). Keyed unique by dedup_key, so row count is unchanged.
enriched <- left_join(enriched, career, by = dedup_key)

# EPR / PSR (optional — present only if the opta-latest snapshots downloaded).
if (!is.null(epr)) enriched <- left_join(enriched, epr, by = dedup_key)
if (!is.null(psr)) enriched <- left_join(enriched, psr, by = dedup_key)
if (!is.null(spmr)) enriched <- left_join(enriched, spmr, by = dedup_key)

# Raw RAPM (optional — present only if the ratings-data raw-RAPM files downloaded).
if (!is.null(rapm_raw_seasonal)) enriched <- left_join(enriched, rapm_raw_seasonal, by = dedup_key)
if (!is.null(rapm_raw_pooled)) enriched <- left_join(enriched, rapm_raw_pooled, by = dedup_key)

# Drop non-blog competitions (CAF_CL / Tunisian_Ligue_1) BEFORE ranking, so
# panna_rank + percentiles are computed over the blog pool only. `%in%` returns
# FALSE for NA league, so internationals / unmapped (NA league) are kept.
if ("league" %in% names(enriched)) {
  n_excl <- sum(enriched$league %in% BLOG_COMP_EXCLUDE, na.rm = TRUE)
  enriched <- enriched |> filter(!league %in% BLOG_COMP_EXCLUDE)
  cat("Excluded", n_excl, "players in non-blog comps:",
      paste(BLOG_COMP_EXCLUDE, collapse = ", "), "\n")
}

panna_ratings <- enriched |>
  # Season O/D split -> xrapm_offense/xrapm_defense; the career O/D (from the join)
  # becomes the headline offense/defense, matching `panna` = career.
  rename(xrapm_offense = offense, xrapm_defense = defense,
         offense = panna_offense, defense = panna_defense) |>
  mutate(
    # Ranks/percentiles are on the HEADLINE career Panna.
    panna_rank = desc_rank(panna),
    panna_percentile = pct_rank(panna)
  ) |>
  # Position-stratified ranks/percentiles. Allows the blog UI to compare
  # players against peers in the same position bucket (e.g. "Salah is the
  # 99th-percentile striker" rather than just "99th overall"). Resolves the
  # confusion users get when a winger like L. Diaz appears among "top
  # defenders" — that's a team-effect artefact of additive RAPM that goes
  # away once you compare wingers vs wingers. Players with NA position
  # (no main starting position recorded) get NA percentiles.
  group_by(position) |>
  mutate(
    panna_rank_position = ifelse(is.na(position), NA_integer_,
                                  desc_rank(panna)),
    panna_percentile_position = ifelse(is.na(position), NA_real_,
                                        pct_rank(panna)),
    offense_percentile_position = ifelse(is.na(position), NA_real_,
                                          pct_rank(offense)),
    defense_percentile_position = ifelse(is.na(position), NA_real_,
                                          pct_rank(defense))
  ) |>
  ungroup() |>
  select(
    panna_rank,
    # Opta player_id (UUID) — carried through so the blog can join players to
    # external registers (e.g. reep → Wikidata) by a stable ID instead of
    # fuzzy name matching, and route profiles by #id= rather than #name=.
    # any_of() so the build still works if a future source lacks it.
    any_of("player_id"),
    player_name, team, league, position,
    # Headline = career-trait Panna (career O/D); season xRAPM kept alongside.
    panna, offense, defense, spm_overall,
    # EPR/PSR trait ratings (latest weekly snapshot) — feed the blog's Piero
    # composite, plus their offense/defense splits (epr_offensive/epr_defensive
    # sum to epr; osr/dsr sum to psr, by construction upstream). any_of() so
    # the build still works if the snapshots are absent.
    any_of(c("epr", "psr", "epr_offensive", "epr_defensive", "osr", "dsr",
            "spmr", "ospmr", "dspmr")),
    xrapm, xrapm_offense, xrapm_defense,
    total_minutes,
    panna_percentile,
    panna_rank_position, panna_percentile_position,
    offense_percentile_position, defense_percentile_position,
    any_of(c(
      "epv_total",
      "epv_total_adj", "epv_offensive_adj", "epv_defensive_adj", "opp_adj",
      "epv_passing", "epv_shooting", "epv_dribbling",
      "epv_aerial", "epv_keeping", "epv_defending",
      "net_goals", "ng_offensive", "ng_defensive",
      "wpa_total", "wpa_as_actor", "wpa_as_receiver", "wpa_neutral",
      "psv", "osv", "dsv", "piero_value_p90",
      "gsaa", "goals_minus_xgot", "placement_added",
      "aerial_woe_per90", "aerial_poss_woe_per90",
      "takeon_woe_per90", "tackle_poss_woe_per90", "containment_woe_per90"
    )),
    # Raw (prior-free) RAPM — panna#165, transparency companion to
    # panna/xrapm/offense/defense above. any_of() so the build still works
    # before the ratings-data raw-RAPM files are wired into the download step.
    any_of(c("rapm_raw", "rapm_raw_offense", "rapm_raw_defense",
             "rapm_raw_pooled", "rapm_raw_pooled_offense", "rapm_raw_pooled_defense"))
  ) |>
  mutate(across(any_of(c("panna", "offense", "defense", "xrapm", "xrapm_offense",
                         "xrapm_defense", "spm_overall", "epr", "psr",
                         "epr_offensive", "epr_defensive", "osr", "dsr",
                         "spmr", "ospmr", "dspmr",
                         "rapm_raw", "rapm_raw_offense", "rapm_raw_defense",
                         "rapm_raw_pooled", "rapm_raw_pooled_offense", "rapm_raw_pooled_defense")),
                \(x) round(x, 4))) |>
  arrange(panna_rank)

na_spm <- sum(is.na(panna_ratings$spm_overall))
cat("SPM join:", nrow(panna_ratings) - na_spm, "/", nrow(panna_ratings),
    "matched (", round(100 * na_spm / nrow(panna_ratings), 1), "% missing)\n")
for (col in c("epr", "psr", "epr_offensive", "epr_defensive", "osr", "dsr",
              "spmr", "ospmr", "dspmr")) {
  if (col %in% names(panna_ratings)) {
    n_ok <- sum(!is.na(panna_ratings[[col]]))
    cat(toupper(col), "join:", n_ok, "/", nrow(panna_ratings),
        "matched (", round(100 * (1 - n_ok / nrow(panna_ratings)), 1), "% missing)\n")
  } else {
    cat(toupper(col), "absent — snapshot not downloaded; Piero will fall back to available components\n")
  }
}
# Minutes-gated drift companion: heavy-minutes players join SPM far more
# reliably than the tail, so a join-key drift spikes this rate toward 100%
# while structural growth moves it slowly. NOT a pure minutes gate — players
# in leagues without xmetrics features (the 2026-06 league additions) lack
# SPM at any minutes, hence the nonzero baseline.
heavy <- panna_ratings$total_minutes >= 900
na_spm_heavy <- sum(heavy & is.na(panna_ratings$spm_overall))
# The predicate and the reasoning behind its minimum sample live in
# scripts/quality_gates.R, where they can be tested without running the whole
# build. Short version: a rate needs a denominator big enough to be a rate, and
# on 2026-09-04 this one judged a sample of ONE and blocked publishing for
# three days. It is announced either way below — a silently skipped check is
# how a gate rots.
SPM_HEAVY_MIN_N <- 50
spm_heavy_rate <- na_spm_heavy / max(sum(heavy), 1)
cat("SPM join (900+ min):", sum(heavy) - na_spm_heavy, "/", sum(heavy),
    "matched (", round(100 * spm_heavy_rate, 1), "% missing)\n")
if (sum(heavy) < SPM_HEAVY_MIN_N) {
  cat("  NOTE: only", sum(heavy), "players at 900+ minutes (<", SPM_HEAVY_MIN_N,
      ") — the heavy-minutes drift gate is SKIPPED this run, which is expected",
      "at the start of a season. The global gate below still applies.\n")
}
stopifnot(
  nrow(panna_ratings) == n_before - n_excl,  # joins didn't fan out (allowing the excluded comps)
  nrow(panna_ratings) > 0,
  # Join-drift gates, not coverage targets: real drift looks like ~100% NA.
  # Measured baselines on 2026-06-11 (the day MLS/Liga MX/Argentina/Saudi
  # shipped): global 25.1% (mid-season calendar-year leagues carry many
  # players with xRAPM evidence but no SPM row), 900+-minutes 15.5%.
  # The global gate keeps no minimum: its denominator is every rated player,
  # which is in the thousands from the first matchweek, so it stays meaningful
  # when the heavy-minutes one cannot.
  na_spm / nrow(panna_ratings) < 0.4,
  spm_heavy_join_ok(sum(heavy), na_spm_heavy, min_n = SPM_HEAVY_MIN_N)
)

# ── Recover recently-active career players (bounded Option B) ─────────────────
# ratings.parquet's row set above is gated to the latest rated season, but the
# HEADLINE is the career trait — which exists whether or not a player logged a
# latest-season rated minute. So players injured / relegated / now in an
# untracked league (Lukaku, the WC squad's Group B) were dropped WITH their
# career rating. Re-add any career-rated player who appeared in ANY Opta-tracked
# match within RECENCY_DAYS, carrying their career panna/offense/defense/epr/psr
# but NA season columns, flagged by `last_rated_season` (membership in
# seasonal_xrapm = the authoritative staleness signal; no fragile comp list) and
# `last_match_date`. The active build + its join-drift gates above are untouched.
# See pannaverse/PIERO-POOL-INDEPENDENCE.md.
RECENCY_DAYS <- 548L  # ~18 months
lineups_path <- "source/opta_lineups.parquet"
lu_modal_pos <- NULL
if (file.exists(lineups_path)) {
  lu_schema_cols <- names(arrow::open_dataset(lineups_path))
  lu_want <- intersect(c(dedup_key, "match_date", "competition", "team_id", "team_name",
                         "position", "is_starter", "minutes_played"), lu_schema_cols)
  lu <- arrow::read_parquet(lineups_path, col_select = all_of(lu_want))
  lu <- as.data.frame(lu)
  lu[[dedup_key]] <- as.character(lu[[dedup_key]])
  # Modal non-Substitute position across ALL lineup seasons (covers calendar-year
  # leagues like MLS/Brazil/Argentina plus Saudi/Championship players missing from
  # player_meta). Prefers starting appearances, falls back to any non-Sub appearance.
  if ("position" %in% names(lu)) {
    lp_dt <- data.table::data.table(
      .k = lu[[dedup_key]],
      .pos = trimws(as.character(lu$position)),
      .st = if ("is_starter" %in% names(lu)) lu$is_starter %in% TRUE else TRUE
    )
    lp_dt <- lp_dt[!is.na(.k) & !is.na(.pos) & nzchar(.pos) & .pos != "Substitute"]
    if (nrow(lp_dt) > 0L) {
      lp_st <- lp_dt[.st == TRUE, .N, by = .(.k, .pos)]
      data.table::setorder(lp_st, .k, -N, .pos)
      lp_st1 <- unique(lp_st, by = ".k")[, .(.k, lu_pos = .pos)]
      lp_any <- lp_dt[, .N, by = .(.k, .pos)]
      data.table::setorder(lp_any, .k, -N, .pos)
      lp_any1 <- unique(lp_any, by = ".k")[, .(.k, lu_pos_any = .pos)]
      lu_modal_pos <- merge(lp_any1, lp_st1, by = ".k", all.x = TRUE)
      lu_modal_pos[, lu_pos := data.table::fcoalesce(lu_pos, lu_pos_any)]
      lu_modal_pos <- lu_modal_pos[, .(.k, lu_pos)]
    }
  }
  lu$match_date <- as.Date(substr(as.character(lu$match_date), 1, 10))
  lu <- lu[!is.na(lu$match_date), ]
  ref_date <- max(lu$match_date)
  # ref_date anchors the recency window ("today"). If the scrape stalls and the
  # newest lineup goes stale, the window silently slides — flag it loudly.
  if (as.numeric(Sys.Date() - ref_date) > 30)
    cat(sprintf("::warning::opta_lineups newest match_date %s is >30d old — recency window anchors on it, so it may be sliding\n",
                as.character(ref_date)))
  # last_match_date = the player's true most recent appearance in ANY competition
  # (the recency/staleness signal; gates the recovery window below).
  last_app <- lu |> group_by(.data[[dedup_key]]) |>
    summarise(last_match_date = max(match_date), .groups = "drop")
  # last_rated_league = the league of the player's most recent LEAGUE appearance —
  # i.e. "where the player plays now" (design call 2026-06-16), NOT the league of
  # their last xRAPM-rated season (seasonal_xrapm carries no league, so this is
  # reconstructed from opta_lineups, its only (player, match) -> competition map).
  # It need not agree with last_rated_season, which is sourced independently.
  #
  # Cups & national-team fixtures are EXCLUDED: a player's single most recent match
  # is frequently a cup tie (~29% of recovered players as measured 2026-06-16),
  # which would mislabel a La Liga regular as Copa_del_Rey. A competition counts as a
  # "league" if it is NOT matched by the cup/international blocklist regex below, OR
  # is explicitly whitelisted via BLOG_COMPS. Note: under current data the three
  # European club comps (UCL/UEL/Conference_League) already pass the negated-regex
  # test on their own — their scraper keys aren't cup-keyword strings — so the
  # BLOG_COMPS clause is a defensive guard (it would rescue them if a future scrape
  # renamed them to a *_Cup form, and rescues any new BLOG_COMP that collides with a
  # keyword), NOT the active mechanism for them today.
  #
  # The blocklist is a keyword regex SHIM. The authoritative type is Opta's
  # `competitionFormat` (Domestic league/cup/super cup, International cup), present
  # in the since-removed scripts/opta/all_competitions.json (see git history) - it covered only a minority of
  # our lineup comps, and the comprehensive opta_entitlement_catalog.csv lacks the
  # field. PROPER FIX: add competition_format to build_entitlement_catalog.py and
  # look it up here. Until then this is a best-effort blocklist validated against the
  # comp set as of 2026-06; extend it when a new domestic cup surfaces as a player's
  # last_rated_league (the classification counts logged below are the tripwire).
  cup_intl_rx <- paste0(
    "Cup|Kupa|Pokal|Coppa|Copa|Coupe|Taca|Taça|Beker|Trophy|Trophee|Trophée|Shield|Supercopa|",
    "Supercup|Super_Cup|Champions_League|CAF_CL|Confederation|Libertadores|",
    "Sudamericana|Qualifiers|World_Cup|AFCON|_America|Euros?$|Nations|Gold_Cup|",
    "Asian_Cup|Play_?[Oo]ff|Gulf_Champions|Friendl")   # Friendl: Intl_Friendlies is national-team (pannadata#234)
  is_league_comp <- lu$competition %in% BLOG_COMPS |
    !grepl(cup_intl_rx, lu$competition, ignore.case = TRUE)
  cat(sprintf("last_rated_league: %d competitions classified as leagues, %d as cup/intl (eyeball for a cup leaking through the shim)\n",
              length(unique(lu$competition[is_league_comp])),
              length(unique(lu$competition[!is_league_comp]))))
  last_league <- lu[is_league_comp, ] |> group_by(.data[[dedup_key]]) |>
    slice_max(match_date, n = 1, with_ties = FALSE) |> ungroup() |>
    select(all_of(dedup_key), last_rated_league = competition)
  last_app <- left_join(last_app, last_league, by = dedup_key)
  # latest DOMESTIC league appearance (European club comps excluded), for the club fallback
  # of players the squads feed does not list (pannadata#234; scripts/current_club.R)
  last_dom <- lu[is_league_comp & !lu$competition %in% c("UCL", "UEL", "Conference_League"), ] |>
    group_by(.data[[dedup_key]]) |>
    slice_max(match_date, n = 1, with_ties = FALSE) |> ungroup() |>
    select(all_of(dedup_key), last_dom_league = competition, last_dom_team_id = team_id, last_dom_date = match_date)
  last_app <- left_join(last_app, last_dom, by = dedup_key)
  # one name per club: the newest team_name Opta uses for each team_id (pannadata#234)
  club_names_by_id <- newest_name_by_id(lu)
  # distinct(), not unique(): on the 8.8M-row lineups unique() took 129 s and 4.9 GB of R heap,
  # distinct() 3 s and 0.55 GB, same 508,663 rows (measured 2026-11-17)
  club_lu <- dplyr::distinct(lu[, c("team_name", "competition", "team_id", "match_date")])
  # last_rated_season: authoritative — a player is "rated" in a season iff they
  # appear in seasonal_xrapm for it. Drift-proof (same data that built the rating).
  last_rated <- seasonal_xrapm |>
    mutate(.k = as.character(.data[[dedup_key]])) |>
    group_by(.k) |> summarise(last_rated_season = max(season_end_year), .groups = "drop") |>
    rename(!!dedup_key := .k)

  active_ids <- as.character(panna_ratings[[dedup_key]])
  panna_ratings[[dedup_key]] <- active_ids
  panna_ratings <- panna_ratings |>
    left_join(last_app, by = dedup_key) |>
    left_join(last_rated, by = dedup_key)

  # Recovered = career-rated, appeared within RECENCY_DAYS, not already active.
  career_all <- career_panna |>
    mutate(.k = as.character(.data[[dedup_key]])) |>
    group_by(.k) |> slice_max(total_minutes, n = 1, with_ties = FALSE) |> ungroup() |>
    transmute(!!dedup_key := .k, player_name,
              panna, offense = panna_offense, defense = panna_defense)
  recov <- career_all |>
    inner_join(last_app, by = dedup_key) |>
    filter(as.numeric(ref_date - last_match_date) <= RECENCY_DAYS,
           !.data[[dedup_key]] %in% active_ids) |>
    left_join(last_rated, by = dedup_key) |>
    left_join(player_meta |> select(any_of(c(dedup_key, "team", "league", "position"))),
              by = dedup_key)
  if (!is.null(epr)) recov <- left_join(recov, epr, by = dedup_key)
  if (!is.null(psr)) recov <- left_join(recov, psr, by = dedup_key)
  # spmr MUST be joined here too, not just on the active path. Recovered players
  # are the MAJORITY of the published pool (16,277 of 19,167 on the 2026-09-15
  # build), and Piero renormalizes over whichever metrics a row has -- so
  # omitting it here does not blank their Piero, it silently gives them a
  # DIFFERENT blend (~.53/.40/.13) from the active players' .4/.3/.2/.1. Two
  # Pieros in one file under one name, which is the exact divergence
  # pannaverse/docs/reviews/PIERO-POOL-INDEPENDENCE.md exists to prevent.
  if (!is.null(spmr)) recov <- left_join(recov, spmr, by = dedup_key)
  if ("league" %in% names(recov))   # honour BLOG_COMP_EXCLUDE for recovered too
    recov <- recov |> filter(is.na(league) | !league %in% BLOG_COMP_EXCLUDE)
  recov <- recov |> select(any_of(names(panna_ratings)))  # bind_rows NA-fills the rest
  # Round name-aligned on BOTH sides. A fixed 5-name LHS (`recov[, c(...5...)]`)
  # with a shorter intersect() RHS recycles BY POSITION in base R — when the
  # EPR/PSR snapshots are absent it would write panna/offense into the (created)
  # epr/psr columns, fabricating Piero inputs and corrupting the published
  # parquet. Use the same intersected set on both sides.
  round_cols <- intersect(c("panna","offense","defense","epr","psr",
                            "epr_offensive","epr_defensive","osr","dsr",
                            "spmr","ospmr","dspmr"), names(recov))
  recov[round_cols] <- lapply(round_cols, function(cc) round(recov[[cc]], 4))

  # Loud floor: 0 recovered means a player_id / match_date join drift (a real run
  # recovers ~thousands), not a green no-op. NA-league count surfaces a meta-join
  # drift (a spike = every recovered player lost its team/league, which would also
  # leak past the is.na(league) branch of the BLOG_COMP_EXCLUDE filter).
  if (nrow(recov) == 0L)
    cat("::warning::recency recovery matched 0 players — expected thousands; check player_id/match_date join drift\n")
  n_na_league <- if ("league" %in% names(recov)) sum(is.na(recov$league)) else nrow(recov)
  cat(sprintf("Recovered %d recently-active career players (<= %dd, season cols NA; %d NA-league)\n",
              nrow(recov), RECENCY_DAYS, n_na_league))
  # Own loud floor for last_rated_league: the n_na_league count above is a DIFFERENT
  # column (recov$league from player_meta), so it gives false reassurance here. A
  # recovered player whose every recent appearance was a cup → NA is legitimate, but
  # an ALL-NA result means the competition column or cup_intl_rx drifted (real
  # leagues excluded en masse) — surface that loudly, don't silently ship NA.
  if ("last_rated_league" %in% names(recov)) {
    n_na_rated_league <- sum(is.na(recov$last_rated_league))
    if (nrow(recov) > 0L && n_na_rated_league == nrow(recov))
      cat("::warning::every recovered player has NA last_rated_league — expected most to resolve to a league; check opta_lineups competition column / cup_intl_rx over-matching\n")
    cat(sprintf("  ... %d of %d recovered players have NA last_rated_league (all recent apps were cups/intl)\n",
                n_na_rated_league, nrow(recov)))
  }
  panna_ratings <- dplyr::bind_rows(panna_ratings, recov)

  # Backfill missing non-Big-5 / recovered position tags from modal lineup
  # position (all seasons, preferring starts) and game-log fallback BEFORE
  # computing position-stratified ranks and percentiles.
  if ("position" %in% names(panna_ratings)) {
    pos_chr <- trimws(as.character(panna_ratings$position))
    miss_pos <- is.na(pos_chr) | !nzchar(pos_chr) | pos_chr == "Substitute"
    n_miss_before <- sum(miss_pos)
    if (n_miss_before > 0L && (!is.null(lu_modal_pos) || !is.null(gl_modal_pos))) {
      keys_chr <- as.character(panna_ratings[[dedup_key]])
      fill_pos <- rep(NA_character_, nrow(panna_ratings))
      if (!is.null(lu_modal_pos)) {
        m_lu <- match(keys_chr, lu_modal_pos$.k)
        fill_pos <- lu_modal_pos$lu_pos[m_lu]
      }
      if (!is.null(gl_modal_pos)) {
        m_gl <- match(keys_chr, gl_modal_pos$.k)
        gl_fill <- gl_modal_pos$gl_pos[m_gl]
        fill_pos[is.na(fill_pos)] <- gl_fill[is.na(fill_pos)]
      }
      can_fill <- miss_pos & !is.na(fill_pos)
      if (any(can_fill)) {
        panna_ratings$position[can_fill] <- fill_pos[can_fill]
      }
      n_miss_after <- sum(is.na(panna_ratings$position) | !nzchar(trimws(as.character(panna_ratings$position))) |
                          panna_ratings$position == "Substitute")
      cat(sprintf("Position backfill: NA/Sub positions reduced %d -> %d (%.1f%% -> %.1f%%; filled %d from lineups/game-logs)\n",
                  n_miss_before, n_miss_after,
                  100 * n_miss_before / nrow(panna_ratings),
                  100 * n_miss_after / nrow(panna_ratings),
                  sum(can_fill)))
    }
  }

  # Recompute ranks/percentiles over the UNION (headline career panna).
  panna_ratings <- panna_ratings |>
    mutate(is_active = !is.na(xrapm),
           panna_rank = desc_rank(panna),
           panna_percentile = pct_rank(panna)) |>
    group_by(position) |>
    mutate(panna_rank_position = ifelse(is.na(position), NA_integer_,
                                        desc_rank(panna)),
           panna_percentile_position = ifelse(is.na(position), NA_real_,
                                        pct_rank(panna)),
           offense_percentile_position = ifelse(is.na(position), NA_real_,
                                        pct_rank(offense)),
           defense_percentile_position = ifelse(is.na(position), NA_real_,
                                        pct_rank(defense))) |>
    ungroup() |>
    arrange(panna_rank)
} else {
  # The recovery is now part of ratings.parquet's contract (~half the rows), and
  # opta_lineups arrives via a continue-on-error release download — so absence is
  # a real, reachable infra failure, NOT a benign skip. Annotate loudly and keep
  # the published schema stable (is_active / last_rated_season / last_rated_league
  # / last_match_date present regardless) so downstream blog code never sees the
  # columns vanish.
  cat("::warning::source/opta_lineups.parquet absent — shipping LATEST-SEASON pool only; the recently-active career players are NOT recovered (ratings.parquet ~half its intended size this run)\n")
  panna_ratings$is_active         <- TRUE
  panna_ratings$last_match_date   <- as.Date(NA)
  panna_ratings$last_rated_league <- NA_character_
  if (!"last_rated_season" %in% names(panna_ratings))
    panna_ratings$last_rated_season <- latest_season
  if ("position" %in% names(panna_ratings) && !is.null(gl_modal_pos)) {
    pos_chr <- trimws(as.character(panna_ratings$position))
    miss_pos <- is.na(pos_chr) | !nzchar(pos_chr) | pos_chr == "Substitute"
    if (any(miss_pos)) {
      m_gl <- match(as.character(panna_ratings[[dedup_key]]), gl_modal_pos$.k)
      fill_gl <- gl_modal_pos$gl_pos[m_gl]
      can_fill <- miss_pos & !is.na(fill_gl)
      if (any(can_fill)) {
        panna_ratings$position[can_fill] <- fill_gl[can_fill]
        panna_ratings <- panna_ratings |>
          group_by(position) |>
          mutate(panna_rank_position = ifelse(is.na(position), NA_integer_, desc_rank(panna)),
                 panna_percentile_position = ifelse(is.na(position), NA_real_, pct_rank(panna)),
                 offense_percentile_position = ifelse(is.na(position), NA_real_, pct_rank(offense)),
                 defense_percentile_position = ifelse(is.na(position), NA_real_, pct_rank(defense))) |>
          ungroup()
        cat(sprintf("Position backfill (game-logs only): filled %d NA/Sub positions\n", sum(can_fill)))
      }
    }
  }
}

# Current club membership (pannadata#123 / inthegame-blog#566): player_meta's
# team/league is wherever a player was LAST RATED, so it reads end-of-season —
# Salah still "Liverpool", Bruno Guimaraes still "Newcastle" — for weeks after
# a real transfer, exactly when it matters most. squads.parquet (built daily by
# scripts/opta/build_squads.py from Opta's live squads feed) answers "who is
# at this club right now" directly, keyed on the same player_id. Coverage was
# Big-5 only at #123's original ship; widened to every domestic league panna
# rates a player in (49 leagues) 2026-08-29 (pannadata#132), after Salah's own
# real move (to Trabzonspor, Turkish Süper Lig) showed the Big-5-only version
# still couldn't catch a departure TO a covered-but-non-Big-5 league. Applied
# here, AFTER the recovery bind_rows above, so it covers BOTH populations in
# panna_ratings — the active season-rated pool and the ~half of rows that come
# from recently-active-but-under-minuted recovery, which is exactly the
# profile of a player who just transferred and hasn't logged minutes at the
# new club yet (review finding on the first version of this fix, which only
# touched the active pool). A player outside squads.parquet's coverage (a
# league panna doesn't rate players in at all, or genuinely retired/departed
# football) or missing from this run's feed simply keeps the prior value —
# never worse than before.
squads_path <- "source/squads.parquet"
if (file.exists(squads_path) && dedup_key == "player_id") {
  squads <- read_parquet(squads_path) |>
    mutate(player_id = as.character(player_id)) |>
    # Widened to 49 domestic leagues (pannadata#132), including
    # Tunisian_Ligue_1 -- one of the two comps BLOG_COMP_EXCLUDE drops
    # earlier (line ~229/434) for ~0% skills coverage / blank leaderboard
    # rows. Before the widening this override could only ever write a
    # non-excluded league (Big-5-only squads.parquet never emitted
    # Tunisian_Ligue_1), so this filter was unreachable dead code; now a
    # player whose CURRENT squad is in an excluded league must be filtered
    # here too, or the earlier BLOG_COMP_EXCLUDE filtering gets silently
    # undone by this override running after it.
    filter(!league %in% BLOG_COMP_EXCLUDE) |>
    select(player_id, squad_team = team, squad_league = league, squad_team_id = team_id)
  panna_ratings <- panna_ratings |>
    mutate(player_id = as.character(.data[[dedup_key]]))
  n_from_squads <- sum(panna_ratings$player_id %in% squads$player_id)
  in_squads_vec <- panna_ratings$player_id %in% squads$player_id
  panna_ratings <- panna_ratings |>
    left_join(squads, by = "player_id") |>
    mutate(
      team = ifelse(!is.na(squad_team), squad_team, team),
      league = ifelse(!is.na(squad_league), squad_league, league)
    ) |>
    select(-squad_team, -squad_league)
  cat("Current squads: overrode team/league for", n_from_squads,
      "of", nrow(panna_ratings), "players (source/squads.parquet)\n")
} else {
  cat("::warning::source/squads.parquet absent or dedup_key != player_id — team/league fall back to the latest league appearance / end-of-last-rated-season (pannadata#123)\n")
  in_squads_vec <- rep(FALSE, nrow(panna_ratings))
  panna_ratings$squad_team_id <- NA_character_
  squads_missing <- TRUE   # in_club_squad ships NA (unknown), not FALSE
}
# Players the squads feed does not list: club and league of their latest LEAGUE appearance
# if it is recent, then one name per club (pannadata#234; see scripts/current_club.R).
if (exists("club_names_by_id") && "last_dom_team_id" %in% names(panna_ratings)) {
  panna_ratings$in_squads <- in_squads_vec
  panna_ratings <- apply_last_league_club(panna_ratings, club_names_by_id, ref_date,
                                          exclude_leagues = BLOG_COMP_EXCLUDE)
  cf <- attr(panna_ratings, "club_fallback")
  cat(sprintf("Not in squads: %d with a domestic league appearance in the last 180 days, %d given its club/league, %d of those changed\n",
              cf[["eligible"]], cf[["applied"]], cf[["changed"]]))
  panna_ratings <- canonical_club_names(panna_ratings, club_lu, club_names_by_id)
  cat(sprintf("Club names: %d rows renamed to the club's newest Opta name\n", attr(panna_ratings, "club_renamed")))
  panna_ratings$in_squads <- NULL
  rm(club_lu)
}
panna_ratings$last_dom_league <- NULL   # working columns, not published
panna_ratings$last_dom_team_id <- NULL
panna_ratings$last_dom_date <- NULL

# ── M7b_EMALag_PooledAge inactivity projection + Unbiased EMA-Lag age delta (panna#581) ─
# Applied BEFORE Piero and final ranking so inactive/layoff players shrink
# smoothly toward replacement (using cross-league opta_lineups W_last &
# last_match_date so cross-league transfers never suffer fake gaps) and receive
# the OOS-validated additive Unbiased EMA-Lag concave age delta
# `mu_age(age_as_of) - mu_age_ema` (peak = 25.6, DOB from
# source/opta_players.parquet; graceful fallback to gap-only when mu_age_ema is
# unavailable, and 0 delta when DOB is missing).
m7b_age_delta <- rep(0, nrow(panna_ratings))
if (exists("lu") && exists("ref_date") && "last_match_date" %in% names(panna_ratings) &&
    dedup_key == "player_id") {
  dob_path <- "source/opta_players.parquet"
  dob_df <- if (file.exists(dob_path)) {
    as.data.frame(read_parquet(dob_path, col_select = any_of(c("player_id", "dob", "date_of_birth"))))
  } else {
    cat("::warning::source/opta_players.parquet absent — M7b age delta will be 0 (inactivity decay still applied)\n")
    NULL
  }
  w_last_dt <- compute_lineup_w_last(lu, ref_date, dob_df = dob_df)
  gl_mu_ema_dt <- if (exists("game_logs") && !is.null(dob_df) &&
                      all(c("player_id", "match_date") %in% names(game_logs))) {
    compute_player_mu_age_ema(game_logs, dob_df = dob_df, ref_date = ref_date)
  } else {
    NULL
  }
  m7b <- compute_m7b_age_factors(
    player_id = panna_ratings$player_id,
    last_match_date = panna_ratings$last_match_date,
    ref_date = ref_date,
    w_last_dt = w_last_dt,
    dob_df = dob_df,
    mu_age_ema_dt = gl_mu_ema_dt,
    age_mode = "ema_lag"
  )
  sh <- m7b$shrink
  m7b_age_delta <- m7b$age_delta

  # Helper: shrink (total, off, def) toward replacement mean (split 65/35)
  # preserving total == off + def identically after 4dp rounding, then
  # optionally add age_delta.
  .apply_m7b_triple <- function(df, tot_col, off_col, def_col, mu_repl, delta = NULL, off_share = 0.65) {
    if (!tot_col %in% names(df)) return(df)
    has_split <- all(c(off_col, def_col) %in% names(df))
    if (has_split) {
      off_r <- off_share * mu_repl
      def_r <- (1 - off_share) * mu_repl
      o_new <- off_r + sh * (df[[off_col]] - off_r)
      d_new <- def_r + sh * (df[[def_col]] - def_r)
      tot_fb <- mu_repl + sh * (df[[tot_col]] - mu_repl)
      if (!is.null(delta)) {
        o_new <- o_new + off_share * delta
        d_new <- d_new + (1 - off_share) * delta
        tot_fb <- tot_fb + delta
      }
      o_r <- round(o_new, 4)
      d_r <- round(d_new, 4)
      both_ok <- is.finite(o_r) & is.finite(d_r)
      df[[off_col]] <- o_r
      df[[def_col]] <- d_r
      df[[tot_col]] <- ifelse(both_ok, round(o_r + d_r, 4), round(tot_fb, 4))
    } else {
      v_new <- mu_repl + sh * (df[[tot_col]] - mu_repl)
      if (!is.null(delta)) v_new <- v_new + delta
      df[[tot_col]] <- round(v_new, 4)
    }
    df
  }

  .repl_mean <- function(x) {
    v <- x[is.finite(x)]
    if (!length(v)) return(0)
    mean(v) - stats::sd(v)
  }

  sd_panna <- stats::sd(panna_ratings$panna[is.finite(panna_ratings$panna)])
  if (!is.finite(sd_panna) || sd_panna <= 0) sd_panna <- 0.0374

  # 1. Career Panna (uses calibrated FOOTBALL_M7B_MU_REPL = -0.03787 + Unbiased EMA-Lag age delta)
  panna_ratings <- .apply_m7b_triple(
    panna_ratings, "panna", "offense", "defense",
    mu_repl = FOOTBALL_M7B_MU_REPL, delta = m7b_age_delta
  )
  # 2. EPR (goals/90 scale: shrink + additive age delta, matching calculate_epr(apply_age=TRUE))
  if ("epr" %in% names(panna_ratings)) {
    panna_ratings <- .apply_m7b_triple(
      panna_ratings, "epr", "epr_offensive", "epr_defensive",
      mu_repl = .repl_mean(panna_ratings$epr), delta = m7b_age_delta
    )
  }
  # 3. PSR and SPMR: apply M7b inactivity shrinkage + SD-aligned concave age delta
  # so all four Piero components share the same z-space age shift and Piero stays
  # a pure function of (panna, psr, spmr, epr) via piero_reference.json.
  if ("psr" %in% names(panna_ratings)) {
    sd_psr <- stats::sd(panna_ratings$psr[is.finite(panna_ratings$psr)])
    psr_delta <- if (is.finite(sd_psr) && sd_psr > 0) (sd_psr / sd_panna) * m7b_age_delta else NULL
    panna_ratings <- .apply_m7b_triple(
      panna_ratings, "psr", "osr", "dsr",
      mu_repl = .repl_mean(panna_ratings$psr), delta = psr_delta
    )
  }
  if ("spmr" %in% names(panna_ratings)) {
    sd_spmr <- stats::sd(panna_ratings$spmr[is.finite(panna_ratings$spmr)])
    spmr_delta <- if (is.finite(sd_spmr) && sd_spmr > 0) (sd_spmr / sd_panna) * m7b_age_delta else NULL
    panna_ratings <- .apply_m7b_triple(
      panna_ratings, "spmr", "ospmr", "dspmr",
      mu_repl = .repl_mean(panna_ratings$spmr), delta = spmr_delta
    )
  }

  # Recompute headline Panna ranks/percentiles after M7b + age projection
  panna_ratings <- panna_ratings |>
    mutate(
      panna_rank = desc_rank(panna),
      panna_percentile = pct_rank(panna)
    ) |>
    group_by(position) |>
    mutate(
      panna_rank_position = ifelse(is.na(position), NA_integer_, desc_rank(panna)),
      panna_percentile_position = ifelse(is.na(position), NA_real_, pct_rank(panna)),
      offense_percentile_position = ifelse(is.na(position), NA_real_, pct_rank(offense)),
      defense_percentile_position = ifelse(is.na(position), NA_real_, pct_rank(defense))
    ) |>
    ungroup() |>
    arrange(panna_rank)

  u21_mask <- is.finite(m7b$age_now) & m7b$age_now < 21
  o36_mask <- is.finite(m7b$age_now) & m7b$age_now >= 36
  cat(sprintf(
    "M7b_EMALag_PooledAge: ref %s | DOB %d/%d (%.1f%%) | EMA-lag %d | >180d %d (shrink %.3f, delta %+.5f) | U21 delta %+.5f | 36+ delta %+.5f\n",
    as.character(ref_date), m7b$n_dob, nrow(panna_ratings),
    100 * m7b$n_dob / nrow(panna_ratings),
    m7b$n_ema_lag,
    sum(m7b$days_inactive > 180),
    mean(sh[m7b$days_inactive > 180], na.rm = TRUE),
    mean(m7b_age_delta[m7b$days_inactive > 180], na.rm = TRUE),
    mean(m7b_age_delta[u21_mask], na.rm = TRUE),
    mean(m7b_age_delta[o36_mask], na.rm = TRUE)
  ))
}

# ── Piero: pool-independent composite player rating ──────────────────────────
# Faithful R port of inthegame-blog/football/player-rating.js
# `computePlayerRating(rows, { scaleTo: "panna" })`. Computed ONCE here over the
# canonical reference population (the full rated pool in ratings.parquet) and
# shipped as a `piero` column, so the blog reads it directly instead of
# recomputing pool-relative z-scores per page (which made the SAME player show
# different Piero on the player vs World Cup pages — see the rationale doc
# pannaverse/PIERO-POOL-INDEPENDENCE.md in the parent repo).
#
# Method (mirrors the JS exactly):
#   weights panna 0.4 / psr 0.3 / spmr 0.2 / epr 0.1 (see PIERO_WEIGHTS below)
#   1. per-metric POPULATION mean/sd over finite values (sd <- 1 if degenerate)
#   2. z_m = (value - mu_m) / sd_m  (NA where the metric is missing)
#   3. blend = sum(w_m * z_m) / sum(w_m) over the metrics PRESENT for that row
#      (weights renormalize on gaps; a panna-only player gets blend = z_panna)
#   4. blend POPULATION mean/sd over finite blends
#   5. piero = ((blend - mu_blend)/sd_blend) * sd_panna + mu_panna, rounded 4dp
# `panna` here is the CAREER trait (never the season xrapm) — guaranteed because
# panna_ratings$panna is the career column assembled above.
# Weights re-derived 2026-09-15 against W/D/L multinomial log-loss with
# elo_diff present, walk-forward over held-out seasons 2022-2026 (27,113
# matches). Beat the previous .5/.3/.2 in 5 of 5 seasons (t = -3.89) and puts
# three defenders in the top 50 instead of two, with no goalkeepers.
# Full grid, the rejected alternatives and the ranking evidence:
# pannaverse docs/reviews/PIERO-WEIGHTS-WITH-SPMR-2026-09-15.md
PIERO_WEIGHTS <- c(panna = 0.4, psr = 0.3, spmr = 0.2, epr = 0.1)
piero_metrics <- names(PIERO_WEIGHTS)

# Population mean/sd over finite values; sd falls back to 1 (matches JS meanSd:
# empty -> {mu:0, sd:1}; sd uses /N, and `|| 1` makes a zero/degenerate sd -> 1).
.piero_mean_sd <- function(x) {
  v <- x[is.finite(x)]
  if (length(v) == 0L) return(c(mu = 0, sd = 1))
  mu <- mean(v)
  sd <- sqrt(mean((v - mu)^2))           # population sd (/N), as in the JS
  if (!is.finite(sd) || sd == 0) sd <- 1
  c(mu = mu, sd = sd)
}

# Only the rows that survive into the published parquet form the reference pool.
piero_present <- piero_metrics[piero_metrics %in% names(panna_ratings)]
piero_stat <- lapply(piero_present, function(m) .piero_mean_sd(panna_ratings[[m]]))
names(piero_stat) <- piero_present

# Per-metric z matrix (NA where the metric column is absent or value missing).
piero_z <- vapply(piero_metrics, function(m) {
  if (!m %in% piero_present) return(rep(NA_real_, nrow(panna_ratings)))
  (panna_ratings[[m]] - piero_stat[[m]]["mu"]) / piero_stat[[m]]["sd"]
}, numeric(nrow(panna_ratings)))
# vapply drops to a vector when nrow == 1; force a matrix so the rowSums work.
if (is.null(dim(piero_z))) piero_z <- matrix(piero_z, nrow = nrow(panna_ratings),
                                             dimnames = list(NULL, piero_metrics))

# Renormalized weighted z-blend per row.
w_vec  <- PIERO_WEIGHTS[piero_metrics]
w_mat  <- matrix(w_vec, nrow = nrow(piero_z), ncol = length(w_vec), byrow = TRUE)
have   <- is.finite(piero_z)
acc    <- rowSums(ifelse(have, w_mat * piero_z, 0))
sw     <- rowSums(ifelse(have, w_mat, 0))
piero_blend <- ifelse(sw > 0, acc / sw, NA_real_)

# Standardize the blend, then map onto panna's own mean/sd ("panna" scale).
blend_stat <- .piero_mean_sd(piero_blend)
panna_stat <- if ("panna" %in% names(piero_stat)) piero_stat[["panna"]] else c(mu = 0, sd = 1)
piero <- round(((piero_blend - blend_stat["mu"]) / blend_stat["sd"]) *
                 panna_stat["sd"] + panna_stat["mu"], 4)
panna_ratings$piero <- unname(piero)

cat("Piero:", sum(!is.na(panna_ratings$piero)), "/", nrow(panna_ratings),
    "players rated (coverage:",
    paste(sprintf("%s %d", piero_present,
                  vapply(piero_present, function(m) sum(is.finite(panna_ratings[[m]])), integer(1))),
          collapse = ", "), ")\n")

# Loud floor on per-metric coverage over the FINAL pool (post-recovery).
# The line above already PRINTED that spmr covered 2,754 of 19,167 on the
# 2026-09-15 build and nobody acted on it -- a printed diagnostic is not a
# check. Because the blend renormalizes over present metrics, thin coverage
# does not blank Piero, it silently gives most of the pool a DIFFERENT
# weighting from the rest. The active-vs-recovered split is how this happens:
# the coverage report further up runs BEFORE the recency recovery binds
# thousands more rows, so a metric joined only on the active path looks fine
# there and is mostly absent here.
thin_metrics <- character(0)
for (m in piero_present) {
  cov_frac <- sum(is.finite(panna_ratings[[m]])) / nrow(panna_ratings)
  if (!piero_metric_coverage_ok(cov_frac)) {
    rest <- setdiff(piero_present, m)
    eff <- round(100 * PIERO_WEIGHTS[rest] / sum(PIERO_WEIGHTS[rest]))
    cat(sprintf(paste0("::error::Piero metric '%s' covers only %.1f%% of the final ",
                       "pool -- the other %.0f%% of players blend at %s instead of the ",
                       "intended weights. Check '%s' is joined on the RECOVERY path ",
                       "too, not just the active one.
"),
                m, 100 * cov_frac, 100 * (1 - cov_frac),
                paste(sprintf("%s %d%%", names(eff), eff), collapse = "/"), m))
    thin_metrics <- c(thin_metrics, m)
  }
}
# A printed diagnostic is not a check (this file's own history, 2026-09-15:
# spmr covered 2,754 of 19,167 and the build stayed green). Actually stop.
if (length(thin_metrics) > 0) {
  stop("Piero metric(s) below the coverage floor: ", paste(thin_metrics, collapse = ", "),
       " -- see the ::error:: annotation(s) above for the fix.")
}

# Persist the reference constants so the WC squads build (panna step 12) can
# recompute Piero for the rare squad players absent from ratings.parquet using
# the SAME population stats (NEVER the squad pool's own stats — that reproduces
# the divergence bug). Squad players present in ratings.parquet get piero via a
# left join on player_id instead (identical number for free).
piero_reference <- list(
  weights = as.list(PIERO_WEIGHTS),
  metrics = lapply(piero_present, function(m) {
    list(mean = unname(piero_stat[[m]]["mu"]), sd = unname(piero_stat[[m]]["sd"]))
  }),
  blend = list(mean = unname(blend_stat["mu"]), sd = unname(blend_stat["sd"])),
  panna = list(mean = unname(panna_stat["mu"]), sd = unname(panna_stat["sd"])),
  n_reference = nrow(panna_ratings),
  built_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC")
)
names(piero_reference$metrics) <- piero_present

dir.create("blog", showWarnings = FALSE)
if (requireNamespace("jsonlite", quietly = TRUE)) {
  jsonlite::write_json(piero_reference, "blog/piero_reference.json",
                       auto_unbox = TRUE, pretty = TRUE, digits = 10)
  cat("Piero reference constants written to blog/piero_reference.json\n")
} else {
  # jsonlite absent: the `piero` column still ships (it needs no JSON); only the
  # WC-squad recompute-from-reference fallback loses its constants source.
  warning("jsonlite not installed — skipping blog/piero_reference.json (piero column still written)")
}

# It has leaked in twice by different routes (career_panna 2026-09-12, the
# latest-season xrapm 2026-10-20), so check the output, not just the inputs.
if (any(is_replacement_row(panna_ratings))) {
  stop("the replacement-pool row reached ratings.parquet; it is a model artefact, not a player")
}
# Returning players (panna#497, pannadata#232; scripts/returning.R). `panna_returning` = Panna keeping
# (1 - 0.25 * rust) of the lead over replacement, where rust rises with the club matches he missed (an unused-sub
# game counts 0.75) and drains to 0 over his first 1,800 minutes back (no cliffs; Pete 2026-11-17). `returning` = the page tag: discount of 20% or more
# (display only; the number itself has no threshold). `days_out` / `club_matches_missed` describe that absence.
# For the team page; `panna` itself is unchanged.
RETURNING_TAG_MIN_DISCOUNT <- 0.20   # Pete 2026-11-18: tags ~25% of squad players
if (file.exists(lineups_path) && dedup_key == "player_id" && length(panna_replacement_level) == 1L &&
    is.finite(panna_replacement_level)) {
  ret_cut <- as.character(ref_date - 1095)   # computed outside the arrow query (arrow cannot evaluate it inside)
  lu_ret <- as.data.frame(arrow::open_dataset(lineups_path) |>
    dplyr::filter(match_date >= ret_cut) |>
    dplyr::select(player_id, team_id, match_id, match_date, minutes_played) |> dplyr::collect())
  rst <- returner_rust(lu_ret, ref_date + 1)   # as at the day after the newest lineup: every match counts
  # Availability (pannadata#232): in the club's current squads feed, and match-day squads (started or bench) in the
  # club's last 3 matches, all competitions. Keyed on the squads feed's team_id, never on team names.
  panna_ratings$in_club_squad <- if (exists("squads_missing")) NA else !is.na(panna_ratings$squad_team_id)
  lu3 <- data.table::as.data.table(lu_ret)[, .(team_id, match_id, md = substr(as.character(match_date), 1, 10), player_id)]
  clubm <- unique(lu3[team_id %in% panna_ratings$squad_team_id, .(team_id, match_id, md)])
  data.table::setorder(clubm, team_id, -md)
  last3 <- clubm[, head(.SD, 3), by = team_id]
  inm <- unique(lu3[last3[, .(team_id, match_id)], on = .(team_id, match_id), nomatch = NULL][, .(team_id, player_id, match_id)])
  cnt <- inm[, .(n = .N), by = .(team_id, player_id)]
  key_r <- paste(panna_ratings$squad_team_id, panna_ratings$player_id)
  n3 <- cnt$n[match(key_r, paste(cnt$team_id, cnt$player_id))]
  # A club with fewer than 3 matches in the lineup feed (none, a newly promoted side, a cup-only week) has no "last 3"
  # to be absent from, so its players get NA, not 0 (pannadata#240). Only a club with 3 matches can say "in none".
  club_nm <- last3[, .(nm = .N), by = team_id]
  nm_r <- club_nm$nm[match(as.character(panna_ratings$squad_team_id), as.character(club_nm$team_id))]
  nm_r[is.na(nm_r)] <- 0L
  has3 <- panna_ratings$in_club_squad %in% TRUE & nm_r >= 3L
  panna_ratings$squads_last3 <- ifelse(has3, data.table::fcoalesce(as.integer(n3), 0L), NA_integer_)
  thin_clubs <- unique(panna_ratings$squad_team_id[panna_ratings$in_club_squad %in% TRUE & nm_r < 3L])
  cat(sprintf("Availability: %d of %d in a current club squad; of those, %d in none of the club's last 3 match-day squads (%d clubs)\n",
              sum(panna_ratings$in_club_squad, na.rm = TRUE), nrow(panna_ratings),
              sum(panna_ratings$squads_last3 == 0L, na.rm = TRUE), data.table::uniqueN(last3$team_id)))
  cat(sprintf("Availability: %d squad clubs have fewer than 3 matches in the lineup feed; squads_last3 is NA for their %d players\n",
              length(thin_clubs), sum(panna_ratings$in_club_squad %in% TRUE & nm_r < 3L)))
  rm(lu_ret, lu3, clubm, last3, inm, cnt, club_nm, nm_r, has3, thin_clubs)
  m_ret <- match(as.character(panna_ratings$player_id), rst$player_id)
  rust <- data.table::fcoalesce(rst$rust[m_ret], 0)
  panna_ratings$panna_returning <- round(returner_adjusted_panna(panna_ratings$panna, panna_replacement_level, rust), 4)
  panna_ratings$returning <- 0.25 * rust >= RETURNING_TAG_MIN_DISCOUNT   # 0.25 = returner_adjusted_panna()'s max_discount
  panna_ratings$days_out <- ifelse(panna_ratings$returning, rst$days_out[m_ret], NA_real_)
  panna_ratings$club_matches_missed <- ifelse(panna_ratings$returning, rst$club_matches_missed[m_ret], NA_real_)
  cat(sprintf("Returning players: %d of %d tagged (discount >= %.0f%%; replacement level %.4f); %d with any discount; mean Panna change when tagged %.4f\n",
              sum(panna_ratings$returning), nrow(panna_ratings), 100 * RETURNING_TAG_MIN_DISCOUNT, panna_replacement_level,
              sum(rust > 0.001),
              mean((panna_ratings$panna_returning - panna_ratings$panna)[panna_ratings$returning], na.rm = TRUE)))
} else {
  cat("::warning::returning-player columns not built (no lineups, dedup_key != player_id, or no replacement row); ",
      "ratings.parquet ships returning = FALSE and panna_returning = panna\n", sep = "")
  panna_ratings$returning <- FALSE
  panna_ratings$days_out <- NA_real_
  panna_ratings$club_matches_missed <- NA_real_
  panna_ratings$panna_returning <- panna_ratings$panna
  panna_ratings$in_club_squad <- if (exists("squads_missing")) NA else !is.na(panna_ratings$squad_team_id)
  panna_ratings$squads_last3 <- NA_integer_
}
panna_ratings$squad_team_id <- NULL   # working column, not published
write_parquet(panna_ratings, "blog/ratings.parquet", compression = "snappy")
cat("ratings:", nrow(panna_ratings), "players (season", latest_season, ")\n")

# player-index.parquet (pannadata#164): player_id, player_name, league from the
# same rows as ratings.parquet, so /football/player can start its league reads
# without waiting for the full ratings file. Optional: a failure warns and the
# page keeps reading ratings.parquet for the name and league.
source("scripts/by_player.R")
tryCatch(write_player_index(panna_ratings, "blog/player-index.parquet"),
         error = function(e) {
           unlink("blog/player-index.parquet")
           message("::warning::blog/player-index.parquet NOT written (the page falls back to ratings.parquet): ", conditionMessage(e))
         })

# ratings-by-season.parquet (pannadata#135): xrapm / spm_overall / total_minutes
# for EVERY fitted season, so the blog's season selector can show the rating a
# player had then, not today's. A sibling file, so ratings.parquet keeps its
# one-row-per-player shape and size. Optional: a failure (or a mismatch with
# ratings.parquet for the latest season) warns and drops the file; the build
# and ratings.parquet are unaffected.
source("scripts/ratings_by_season.R")
tryCatch({
  by_season <- build_ratings_by_season(seasonal_xrapm, seasonal_spm, player_meta,
                                       dedup_key, BLOG_COMP_EXCLUDE)
  # Contract: the latest season here IS today's ratings.parquet (active rows).
  shared <- c("xrapm", "xrapm_offense", "xrapm_defense", "spm_overall", "total_minutes")
  cur <- by_season[by_season$season_end_year == latest_season & !is.na(by_season$xrapm), , drop = FALSE]
  act <- as.data.frame(panna_ratings)[!is.na(panna_ratings$xrapm), , drop = FALSE]
  cur <- cur[order(as.character(cur[[dedup_key]])), ]
  act <- act[order(as.character(act[[dedup_key]])), ]
  if (!identical(as.character(cur[[dedup_key]]), as.character(act[[dedup_key]])) ||
      !isTRUE(all.equal(as.data.frame(cur[shared]), as.data.frame(act[shared]),
                        check.attributes = FALSE, tolerance = 0))) {
    stop("latest season of ratings-by-season does not reproduce ratings.parquet's active rows (",
         nrow(cur), " vs ", nrow(act), ")")
  }
  write_parquet(by_season, "blog/ratings-by-season.parquet", compression = "snappy")
  cat("ratings-by-season:", nrow(by_season), "player-seasons,",
      length(unique(by_season$season_end_year)), "seasons (",
      min(by_season$season_end_year), "-", max(by_season$season_end_year), ")\n")
}, error = function(e) {
  unlink("blog/ratings-by-season.parquet")
  message("::warning::blog/ratings-by-season.parquet NOT written: ", conditionMessage(e))
})

# NOTE: Shot data, match-stats, match-shots, league-xg, and chains are built
# by dedicated workflow steps in build-blog-data.yml — not here.
# This script only builds ratings.parquet.
