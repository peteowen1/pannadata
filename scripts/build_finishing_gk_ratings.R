#!/usr/bin/env Rscript
# Build football shooter finishing and goalkeeper shot-stopping rating parquets
# for inthegame-blog (R2 inthegame-data/football/).
#
# Mirrors panna::compute_causal_football_finishing() and
# panna::compute_causal_gk_shotstopping() (panna/R/xg_dual_track.R) without
# requiring panna to be installed on the pannadata CI runner:
#   - Strictly chronological (< match_date) time-decayed Gamma-Poisson EB
#     (k_prior = 50 for shooters, k_prior = 120 for GKs; half-life = 1460d
#     career, 180d recent form; positive_is_good sign convention).
#   - Outputs 6 parquets to out_dir (default: blog/):
#       1. finishing-ratings.parquet          (current career leaderboard)
#       2. finishing-ratings-weekly.parquet   (monthly causal trajectories)
#       3. finishing-ratings-seasons.parquet  (per player x season x league)
#       4. gk-ratings.parquet                 (current GK leaderboard)
#       5. gk-ratings-weekly.parquet          (monthly causal GK trajectories)
#       6. gk-ratings-seasons.parquet         (per GK x season x league)
#
# Usage:
#   Rscript scripts/build_finishing_gk_ratings.R \
#     [xmetrics_bymatch.parquet] [fixtures.parquet] [out_dir] [ratings.parquet]

suppressPackageStartupMessages({
  library(arrow)
  library(data.table)
})

args <- commandArgs(trailingOnly = TRUE)
xm_path      <- if (length(args) >= 1L) args[1L] else "source/opta_xmetrics_bymatch.parquet"
fx_path      <- if (length(args) >= 2L) args[2L] else "source/opta_fixtures.parquet"
out_dir      <- if (length(args) >= 3L) args[3L] else "blog"
ratings_path <- if (length(args) >= 4L) args[4L] else "blog/ratings.parquet"

if (!file.exists(xm_path)) stop("Missing required input: ", xm_path)
if (!file.exists(fx_path)) stop("Missing required input: ", fx_path)

# Load BLOG_COMP_EXCLUDE from scripts/league_config.R when present
exclude_leagues <- character(0)
lc_path <- "scripts/league_config.R"
if (file.exists(lc_path)) {
  env_lc <- new.env(parent = baseenv())
  tryCatch({
    source(lc_path, local = env_lc)
    if (exists("BLOG_COMP_EXCLUDE", envir = env_lc)) {
      exclude_leagues <- env_lc$BLOG_COMP_EXCLUDE
    }
  }, error = function(e) NULL)
}

# Strictly causal shooter finishing ratings (mirrors panna::compute_causal_football_finishing)
compute_causal_football_finishing <- function(match_xmetrics,
                                              k_prior = 50,
                                              half_life_days = 1460,
                                              fast_half_life_days = 180,
                                              min_shots = 40L,
                                              trajectory_from = "2019-08-01") {
  req <- c("player_id", "match_id", "match_date", "shots", "npgoals", "npxg")
  miss <- setdiff(req, names(match_xmetrics))
  if (length(miss) > 0L) {
    stop("match_xmetrics missing required column(s): ", paste(miss, collapse = ", "))
  }

  dt <- as.data.table(match_xmetrics)
  dt <- dt[!is.na(player_id) & !is.na(match_date) & !is.na(npxg) & npxg > 0 &
             !is.na(npgoals) & !is.na(shots) & shots > 0]
  if (nrow(dt) == 0L) {
    return(list(leaderboard = data.table(), monthly = data.table(), match_preds = data.table()))
  }

  dt[, match_date := as.Date(match_date)]
  dt[, player_id := as.character(player_id)]
  dt[, match_id := as.character(match_id)]
  if (!"player_name" %in% names(dt)) dt[, player_name := player_id]
  if (!"team_name" %in% names(dt)) dt[, team_name := NA_character_]
  if (!"league" %in% names(dt)) dt[, league := NA_character_]
  if (!"penalty_goals" %in% names(dt)) dt[, penalty_goals := 0]
  if (!"ibox_goals" %in% names(dt)) dt[, ibox_goals := NA_real_]
  if (!"ibox_xg" %in% names(dt)) dt[, ibox_xg := NA_real_]
  if (!"obox_goals" %in% names(dt)) dt[, obox_goals := NA_real_]
  if (!"obox_xg" %in% names(dt)) dt[, obox_xg := NA_real_]
  if (!"placement_added" %in% names(dt)) dt[, placement_added := NA_real_]

  dt[, np_shots := pmax(0, as.numeric(shots) - ifelse(is.na(penalty_goals), 0, as.numeric(penalty_goals)))]
  dt <- dt[np_shots > 0]
  setorder(dt, match_date, match_id, player_id)

  n <- nrow(dt)
  up <- unique(dt$player_id)
  pi <- match(dt$player_id, up)
  n_p <- length(up)
  days <- as.numeric(dt$match_date)
  g_obs <- as.numeric(dt$npgoals)
  xg_obs <- as.numeric(dt$npxg)
  sh_obs <- as.numeric(dt$np_shots)
  ib_g <- ifelse(is.na(dt$ibox_goals), 0, as.numeric(dt$ibox_goals))
  ib_x <- ifelse(is.na(dt$ibox_xg), 0, as.numeric(dt$ibox_xg))
  ob_g <- ifelse(is.na(dt$obox_goals), 0, as.numeric(dt$obox_goals))
  ob_x <- ifelse(is.na(dt$obox_xg), 0, as.numeric(dt$obox_xg))
  pl_a <- ifelse(is.na(dt$placement_added), 0, as.numeric(dt$placement_added))

  acc_g <- numeric(n_p); acc_xg <- numeric(n_p); acc_sh <- numeric(n_p)
  fast_g <- numeric(n_p); fast_xg <- numeric(n_p)
  ib_acc_g <- numeric(n_p); ib_acc_x <- numeric(n_p)
  ob_acc_g <- numeric(n_p); ob_acc_x <- numeric(n_p)
  pl_acc <- numeric(n_p)
  tot_sh <- numeric(n_p); tot_g <- numeric(n_p); tot_xg <- numeric(n_p)
  last_day <- rep(NA_real_, n_p)

  global_g <- 0.0
  global_xg <- 0.0
  ln2 <- log(2)

  pred_mult <- rep(1.0, n)
  pred_log_mult <- numeric(n)
  pred_log_sd <- rep(1 / sqrt(k_prior), n)
  cum_g_minus_xg_arr <- numeric(n)
  cum_shots_arr <- numeric(n)

  d_chg <- c(1L, which(days[-1L] != days[-n]) + 1L, n + 1L)
  for (b in seq_len(length(d_chg) - 1L)) {
    idx <- d_chg[b]:(d_chg[b + 1L] - 1L)
    cur_day <- days[idx[1L]]
    p_idx <- pi[idx]
    u_p <- unique(p_idx)

    alpha_t <- if (global_xg > 100) global_g / global_xg else 1.0

    has_prev <- !is.na(last_day[u_p])
    if (any(has_prev)) {
      up_prev <- u_p[has_prev]
      dd <- pmax(0, cur_day - last_day[up_prev])
      dec_s <- if (is.finite(half_life_days)) exp(-ln2 * dd / half_life_days) else rep(1.0, length(up_prev))
      dec_f <- if (is.finite(fast_half_life_days)) exp(-ln2 * dd / fast_half_life_days) else rep(1.0, length(up_prev))
      acc_g[up_prev]    <- acc_g[up_prev] * dec_s
      acc_xg[up_prev]   <- acc_xg[up_prev] * dec_s
      acc_sh[up_prev]   <- acc_sh[up_prev] * dec_s
      ib_acc_g[up_prev] <- ib_acc_g[up_prev] * dec_s
      ib_acc_x[up_prev] <- ib_acc_x[up_prev] * dec_s
      ob_acc_g[up_prev] <- ob_acc_g[up_prev] * dec_s
      ob_acc_x[up_prev] <- ob_acc_x[up_prev] * dec_s
      pl_acc[up_prev]   <- pl_acc[up_prev] * dec_s
      fast_g[up_prev]   <- fast_g[up_prev] * dec_f
      fast_xg[up_prev]  <- fast_xg[up_prev] * dec_f
    }

    raw_rate <- (k_prior * alpha_t + acc_g[p_idx]) / (k_prior + acc_xg[p_idx])
    skill_mult <- raw_rate / alpha_t
    pred_mult[idx] <- raw_rate
    pred_log_mult[idx] <- log(pmax(skill_mult, 0.25))
    pred_log_sd[idx] <- 1 / sqrt(pmax(1, k_prior * alpha_t + acc_g[p_idx]))
    cum_g_minus_xg_arr[idx] <- tot_g[p_idx] - tot_xg[p_idx]
    cum_shots_arr[idx] <- tot_sh[p_idx]

    for (j in idx) {
      pp <- pi[j]
      acc_g[pp]    <- acc_g[pp] + g_obs[j]
      acc_xg[pp]   <- acc_xg[pp] + xg_obs[j]
      acc_sh[pp]   <- acc_sh[pp] + sh_obs[j]
      fast_g[pp]   <- fast_g[pp] + g_obs[j]
      fast_xg[pp]  <- fast_xg[pp] + xg_obs[j]
      ib_acc_g[pp] <- ib_acc_g[pp] + ib_g[j]
      ib_acc_x[pp] <- ib_acc_x[pp] + ib_x[j]
      ob_acc_g[pp] <- ob_acc_g[pp] + ob_g[j]
      ob_acc_x[pp] <- ob_acc_x[pp] + ob_x[j]
      pl_acc[pp]   <- pl_acc[pp] + pl_a[j]
      tot_sh[pp]   <- tot_sh[pp] + sh_obs[j]
      tot_g[pp]    <- tot_g[pp] + g_obs[j]
      tot_xg[pp]   <- tot_xg[pp] + xg_obs[j]
      last_day[pp] <- cur_day
      global_g     <- global_g + g_obs[j]
      global_xg    <- global_xg + xg_obs[j]
    }
  }

  end_day <- max(days)
  alpha_end <- if (global_xg > 100) global_g / global_xg else 1.0
  dd_end <- pmax(0, end_day - last_day)
  dec_s_end <- if (is.finite(half_life_days)) exp(-ln2 * dd_end / half_life_days) else rep(1.0, n_p)
  dec_f_end <- if (is.finite(fast_half_life_days)) exp(-ln2 * dd_end / fast_half_life_days) else rep(1.0, n_p)

  eg <- acc_g * dec_s_end; exg <- acc_xg * dec_s_end; esh <- acc_sh * dec_s_end
  fg <- fast_g * dec_f_end; fxg <- fast_xg * dec_f_end
  ibg <- ib_acc_g * dec_s_end; ibx <- ib_acc_x * dec_s_end
  obg <- ob_acc_g * dec_s_end; obx <- ob_acc_x * dec_s_end
  epl <- pl_acc * dec_s_end

  avg_xg_per_shot <- global_xg / sum(sh_obs)
  avg_g_per_100 <- 100 * avg_xg_per_shot * alpha_end

  skill_mult_end <- ((k_prior * alpha_end + eg) / (k_prior + exg)) / alpha_end
  skill_log_end <- log(pmax(skill_mult_end, 0.25))
  skill_sd_end <- 1 / sqrt(pmax(1, k_prior * alpha_end + eg))
  fin_g_100 <- (skill_mult_end - 1) * avg_g_per_100
  fin_sd_100 <- skill_sd_end * avg_g_per_100

  k_fast <- k_prior * 0.5
  form_mult_end <- ((k_fast * alpha_end + fg) / (k_fast + fxg)) / alpha_end
  form_g_100 <- (form_mult_end - 1) * avg_g_per_100

  k_ctx <- k_prior * 0.65
  ib_mult <- ((k_ctx * alpha_end + ibg) / (k_ctx + ibx)) / alpha_end
  ob_mult <- ((k_ctx * alpha_end + obg) / (k_ctx + obx)) / alpha_end
  ib_g_100 <- (ib_mult - 1) * 100 * (sum(ib_x) / pmax(1, sum(sh_obs))) * alpha_end * 1.4
  ob_g_100 <- (ob_mult - 1) * 100 * (sum(ob_x) / pmax(1, sum(sh_obs))) * alpha_end * 2.5
  pl_100 <- 100 * epl / (esh + 120)

  intl_leagues <- c("WC", "World_Cup", "UEFA_Euros", "Copa_America", "AFCON", "AFC_Asian_Cup", "EURO")
  club_dt <- dt[!league %in% intl_leagues & !is.na(team_name)]
  club_meta <- if (nrow(club_dt) > 0L) {
    club_dt[, .SD[.N], by = player_id, .SDcols = c("team_name", "league")]
  } else {
    data.table(player_id = character(), team_name = character(), league = character())
  }
  last_meta <- dt[, .SD[.N], by = player_id, .SDcols = c("player_name", "team_name", "league", "match_date")]
  last_meta <- merge(last_meta, club_meta, by = "player_id", all.x = TRUE, suffixes = c("", "_club"))
  last_meta[, team_name := ifelse(!is.na(team_name_club) & nzchar(team_name_club), team_name_club, team_name)]
  last_meta[, league := ifelse(!is.na(league_club) & nzchar(league_club), league_club, league)]
  last_meta <- last_meta[match(up, player_id)]

  lb <- data.table(
    player_id = up,
    player_name = last_meta$player_name,
    team = last_meta$team_name,
    league = last_meta$league,
    last_match_date = as.character(last_meta$match_date),
    n_shots = as.integer(round(tot_sh)),
    np_goals = as.integer(round(tot_g)),
    npxg_sum = round(tot_xg, 2),
    g_minus_xg = round(tot_g - tot_xg, 2),
    finishing_goals_per_100 = round(fin_g_100, 2),
    finishing_sd_100 = round(fin_sd_100, 2),
    finishing_pct = round((skill_mult_end - 1) * 100, 1),
    finishing_log_mult = round(skill_log_end, 4),
    finishing_log_sd = round(skill_sd_end, 4),
    form_180d_goals_100 = round(form_g_100, 2),
    ibox_goals_per_100 = round(ib_g_100, 2),
    obox_goals_per_100 = round(ob_g_100, 2),
    placement_per_100 = round(pl_100, 2),
    sign_convention = "positive_is_good"
  )
  lb <- lb[n_shots >= as.integer(min_shots)]
  setorder(lb, -finishing_goals_per_100, -g_minus_xg)
  lb[, rank := seq_len(.N)]
  setcolorder(lb, c("rank", setdiff(names(lb), "rank")))

  match_preds <- data.table(
    match_id = dt$match_id,
    match_date = dt$match_date,
    player_id = dt$player_id,
    player_name = dt$player_name,
    team = dt$team_name,
    league = dt$league,
    np_shots = dt$np_shots,
    np_goals = g_obs,
    npxg_geo = xg_obs,
    npxg_full = xg_obs * pred_mult,
    shooter_mult = pred_mult,
    shooter_log_mult = pred_log_mult,
    shooter_log_sd = pred_log_sd,
    finishing_goals_per_100 = round((exp(pred_log_mult) - 1) * avg_g_per_100, 2),
    finishing_sd_100 = round(pred_log_sd * avg_g_per_100, 2),
    cum_g_minus_xg = round(cum_g_minus_xg_arr, 2),
    cum_shots = as.integer(round(cum_shots_arr))
  )

  elig_ids <- lb$player_id
  mp_sub <- match_preds[player_id %in% elig_ids & match_date >= as.Date(trajectory_from)]
  mp_sub[, ym := format(match_date, "%Y-%m")]
  monthly <- mp_sub[, .SD[.N], by = .(player_id, ym), .SDcols = c(
    "match_date", "player_name", "team", "league",
    "finishing_goals_per_100", "finishing_sd_100", "cum_g_minus_xg", "cum_shots"
  )]
  monthly[, match_date := as.character(match_date)]
  monthly[, sign_convention := "positive_is_good"]
  setorder(monthly, player_id, ym)

  list(leaderboard = lb, monthly = monthly, match_preds = match_preds)
}

# Strictly causal GK shot-stopping ratings (mirrors panna::compute_causal_gk_shotstopping)
compute_causal_gk_shotstopping <- function(match_xmetrics,
                                           k_prior = 120,
                                           half_life_days = 1460,
                                           fast_half_life_days = 180,
                                           min_xgot = 20,
                                           trajectory_from = "2019-08-01") {
  req <- c("player_id", "match_id", "match_date", "xgot_faced", "goals_conceded")
  miss <- setdiff(req, names(match_xmetrics))
  if (length(miss) > 0L) {
    stop("match_xmetrics missing required column(s): ", paste(miss, collapse = ", "))
  }

  dt <- as.data.table(match_xmetrics)
  dt <- dt[!is.na(player_id) & !is.na(match_date) & !is.na(xgot_faced) & xgot_faced > 0 &
             !is.na(goals_conceded)]
  if (nrow(dt) == 0L) {
    return(list(leaderboard = data.table(), monthly = data.table(), match_preds = data.table()))
  }

  dt[, match_date := as.Date(match_date)]
  dt[, player_id := as.character(player_id)]
  dt[, match_id := as.character(match_id)]
  if (!"player_name" %in% names(dt)) dt[, player_name := player_id]
  if (!"team_name" %in% names(dt)) dt[, team_name := NA_character_]
  if (!"league" %in% names(dt)) dt[, league := NA_character_]
  if (!"gsaa_minutes" %in% names(dt)) dt[, gsaa_minutes := 90]
  setorder(dt, match_date, match_id, player_id)

  n <- nrow(dt)
  up <- unique(dt$player_id)
  pi <- match(dt$player_id, up)
  n_p <- length(up)
  days <- as.numeric(dt$match_date)
  gc_obs <- as.numeric(dt$goals_conceded)
  xf_obs <- as.numeric(dt$xgot_faced)
  mins_obs <- ifelse(is.na(dt$gsaa_minutes), 90, as.numeric(dt$gsaa_minutes))

  acc_gc <- numeric(n_p); acc_xf <- numeric(n_p)
  fast_gc <- numeric(n_p); fast_xf <- numeric(n_p)
  tot_gc <- numeric(n_p); tot_xf <- numeric(n_p); tot_m <- integer(n_p); tot_min <- numeric(n_p)
  last_day <- rep(NA_real_, n_p)

  global_gc <- 0.0
  global_xf <- 0.0
  ln2 <- log(2)

  pred_mult <- rep(1.0, n)
  pred_log_skill <- numeric(n)
  pred_log_sd <- rep(1 / sqrt(k_prior), n)
  cum_gsaa_arr <- numeric(n)
  cum_xf_arr <- numeric(n)

  d_chg <- c(1L, which(days[-1L] != days[-n]) + 1L, n + 1L)
  for (b in seq_len(length(d_chg) - 1L)) {
    idx <- d_chg[b]:(d_chg[b + 1L] - 1L)
    cur_day <- days[idx[1L]]
    p_idx <- pi[idx]
    u_p <- unique(p_idx)

    alpha_t <- if (global_xf > 100) global_gc / global_xf else 1.0

    has_prev <- !is.na(last_day[u_p])
    if (any(has_prev)) {
      up_prev <- u_p[has_prev]
      dd <- pmax(0, cur_day - last_day[up_prev])
      dec_s <- if (is.finite(half_life_days)) exp(-ln2 * dd / half_life_days) else rep(1.0, length(up_prev))
      dec_f <- if (is.finite(fast_half_life_days)) exp(-ln2 * dd / fast_half_life_days) else rep(1.0, length(up_prev))
      acc_gc[up_prev]  <- acc_gc[up_prev] * dec_s
      acc_xf[up_prev]  <- acc_xf[up_prev] * dec_s
      fast_gc[up_prev] <- fast_gc[up_prev] * dec_f
      fast_xf[up_prev] <- fast_xf[up_prev] * dec_f
    }

    raw_rate <- (k_prior * alpha_t + acc_gc[p_idx]) / (k_prior + acc_xf[p_idx])
    conc_mult <- raw_rate / alpha_t
    pred_mult[idx] <- raw_rate
    pred_log_skill[idx] <- -log(pmax(conc_mult, 0.35))
    pred_log_sd[idx] <- 1 / sqrt(pmax(1, k_prior * alpha_t + acc_gc[p_idx]))
    cum_gsaa_arr[idx] <- tot_xf[p_idx] * alpha_t - tot_gc[p_idx]
    cum_xf_arr[idx] <- tot_xf[p_idx]

    for (j in idx) {
      pp <- pi[j]
      acc_gc[pp]  <- acc_gc[pp] + gc_obs[j]
      acc_xf[pp]  <- acc_xf[pp] + xf_obs[j]
      fast_gc[pp] <- fast_gc[pp] + gc_obs[j]
      fast_xf[pp] <- fast_xf[pp] + xf_obs[j]
      tot_gc[pp]  <- tot_gc[pp] + gc_obs[j]
      tot_xf[pp]  <- tot_xf[pp] + xf_obs[j]
      tot_m[pp]   <- tot_m[pp] + 1L
      tot_min[pp] <- tot_min[pp] + mins_obs[j]
      last_day[pp] <- cur_day
      global_gc   <- global_gc + gc_obs[j]
      global_xf   <- global_xf + xf_obs[j]
    }
  }

  end_day <- max(days)
  alpha_end <- if (global_xf > 100) global_gc / global_xf else 1.0
  dd_end <- pmax(0, end_day - last_day)
  dec_s_end <- if (is.finite(half_life_days)) exp(-ln2 * dd_end / half_life_days) else rep(1.0, n_p)
  dec_f_end <- if (is.finite(fast_half_life_days)) exp(-ln2 * dd_end / fast_half_life_days) else rep(1.0, n_p)

  egc <- acc_gc * dec_s_end; exf <- acc_xf * dec_s_end
  fgc <- fast_gc * dec_f_end; fxf <- fast_xf * dec_f_end

  conc_mult_end <- ((k_prior * alpha_end + egc) / (k_prior + exf)) / alpha_end
  gk_log_end <- -log(pmax(conc_mult_end, 0.35))
  gk_sd_end <- 1 / sqrt(pmax(1, k_prior * alpha_end + egc))
  saved_per_100 <- (1 - conc_mult_end) * 100
  sd_per_100 <- gk_sd_end * 100

  k_fast <- k_prior * 0.5
  form_conc_end <- ((k_fast * alpha_end + fgc) / (k_fast + fxf)) / alpha_end
  form_saved_100 <- (1 - form_conc_end) * 100

  intl_leagues <- c("WC", "World_Cup", "UEFA_Euros", "Copa_America", "AFCON", "AFC_Asian_Cup", "EURO")
  club_dt <- dt[!league %in% intl_leagues & !is.na(team_name)]
  club_meta <- if (nrow(club_dt) > 0L) {
    club_dt[, .SD[.N], by = player_id, .SDcols = c("team_name", "league")]
  } else {
    data.table(player_id = character(), team_name = character(), league = character())
  }
  last_meta <- dt[, .SD[.N], by = player_id, .SDcols = c("player_name", "team_name", "league", "match_date")]
  last_meta <- merge(last_meta, club_meta, by = "player_id", all.x = TRUE, suffixes = c("", "_club"))
  last_meta[, team_name := ifelse(!is.na(team_name_club) & nzchar(team_name_club), team_name_club, team_name)]
  last_meta[, league := ifelse(!is.na(league_club) & nzchar(league_club), league_club, league)]
  last_meta <- last_meta[match(up, player_id)]

  lb <- data.table(
    player_id = up,
    player_name = last_meta$player_name,
    team = last_meta$team_name,
    league = last_meta$league,
    last_match_date = as.character(last_meta$match_date),
    matches = tot_m,
    xgot_faced = round(tot_xf, 1),
    goals_conceded = as.integer(round(tot_gc)),
    gsaa_total = round(tot_xf * alpha_end - tot_gc, 1),
    saved_per_100_xgot = round(saved_per_100, 1),
    saved_sd_100 = round(sd_per_100, 1),
    form_180d_saved_100 = round(form_saved_100, 1),
    gk_log_skill = round(gk_log_end, 4),
    gk_log_sd = round(gk_sd_end, 4),
    sign_convention = "positive_is_good"
  )
  lb <- lb[xgot_faced >= min_xgot]
  setorder(lb, -saved_per_100_xgot, -gsaa_total)
  lb[, rank := seq_len(.N)]
  setcolorder(lb, c("rank", setdiff(names(lb), "rank")))

  match_preds <- data.table(
    match_id = dt$match_id,
    match_date = dt$match_date,
    player_id = dt$player_id,
    player_name = dt$player_name,
    team = dt$team_name,
    league = dt$league,
    xgot_faced_geo = xf_obs,
    xgot_faced_full = xf_obs * pred_mult,
    goals_conceded = gc_obs,
    gk_mult = pred_mult,
    gk_log_skill = pred_log_skill,
    gk_log_sd = pred_log_sd,
    saved_per_100_xgot = round((1 - exp(-pred_log_skill)) * 100, 1),
    saved_sd_100 = round(pred_log_sd * 100, 1),
    cum_gsaa = round(cum_gsaa_arr, 1),
    cum_xgot_faced = round(cum_xf_arr, 1)
  )

  elig_ids <- lb$player_id
  mp_sub <- match_preds[player_id %in% elig_ids & match_date >= as.Date(trajectory_from)]
  mp_sub[, ym := format(match_date, "%Y-%m")]
  monthly <- mp_sub[, .SD[.N], by = .(player_id, ym), .SDcols = c(
    "match_date", "player_name", "team", "league",
    "saved_per_100_xgot", "saved_sd_100", "cum_gsaa", "cum_xgot_faced"
  )]
  monthly[, match_date := as.character(match_date)]
  monthly[, sign_convention := "positive_is_good"]
  setorder(monthly, player_id, ym)

  list(leaderboard = lb, monthly = monthly, match_preds = match_preds)
}

# ---- Load inputs ----
fx <- as.data.table(read_parquet(fx_path, col_select = c("match_id", "match_date")))
fx_u <- unique(fx[, .(match_id = as.character(match_id), match_date = as.Date(match_date))], by = "match_id")[!is.na(match_date)]

need_cols <- c(
  "player_id", "player_name", "team_id", "team_name", "match_id", "league", "season",
  "minutes", "shots", "shots_on_target", "goals", "penalty_goals", "npgoals",
  "xg", "npxg", "ibox_goals", "ibox_xg", "obox_goals", "obox_xg",
  "xgot", "n_xgot_shots", "placement_added",
  "xgot_faced", "goals_conceded", "gsaa", "gsaa_minutes"
)
xm <- as.data.table(read_parquet(xm_path, col_select = tidyselect::any_of(need_cols)))
xm[, `:=`(match_id = as.character(match_id), player_id = as.character(player_id))]
xm <- merge(xm, fx_u, by = "match_id", all.x = FALSE)

# Keep established senior men's leagues matching inthegame-blog coverage
keep_leagues <- c(
  "ENG", "ESP", "GER", "ITA", "FRA", "UCL", "UEL", "UECL",
  "ENG2", "NED", "POR", "BEL", "TUR", "SCO", "BRA", "ARG", "MLS", "MEX", "AUS", "SAU",
  "WC", "EURO", "COPA", "AFCON", "CWC", "CAFCL", "ACLE"
)
keep_leagues <- setdiff(keep_leagues, exclude_leagues)
xm <- xm[league %in% keep_leagues]
if (nrow(xm) == 0L) stop("No dated xmetrics rows after league filter; refusing to publish")
cat(sprintf("Loaded %s dated xmetrics rows across %d leagues (%s to %s)\n",
            format(nrow(xm), big.mark = ","), uniqueN(xm$league),
            as.character(min(xm$match_date)), as.character(max(xm$match_date))))

# Optional position lookup from blog/ratings.parquet (built earlier in workflow)
pos_map <- NULL
if (nzchar(ratings_path) && file.exists(ratings_path)) {
  tryCatch({
    sr <- as.data.table(read_parquet(ratings_path, col_select = tidyselect::any_of(c("player_id", "position", "primary_position"))))
    pcol <- intersect(c("primary_position", "position"), names(sr))[1L]
    if (!is.na(pcol)) {
      pos_map <- unique(sr[!is.na(get(pcol)), .(player_id = as.character(player_id), position = as.character(get(pcol)))], by = "player_id")
    }
  }, error = function(e) NULL)
}

# ---- 1. Career Decayed Finishing Ratings ----
sh_res <- compute_causal_football_finishing(
  xm, k_prior = 50, half_life_days = 1460, fast_half_life_days = 180,
  min_shots = 50L, trajectory_from = "2020-08-01"
)
sh_lb <- sh_res$leaderboard
if (!is.null(pos_map)) {
  sh_lb <- merge(sh_lb, pos_map, by = "player_id", all.x = TRUE)
  setorder(sh_lb, rank)
} else {
  sh_lb[, position := "Forward"]
  setcolorder(sh_lb, c("player_id", "rank", setdiff(names(sh_lb), c("player_id", "rank"))))
}
sh_lb[is.na(position), position := "Forward"]

top_sh_ids <- sh_lb[n_shots >= 100 | rank <= 500]$player_id
sh_mo <- sh_res$monthly[player_id %in% top_sh_ids]

# ---- 2. Career Decayed GK Shot-Stopping Ratings ----
gk_res <- compute_causal_gk_shotstopping(
  xm, k_prior = 120, half_life_days = 1460, fast_half_life_days = 180,
  min_xgot = 25, trajectory_from = "2020-08-01"
)
gk_lb <- gk_res$leaderboard
gk_lb[, position := "Goalkeeper"]
top_gk_ids <- gk_lb[xgot_faced >= 50 | rank <= 400]$player_id
gk_mo <- gk_res$monthly[player_id %in% top_gk_ids]

# ---- 3. Per-(Player, Season, League) Finishing & GK Tables ----
norm_season <- function(s) {
  s <- as.character(s)
  ifelse(grepl("^[0-9]{4}-[0-9]{4}$", s), paste0(substr(s, 1, 5), substr(s, 8, 9)), s)
}

sh_m <- copy(xm[!is.na(npxg) & npxg > 0 & !is.na(npgoals) & !is.na(shots) & shots > 0])
sh_m[, np_shots := pmax(0, as.numeric(shots) - ifelse(is.na(penalty_goals), 0, as.numeric(penalty_goals)))]
sh_m <- sh_m[np_shots > 0]
sh_m[, season_lbl := norm_season(season)]
setorder(sh_m, match_date)

mp_sh <- sh_res$match_preds[, .(match_id, player_id, career_skill_100 = finishing_goals_per_100)]
sh_m <- merge(sh_m, mp_sh, by = c("match_id", "player_id"), all.x = TRUE)

alpha_sh <- sum(sh_m$npgoals) / sum(sh_m$npxg)
avg_g100_sh <- 100 * (sum(sh_m$npxg) / sum(sh_m$np_shots)) * alpha_sh

sh_seas <- sh_m[, .(
  player_name   = player_name[.N],
  team          = team_name[.N],
  matches       = uniqueN(match_id),
  n_shots       = as.integer(round(sum(np_shots))),
  np_goals      = as.integer(round(sum(npgoals))),
  npxg_sum      = round(sum(npxg), 2),
  g_minus_xg    = round(sum(npgoals) - sum(npxg), 2),
  placement_sum = sum(ifelse(is.na(placement_added), 0, placement_added)),
  ibox_g        = sum(ifelse(is.na(ibox_goals), 0, ibox_goals)),
  ibox_x        = sum(ifelse(is.na(ibox_xg), 0, ibox_xg)),
  obox_g        = sum(ifelse(is.na(obox_goals), 0, obox_goals)),
  obox_x        = sum(ifelse(is.na(obox_xg), 0, obox_xg)),
  career_skill_100 = round(career_skill_100[.N], 2),
  last_match_date  = as.character(max(match_date))
), by = .(player_id, season = season_lbl, league)]

sh_seas[, `:=`(
  season_mult = ((15 * alpha_sh + np_goals) / (15 + npxg_sum)) / alpha_sh,
  raw_goals_per_100 = round(100 * g_minus_xg / pmax(1, n_shots), 2),
  placement_per_100 = round(100 * placement_sum / (n_shots + 30), 2)
)]
sh_seas[, season_goals_per_100 := round((season_mult - 1) * avg_g100_sh, 2)]
sh_seas[, season_pct := round((season_mult - 1) * 100, 1)]
sh_seas <- sh_seas[n_shots >= 10L]
sh_seas[, c("season_mult", "placement_sum", "ibox_g", "ibox_x", "obox_g", "obox_x") := NULL]
setorder(sh_seas, -season, league, -g_minus_xg)

gk_m <- copy(xm[!is.na(xgot_faced) & xgot_faced > 0 & !is.na(goals_conceded)])
gk_m[, season_lbl := norm_season(season)]
setorder(gk_m, match_date)
mp_gk <- gk_res$match_preds[, .(match_id, player_id, career_saved_100 = saved_per_100_xgot)]
gk_m <- merge(gk_m, mp_gk, by = c("match_id", "player_id"), all.x = TRUE)

alpha_gk <- sum(gk_m$goals_conceded) / sum(gk_m$xgot_faced)
gk_seas <- gk_m[, .(
  player_name    = player_name[.N],
  team           = team_name[.N],
  matches        = uniqueN(match_id),
  xgot_faced     = round(sum(xgot_faced), 1),
  goals_conceded = as.integer(round(sum(goals_conceded))),
  gsaa_total     = round(sum(xgot_faced) * alpha_gk - sum(goals_conceded), 1),
  career_saved_100 = round(career_saved_100[.N], 1),
  last_match_date  = as.character(max(match_date))
), by = .(player_id, season = season_lbl, league)]

gk_seas[, `:=`(
  season_conc_mult = ((35 * alpha_gk + goals_conceded) / (35 + xgot_faced)) / alpha_gk,
  raw_saved_per_100 = round(100 * gsaa_total / pmax(1, xgot_faced * alpha_gk), 1)
)]
gk_seas[, season_saved_per_100 := round((1 - season_conc_mult) * 100, 1)]
gk_seas <- gk_seas[matches >= 3L & xgot_faced >= 3.0]
gk_seas[, season_conc_mult := NULL]
setorder(gk_seas, -season, league, -gsaa_total)

# ---- Sanity gates before writing ----
outputs <- list(
  "finishing-ratings.parquet"         = sh_lb,
  "finishing-ratings-weekly.parquet"  = sh_mo,
  "finishing-ratings-seasons.parquet" = sh_seas,
  "gk-ratings.parquet"                = gk_lb,
  "gk-ratings-weekly.parquet"         = gk_mo,
  "gk-ratings-seasons.parquet"        = gk_seas
)

for (fn in names(outputs)) {
  if (nrow(outputs[[fn]]) == 0L) {
    stop("Output ", fn, " has 0 rows — aborting without writing any finishing/GK parquets")
  }
}

dir.create(out_dir, recursive = TRUE, showWarnings = FALSE)
for (fn in names(outputs)) {
  df <- as.data.frame(outputs[[fn]], stringsAsFactors = FALSE)
  rownames(df) <- NULL
  fp <- file.path(out_dir, fn)
  write_parquet(df, fp, compression = "snappy")
  cat(sprintf("  wrote %-35s %7d rows  %7.1f KB\n", fn, nrow(df), file.size(fp) / 1024))
}
