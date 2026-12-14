# M7b_EMALag_PooledAge inactivity decay + Unbiased EMA-Lag concave age curve
# (panna#581; upgrades panna#580 gap-only M7b_BayesPrior_Age).
#
# PORT of panna's football_age_curve() / football_age_delta() /
# compute_player_mu_age_ema() / M7b Bayesian sample-weight decay
# (panna R/constants.R & R/career_rapm.R). pannadata does not load the panna
# package, so the projection constants and helper live here too (mirroring
# scripts/returning.R): change both together.
#
# Calibrated strictly leak-free on Tune <= 2023 and validated one-shot OOS on
# 2024-2026 (7-sport inactivity decay & age curve bake-off + role-aging audit,
# piero_univ_p90):
#   * Cross-league last_match_date + decayed match weight W_last + exponentially
#     weighted mean age-curve value mu_age_ema from opta_lineups (eliminates
#     77.6% fake single-league transfer gaps).
#   * Bayesian sample-weight decay over elapsed inactivity days_inactive:
#       dec    = exp(-days_inactive / 663.1)
#       shrink = (dec * (W_last + 9.107)) / (dec * W_last + 9.107)
#     Shrinks lead over replacement (-0.03787) smoothly; days_inactive == 0 => shrink == 1.
#   * Additive Unbiased EMA-Lag longitudinal concave age delta (peak = 25.6):
#       mu_age(a)  = -0.0009685 * max(0, 25.6 - a)^2 - 0.0004155 * max(0, a - 25.6)^2
#       mu_age_ema = sum(w_i * mu_age(age_i)) / sum(w_i)
#       w_i        = clamp(mins_i / 90, 0.15, 1.40) * exp(-(last_date - match_date_i) / 663.1)
#       delta      = mu_age(age_as_of) - mu_age_ema
#     Gracefully falls back to gap-only mu_age(age_as_of) - mu_age(age_last) when
#     mu_age_ema is unavailable, and 0 when DOB is missing.

FOOTBALL_AGE_PEAK        <- 25.6
FOOTBALL_AGE_C_YOUNG     <- 0.0009685
FOOTBALL_AGE_C_OLD       <- 0.0004155
FOOTBALL_M7B_DECAY_DAYS  <- 663.1
FOOTBALL_M7B_PRIOR_GAMES <- 9.107
FOOTBALL_M7B_MU_REPL     <- -0.03787

football_age_curve <- function(age,
                               a_peak = FOOTBALL_AGE_PEAK,
                               c_young = FOOTBALL_AGE_C_YOUNG,
                               c_old = FOOTBALL_AGE_C_OLD) {
  a <- as.numeric(age)
  out <- -c_young * pmax(0, a_peak - a)^2 - c_old * pmax(0, a - a_peak)^2
  out[!is.finite(a)] <- NA_real_
  out
}

football_age_delta <- function(age_now,
                               age_last,
                               a_peak = FOOTBALL_AGE_PEAK,
                               c_young = FOOTBALL_AGE_C_YOUNG,
                               c_old = FOOTBALL_AGE_C_OLD) {
  an <- as.numeric(age_now)
  al <- as.numeric(age_last)
  d <- football_age_curve(an, a_peak = a_peak, c_young = c_young, c_old = c_old) -
    football_age_curve(al, a_peak = a_peak, c_young = c_young, c_old = c_old)
  d[!is.finite(d)] <- 0
  d
}

.resolve_dob_vector <- function(player_id, dob_df = NULL) {
  n <- length(player_id)
  out <- rep(as.Date(NA), n)
  if (is.null(dob_df) || !is.data.frame(dob_df) || nrow(dob_df) == 0L) return(out)
  dob_col <- intersect(c("dob", "date_of_birth"), names(dob_df))[1L]
  if (is.na(dob_col) || !"player_id" %in% names(dob_df)) return(out)
  m <- match(as.character(player_id), as.character(dob_df$player_id))
  as.Date(substr(as.character(dob_df[[dob_col]][m]), 1L, 10L))
}

#' Compute per-player cross-league effective match weight W_last and Unbiased
#' EMA-Lag mu_age_ema / age_bar_ema as of each player's last_match_date
#' (matching panna::compute_player_mu_age_ema() & project_player_rating_asof()).
compute_lineup_w_last <- function(lineups, ref_date,
                                  dob_df = NULL,
                                  decay_days = FOOTBALL_M7B_DECAY_DAYS,
                                  a_peak = FOOTBALL_AGE_PEAK,
                                  c_young = FOOTBALL_AGE_C_YOUNG,
                                  c_old = FOOTBALL_AGE_C_OLD,
                                  min_match_minutes = 15) {
  empty <- data.table::data.table(
    player_id = character(),
    W_last = numeric(),
    mu_age_ema = numeric(),
    age_bar_ema = numeric()
  )
  lu <- data.table::as.data.table(lineups)
  if (!all(c("player_id", "match_date") %in% names(lu))) {
    return(empty)
  }
  ref_date <- as.Date(ref_date)
  min_col <- intersect(c("minutes_played", "total_minutes", "overlap_minutes"), names(lu))[1L]
  mins_col <- if (!is.na(min_col)) as.numeric(lu[[min_col]]) else rep(90, nrow(lu))
  dt <- data.table::data.table(
    player_id = as.character(lu$player_id),
    match_date = as.Date(substr(as.character(lu$match_date), 1L, 10L)),
    mins = mins_col
  )
  if ("match_id" %in% names(lu)) {
    dt[, match_id := as.character(lu$match_id)]
  }
  dt <- dt[!is.na(player_id) & !is.na(match_date) & match_date <= ref_date &
             is.finite(mins) & mins > 0 & mins >= min_match_minutes]
  if ("match_id" %in% names(dt)) {
    dt <- unique(dt, by = c("player_id", "match_id"))
  }
  if (!nrow(dt)) {
    return(empty)
  }
  dt[, .m_wt := pmin(pmax(mins / 90, 0.15), 1.40)]
  dt[, .last_d := max(match_date), by = player_id]
  # Anchoring decay at each player's last match date cancels identically in
  # sum(w_i * mu_i) / sum(w_i) and prevents numeric underflow for long careers.
  dt[, .w := .m_wt * exp(-as.numeric(.last_d - match_date) / decay_days)]

  has_dob <- !is.null(dob_df) && is.data.frame(dob_df) && nrow(dob_df) > 0L
  if (has_dob) {
    dob_vec <- .resolve_dob_vector(dt$player_id, dob_df)
    dt[, .age_i := as.numeric(match_date - dob_vec) / 365.25]
    dt[, .mu_i := football_age_curve(.age_i, a_peak = a_peak, c_young = c_young, c_old = c_old)]
    res <- dt[, .(
      W_last = sum(.w, na.rm = TRUE),
      mu_age_ema = {
        ok <- is.finite(.mu_i) & is.finite(.w) & .w > 0
        if (any(ok)) sum(.w[ok] * .mu_i[ok]) / sum(.w[ok]) else NA_real_
      },
      age_bar_ema = {
        ok <- is.finite(.age_i) & is.finite(.w) & .w > 0
        if (any(ok)) sum(.w[ok] * .age_i[ok]) / sum(.w[ok]) else NA_real_
      }
    ), by = player_id]
  } else {
    res <- dt[, .(
      W_last = sum(.w, na.rm = TRUE),
      mu_age_ema = NA_real_,
      age_bar_ema = NA_real_
    ), by = player_id]
  }
  res[]
}

#' Alias mirroring panna::compute_player_mu_age_ema() for match history tables
#' (e.g. opta_lineups or game_logs).
compute_player_mu_age_ema <- function(match_history,
                                      dob_df = NULL,
                                      ref_date = Sys.Date(),
                                      decay_days = FOOTBALL_M7B_DECAY_DAYS,
                                      a_peak = FOOTBALL_AGE_PEAK,
                                      c_young = FOOTBALL_AGE_C_YOUNG,
                                      c_old = FOOTBALL_AGE_C_OLD,
                                      min_match_minutes = 15) {
  compute_lineup_w_last(
    lineups = match_history,
    ref_date = ref_date,
    dob_df = dob_df,
    decay_days = decay_days,
    a_peak = a_peak,
    c_young = c_young,
    c_old = c_old,
    min_match_minutes = min_match_minutes
  )
}

#' Compute per-row M7b Bayesian shrinkage factor and additive Unbiased EMA-Lag
#' concave age delta for ratings rows carrying player_id and last_match_date.
compute_m7b_age_factors <- function(player_id, last_match_date, ref_date,
                                    w_last_dt = NULL, dob_df = NULL,
                                    mu_age_ema_dt = NULL,
                                    decay_days = FOOTBALL_M7B_DECAY_DAYS,
                                    prior_games = FOOTBALL_M7B_PRIOR_GAMES,
                                    a_peak = FOOTBALL_AGE_PEAK,
                                    c_young = FOOTBALL_AGE_C_YOUNG,
                                    c_old = FOOTBALL_AGE_C_OLD,
                                    age_mode = c("ema_lag", "gap")) {
  age_mode <- match.arg(age_mode)
  n <- length(player_id)
  pid <- as.character(player_id)
  ref_date <- as.Date(ref_date)
  lmd <- as.Date(last_match_date)
  lmd <- as.Date(pmin(as.numeric(lmd), as.numeric(ref_date)), origin = "1970-01-01")
  days_inactive <- pmax(0, as.numeric(ref_date - lmd))
  days_inactive[!is.finite(days_inactive)] <- 0

  # Effective sample weight W_last (default fallback 25 equivalent 90-min games
  # only for players missing from lineups)
  w_last <- rep(25.0, n)
  mu_ema_vec <- rep(NA_real_, n)
  age_bar_vec <- rep(NA_real_, n)
  if (!is.null(w_last_dt) && nrow(w_last_dt) > 0L) {
    m <- match(pid, as.character(w_last_dt$player_id))
    hit <- !is.na(m) & is.finite(w_last_dt$W_last[m]) & w_last_dt$W_last[m] > 0
    w_last[hit] <- w_last_dt$W_last[m[hit]]
    if ("mu_age_ema" %in% names(w_last_dt)) {
      mu_ema_vec <- as.numeric(w_last_dt$mu_age_ema[m])
    }
    if ("age_bar_ema" %in% names(w_last_dt)) {
      age_bar_vec <- as.numeric(w_last_dt$age_bar_ema[m])
    }
  }
  if (!is.null(mu_age_ema_dt) && nrow(mu_age_ema_dt) > 0L &&
      all(c("player_id", "mu_age_ema") %in% names(mu_age_ema_dt))) {
    m2 <- match(pid, as.character(mu_age_ema_dt$player_id))
    mu2 <- as.numeric(mu_age_ema_dt$mu_age_ema[m2])
    fill <- !is.finite(mu_ema_vec) & is.finite(mu2)
    mu_ema_vec[fill] <- mu2[fill]
    if ("age_bar_ema" %in% names(mu_age_ema_dt)) {
      ab2 <- as.numeric(mu_age_ema_dt$age_bar_ema[m2])
      age_bar_vec[fill] <- ab2[fill]
    }
  }

  dec <- exp(-days_inactive / decay_days)
  shrink <- (dec * (w_last + prior_games)) / (dec * w_last + prior_games)
  shrink[!is.finite(shrink)] <- 1.0

  dob_vec <- .resolve_dob_vector(pid, dob_df)
  age_now  <- as.numeric(ref_date - dob_vec) / 365.25
  age_last <- as.numeric(lmd - dob_vec) / 365.25
  delta_gap <- football_age_delta(age_now, age_last,
                                  a_peak = a_peak, c_young = c_young, c_old = c_old)

  use_lag <- rep(FALSE, n)
  if (identical(age_mode, "ema_lag")) {
    mu_now <- football_age_curve(age_now, a_peak = a_peak, c_young = c_young, c_old = c_old)
    delta_lag <- mu_now - mu_ema_vec
    use_lag <- is.finite(delta_lag)
    age_delta <- ifelse(use_lag, delta_lag, delta_gap)
    age_delta[!is.finite(age_delta)] <- 0
  } else {
    age_delta <- delta_gap
  }

  list(
    days_inactive = days_inactive,
    w_last = w_last,
    shrink = shrink,
    age_delta = age_delta,
    age_now = age_now,
    age_bar_ema = age_bar_vec,
    n_dob = sum(!is.na(dob_vec)),
    n_ema_lag = sum(use_lag)
  )
}
