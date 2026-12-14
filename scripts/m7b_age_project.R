# M7b_BayesPrior_Age inactivity decay + longitudinal concave age curve (panna#580).
#
# PORT of panna's football_age_curve() / football_age_delta() / M7b Bayesian
# sample-weight decay (panna R/constants.R & R/career_rapm.R). pannadata does
# not load the panna package, so the projection constants and helper live here
# too (mirroring scripts/returning.R): change both together.
#
# Calibrated strictly leak-free on Tune <= 2023 and validated one-shot OOS on
# 2024-2026 (7-sport inactivity decay & age curve bake-off, piero_univ_p90):
#   * Cross-league last_match_date + decayed match weight W_last from opta_lineups
#     (eliminates 77.6% fake single-league transfer gaps).
#   * Bayesian sample-weight decay over elapsed inactivity days_inactive:
#       dec    = exp(-days_inactive / 603.0)
#       shrink = (dec * (W_last + 9.04)) / (dec * W_last + 9.04)
#     Shrinks lead over replacement smoothly; days_inactive == 0 => shrink == 1.
#   * Additive longitudinal concave age delta (peak = 25.6):
#       mu_age(a) = -0.0009685 * max(0, 25.6 - a)^2 - 0.0004155 * max(0, a - 25.6)^2
#       delta     = mu_age(age_now) - mu_age(age_last)
#     Players with missing DOB or missing last_match_date gracefully get 0.

FOOTBALL_AGE_PEAK        <- 25.6
FOOTBALL_AGE_C_YOUNG     <- 0.0009685
FOOTBALL_AGE_C_OLD       <- 0.0004155
FOOTBALL_M7B_DECAY_DAYS  <- 603.0
FOOTBALL_M7B_PRIOR_GAMES <- 9.04
FOOTBALL_M7B_MU_REPL     <- -0.0367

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

#' Compute per-player cross-league effective match weight W_last as of each
#' player's last_match_date (matching panna::project_player_rating_asof()).
compute_lineup_w_last <- function(lineups, ref_date,
                                  decay_days = FOOTBALL_M7B_DECAY_DAYS,
                                  min_match_minutes = 15) {
  lu <- data.table::as.data.table(lineups)
  if (!all(c("player_id", "match_date") %in% names(lu))) {
    return(data.table::data.table(player_id = character(), W_last = numeric()))
  }
  ref_date <- as.Date(ref_date)
  mins_col <- if ("minutes_played" %in% names(lu)) as.numeric(lu$minutes_played) else rep(90, nrow(lu))
  dt <- data.table::data.table(
    player_id = as.character(lu$player_id),
    match_date = as.Date(substr(as.character(lu$match_date), 1L, 10L)),
    mins = mins_col
  )
  dt <- dt[!is.na(player_id) & !is.na(match_date) & match_date <= ref_date &
             !is.na(mins) & mins >= min_match_minutes]
  if (!nrow(dt)) {
    return(data.table::data.table(player_id = character(), W_last = numeric()))
  }
  dt[, .m_wt := pmin(pmax(mins / 90, 0.15), 1.40)]
  dt[, .last_d := max(match_date), by = player_id]
  dt[, .w := .m_wt * exp(-as.numeric(.last_d - match_date) / decay_days)]
  dt[, .(W_last = sum(.w, na.rm = TRUE)), by = player_id]
}

#' Compute per-row M7b Bayesian shrinkage factor and additive concave age delta
#' for ratings rows carrying player_id and last_match_date.
compute_m7b_age_factors <- function(player_id, last_match_date, ref_date,
                                    w_last_dt = NULL, dob_df = NULL,
                                    decay_days = FOOTBALL_M7B_DECAY_DAYS,
                                    prior_games = FOOTBALL_M7B_PRIOR_GAMES) {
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
  if (!is.null(w_last_dt) && nrow(w_last_dt) > 0L) {
    m <- match(pid, as.character(w_last_dt$player_id))
    hit <- !is.na(m) & is.finite(w_last_dt$W_last[m]) & w_last_dt$W_last[m] > 0
    w_last[hit] <- w_last_dt$W_last[m[hit]]
  }

  dec <- exp(-days_inactive / decay_days)
  shrink <- (dec * (w_last + prior_games)) / (dec * w_last + prior_games)
  shrink[!is.finite(shrink)] <- 1.0

  dob_vec <- rep(as.Date(NA), n)
  if (!is.null(dob_df) && nrow(dob_df) > 0L) {
    dob_col <- intersect(c("dob", "date_of_birth"), names(dob_df))[1L]
    if (!is.na(dob_col) && "player_id" %in% names(dob_df)) {
      m_dob <- match(pid, as.character(dob_df$player_id))
      dob_vec <- as.Date(substr(as.character(dob_df[[dob_col]][m_dob]), 1L, 10L))
    }
  }
  age_now  <- as.numeric(ref_date - dob_vec) / 365.25
  age_last <- as.numeric(lmd - dob_vec) / 365.25
  age_delta <- football_age_delta(age_now, age_last)

  list(
    days_inactive = days_inactive,
    w_last = w_last,
    shrink = shrink,
    age_delta = age_delta,
    n_dob = sum(!is.na(dob_vec))
  )
}
