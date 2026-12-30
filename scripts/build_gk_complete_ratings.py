#!/usr/bin/env python3
"""Build Complete 4-Pillar Goalkeeper Skill Ratings Parquet (football/gk-complete-ratings.parquet).

Strictly causal (< match_date) time-decayed Empirical Bayes across 4 pillars:
  1. Shot-Stopping  : GSAA / 100 xGOT (Gamma-Poisson EB, k_prior=120 xGOT;
                      mirrors scripts/build_finishing_gk_ratings.R)
  2. Cross-Claiming : Good high claims above causal xClaim / 100 opp crosses
                      (Gamma-Poisson EB, k_prior=20 xClaims)
  3. Sweeping       : Accurate keeper sweeper actions above baseline / 90
                      (Gamma-Poisson EB, k_prior=25 90s)
  4. Distribution   : Pass completion above expected given pass length & launch share
                      (causal 3-tier GK-xPass: short/medium vs targeted long ball vs launch,
                      league-shrunk to remove Championship/Serie-A duel-rate skew;
                      Normal-Binomial EB, k_prior=600 passes)

Sign convention: `positive_is_good` on all 4 pillars and the composite.
Outputs a browser/hyparquet-safe SNAPPY-compressed Parquet (int32/float64/string/bool).

Usage:
    python scripts/build_gk_complete_ratings.py \
        --opta-dir data/opta \
        --xmetrics ../panna/data-raw/cache/epv/opta_xmetrics_bymatch.parquet \
        --out blog/gk-complete-ratings.parquet
"""
from __future__ import annotations

import argparse
import math
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent

KEEP_LEAGUES: tuple[str, ...] = (
    "ENG", "ESP", "GER", "ITA", "FRA", "UCL", "UEL", "UECL",
    "ENG2", "NED", "POR", "BEL", "TUR", "SCO", "BRA", "ARG", "MLS", "MEX", "AUS", "SAU",
    "WC", "EURO", "COPA", "AFCON", "CWC", "CAFCL", "ACLE",
)
INTL_LEAGUES: frozenset[str] = frozenset({
    "WC", "World_Cup", "UEFA_Euros", "Copa_America", "AFCON", "AFC_Asian_Cup",
    "EURO", "COPA", "CWC",
})

# Browser/hyparquet-safe schema (int32/float64/string/bool — NO int64 BigInt traps)
OUTPUT_SCHEMA = pa.schema([
    ("rank", pa.int32()),
    ("player_id", pa.string()),
    ("player_name", pa.string()),
    ("team", pa.string()),
    ("league", pa.string()),
    ("last_match_date", pa.string()),
    ("matches", pa.int32()),
    ("matches_ps", pa.int32()),
    ("minutes", pa.int32()),
    ("xgot_faced", pa.float64()),
    ("goals_conceded", pa.int32()),
    ("gsaa_total", pa.float64()),
    ("saved_per_100_xgot", pa.float64()),
    ("saved_sd_100", pa.float64()),
    ("form_180d_saved_100", pa.float64()),
    ("good_high_claims", pa.int32()),
    ("opp_crosses_faced", pa.int32()),
    ("claims_above_exp_per_100x", pa.float64()),
    ("claims_above_exp_pct", pa.float64()),
    ("claim_success_pct", pa.float64()),
    ("acc_sweeper_total", pa.int32()),
    ("sweeps_per_90", pa.float64()),
    ("sweeps_above_exp_per_90", pa.float64()),
    ("sweep_success_pct", pa.float64()),
    ("passes_attempted", pa.int32()),
    ("gk_xpass_over_100", pa.float64()),
    ("long_ball_share_pct", pa.float64()),
    ("launch_share_pct", pa.float64()),
    ("long_ball_acc_pct", pa.float64()),
    ("event_xpass_raw_100", pa.float64()),
    ("sign_convention", pa.string()),
    ("z_shotstop", pa.float64()),
    ("z_claim", pa.float64()),
    ("z_sweep", pa.float64()),
    ("z_dist", pa.float64()),
    ("complete_gk_z", pa.float64()),
    ("goals_38_shotstop", pa.float64()),
    ("goals_38_claim", pa.float64()),
    ("goals_38_sweep", pa.float64()),
    ("goals_38_dist", pa.float64()),
    ("complete_gk_goals_38", pa.float64()),
    ("is_active", pa.bool_()),
])


def _sql_path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def _default_xmetrics(opta_dir: Path) -> Path:
    panna_cache = REPO_ROOT.parent / "panna" / "data-raw" / "cache" / "epv" / "opta_xmetrics_bymatch.parquet"
    if panna_cache.exists():
        return panna_cache
    return opta_dir / "opta_xmetrics_bymatch.parquet"


def _pearson_r(x: np.ndarray, y: np.ndarray) -> float:
    x_c = x - x.mean()
    y_c = y - y.mean()
    denom = float(np.sqrt(np.dot(x_c, x_c) * np.dot(y_c, y_c)))
    return float(np.dot(x_c, y_c) / denom) if denom > 0.0 else float("nan")


def _spearman_rho(x: np.ndarray, y: np.ndarray) -> float:
    rx = pd.Series(x).rank(method="average").to_numpy(dtype=np.float64)
    ry = pd.Series(y).rank(method="average").to_numpy(dtype=np.float64)
    return _pearson_r(rx, ry)


def load_gk_match_data(
    opta_dir: Path,
    xmetrics_path: Path,
    max_date: str | None = None,
) -> pd.DataFrame:
    fixtures_path = opta_dir / "opta_fixtures.parquet"
    player_stats_path = opta_dir / "opta_player_stats.parquet"
    for label, p in [
        ("opta_fixtures.parquet", fixtures_path),
        ("opta_player_stats.parquet", player_stats_path),
        ("opta_xmetrics_bymatch.parquet", xmetrics_path),
    ]:
        if not p.exists():
            raise FileNotFoundError(f"Missing required input {label}: {p}")

    con = duckdb.connect()
    lg_sql = ",".join(f"'{x}'" for x in KEEP_LEAGUES)
    max_date_clause = ""
    if max_date:
        pd.Timestamp(max_date)  # validate ISO date format
        safe_date = max_date.replace("'", "")
        max_date_clause = f"AND COALESCE(fx.fx_date, ps.ps_date) <= DATE '{safe_date}'"

    q = f"""
    WITH fx AS (
        SELECT CAST(match_id AS VARCHAR) AS match_id,
               TRY_CAST(SUBSTR(CAST(match_date AS VARCHAR), 1, 10) AS DATE) AS fx_date
        FROM '{_sql_path(fixtures_path)}'
        WHERE match_date IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (PARTITION BY CAST(match_id AS VARCHAR) ORDER BY match_date DESC) = 1
    ),
    team_stats AS (
        SELECT CAST(match_id AS VARCHAR) AS match_id,
               CAST(team_id AS VARCHAR) AS team_id,
               SUM(COALESCE(totalCross, 0)) AS team_crosses,
               SUM(COALESCE(totalCrossNocorner, 0)) AS team_crosses_open,
               SUM(COALESCE(totalCornersIntobox, 0)) AS team_corners_box,
               SUM(COALESCE(freekickCross, 0)) AS team_fk_crosses
        FROM '{_sql_path(player_stats_path)}'
        GROUP BY 1, 2
    ),
    opp_stats AS (
        SELECT a.match_id, a.team_id,
               b.team_crosses AS opp_crosses,
               b.team_crosses_open AS opp_crosses_open,
               b.team_corners_box AS opp_corners_box,
               b.team_fk_crosses AS opp_fk_crosses
        FROM team_stats a
        JOIN team_stats b ON a.match_id = b.match_id AND a.team_id <> b.team_id
    ),
    ps_gk AS (
        SELECT CAST(match_id AS VARCHAR) AS match_id,
               CAST(player_id AS VARCHAR) AS player_id,
               CAST(team_id AS VARCHAR) AS team_id,
               player_name AS ps_player_name,
               team_name AS ps_team_name,
               competition,
               season AS ps_season,
               TRY_CAST(SUBSTR(CAST(match_date AS VARCHAR), 1, 10) AS DATE) AS ps_date,
               COALESCE(minsPlayed, 0) AS mins_played,
               COALESCE(totalHighClaim, 0) AS tot_hc,
               COALESCE(goodHighClaim, 0) AS good_hc,
               COALESCE(crossNotClaimed, 0) AS drop_hc,
               COALESCE(punches, 0) AS punches,
               COALESCE(totalKeeperSweeper, 0) AS tot_swp,
               COALESCE(accurateKeeperSweeper, 0) AS acc_swp,
               COALESCE(gkSmother, 0) AS smother,
               COALESCE(totalPass, 0) AS ps_pass_att,
               COALESCE(accuratePass, 0) AS ps_pass_cmp,
               COALESCE(totalLongBalls, 0) AS ps_lb_att,
               COALESCE(accurateLongBalls, 0) AS ps_lb_cmp,
               COALESCE(totalLaunches, 0) AS ps_lch_att,
               COALESCE(accurateLaunches, 0) AS ps_lch_cmp
        FROM '{_sql_path(player_stats_path)}'
        WHERE position = 'Goalkeeper' AND COALESCE(minsPlayed, 0) >= 1
        QUALIFY ROW_NUMBER() OVER (PARTITION BY CAST(match_id AS VARCHAR), CAST(player_id AS VARCHAR) ORDER BY minsPlayed DESC) = 1
    ),
    xm AS (
        SELECT CAST(match_id AS VARCHAR) AS match_id,
               CAST(player_id AS VARCHAR) AS player_id,
               CAST(team_id AS VARCHAR) AS team_id,
               player_name AS xm_player_name,
               team_name AS xm_team_name,
               league,
               season AS xm_season,
               xgot_faced,
               goals_conceded,
               gsaa,
               gsaa_minutes,
               passes_attempted,
               passes_completed,
               sum_xpass
        FROM '{_sql_path(xmetrics_path)}'
        WHERE league IN ({lg_sql})
        QUALIFY ROW_NUMBER() OVER (PARTITION BY CAST(match_id AS VARCHAR), CAST(player_id AS VARCHAR) ORDER BY COALESCE(xgot_faced, -1) DESC) = 1
    )
    SELECT
        xm.match_id,
        xm.player_id,
        COALESCE(xm.xm_player_name, ps.ps_player_name) AS player_name,
        COALESCE(xm.xm_team_name, ps.ps_team_name) AS team_name,
        xm.league,
        COALESCE(xm.xm_season, ps.ps_season) AS season,
        COALESCE(fx.fx_date, ps.ps_date) AS match_date,
        COALESCE(ps.mins_played, xm.gsaa_minutes, 90.0) AS mins_played,
        CASE WHEN ps.match_id IS NOT NULL THEN 1 ELSE 0 END AS has_ps,
        xm.xgot_faced,
        xm.goals_conceded,
        xm.passes_attempted,
        xm.passes_completed,
        xm.sum_xpass,
        ps.tot_hc, ps.good_hc, ps.drop_hc, ps.punches,
        ps.tot_swp, ps.acc_swp, ps.smother,
        ps.ps_pass_att, ps.ps_pass_cmp, ps.ps_lb_att, ps.ps_lb_cmp,
        ps.ps_lch_att, ps.ps_lch_cmp,
        os.opp_crosses, os.opp_crosses_open, os.opp_corners_box, os.opp_fk_crosses
    FROM xm
    LEFT JOIN ps_gk ps ON xm.match_id = ps.match_id AND xm.player_id = ps.player_id
    LEFT JOIN fx ON xm.match_id = fx.match_id
    LEFT JOIN opp_stats os ON ps.match_id = os.match_id AND ps.team_id = os.team_id
    WHERE (xm.xgot_faced > 0 OR ps.match_id IS NOT NULL)
      AND COALESCE(fx.fx_date, ps.ps_date) IS NOT NULL
      {max_date_clause}
    ORDER BY match_date, match_id, player_id
    """
    df = con.execute(q).df()
    con.close()

    df = df[(df["has_ps"] == 1) | (df["xgot_faced"].fillna(0) > 0)].copy()
    df["match_date"] = pd.to_datetime(df["match_date"])
    if max_date:
        assert df["match_date"].max() <= pd.Timestamp(max_date), (
            f"Date cutoff violation: {df['match_date'].max().date()} > {max_date}"
        )
    df = df.sort_values(["match_date", "match_id", "player_id"]).reset_index(drop=True)
    return df


def poisson_deviance(y: np.ndarray, mu: np.ndarray) -> float:
    mu = np.maximum(mu, 1e-9)
    y_safe = np.where(y > 0, y, 1.0)
    term = np.where(y > 0, y * np.log(y_safe / mu) - (y - mu), mu)
    return 2.0 * float(np.mean(term))


def resolve_active_since(max_match_date: pd.Timestamp, active_since: str | None) -> str:
    if active_since:
        pd.Timestamp(active_since)
        return active_since
    # Auto-refreshable July 1 cutoff spanning the latest completed + current season:
    # e.g. on 2026-09-27 -> 2025-07-01; on 2027-03-15 -> 2025-07-01; on 2027-09-01 -> 2026-07-01.
    yr = max_match_date.year - 1 if max_match_date.month >= 7 else max_match_date.year - 2
    return f"{yr}-07-01"


def run_causal_eb_complete_gk(
    df: pd.DataFrame,
    *,
    k_ss: float = 120.0,
    k_xc: float = 20.0,
    k_swp: float = 25.0,
    k_dist: float = 600.0,
    k_lg_pass: float = 2000.0,
    half_life_days: float = 1460.0,
    fast_half_life_days: float = 180.0,
    active_since: str | None = None,
) -> tuple[pd.DataFrame, dict[str, dict[str, Any]], dict[str, Any]]:
    n = len(df)
    uniq_p, p_idx_all = np.unique(df["player_id"].values, return_inverse=True)
    n_p = len(uniq_p)
    uniq_lg, lg_idx_all = np.unique(df["league"].fillna("UNK").values, return_inverse=True)
    n_lg = len(uniq_lg)

    days = (df["match_date"].values.astype("datetime64[D]") - np.datetime64("1970-01-01")).astype(np.float64)
    mins = df["mins_played"].fillna(90.0).values.astype(np.float64)
    min90 = np.clip(mins, 1.0, 120.0) / 90.0
    has_ps = df["has_ps"].values.astype(np.int8)

    # Pillar 1: Shot-Stopping
    xf = df["xgot_faced"].fillna(0.0).values.astype(np.float64)
    gc = df["goals_conceded"].fillna(0.0).values.astype(np.float64)
    valid_ss = (xf > 0) & np.isfinite(gc)

    # Pillar 2: Cross-Claiming
    good_hc = df["good_hc"].fillna(0.0).values.astype(np.float64)
    tot_hc = df["tot_hc"].fillna(0.0).values.astype(np.float64)
    opp_x = df["opp_crosses"].fillna(0.0).values.astype(np.float64)
    opp_open = df["opp_crosses_open"].fillna(0.0).values.astype(np.float64)
    opp_corn = df["opp_corners_box"].fillna(0.0).values.astype(np.float64)
    opp_fk = df["opp_fk_crosses"].fillna(0.0).values.astype(np.float64)
    valid_xc = (has_ps == 1) & (opp_x > 0) & (mins >= 1)

    # Pillar 3: Sweeping
    acc_swp = df["acc_swp"].fillna(0.0).values.astype(np.float64)
    tot_swp = df["tot_swp"].fillna(0.0).values.astype(np.float64)
    valid_swp = (has_ps == 1) & (mins >= 1)

    # Pillar 4: 3-Tier Length/Launch GK-xPass (strictly non-overlapping strata)
    ps_pa = df["ps_pass_att"].fillna(0.0).values.astype(np.float64)
    ps_pc = df["ps_pass_cmp"].fillna(0.0).values.astype(np.float64)
    lb_pa = np.minimum(ps_pa, df["ps_lb_att"].fillna(0.0).values.astype(np.float64))
    lb_pc = np.minimum(ps_pc, df["ps_lb_cmp"].fillna(0.0).values.astype(np.float64))
    lch_pa = np.minimum(lb_pa, df["ps_lch_att"].fillna(0.0).values.astype(np.float64))
    lch_pc = np.minimum(lb_pc, df["ps_lch_cmp"].fillna(0.0).values.astype(np.float64))
    tlong_pa = np.maximum(0.0, lb_pa - lch_pa)
    tlong_pc = np.maximum(0.0, lb_pc - lch_pc)
    short_pa = np.maximum(0.0, ps_pa - lb_pa)
    short_pc = np.maximum(0.0, ps_pc - lb_pc)
    valid_dist = (has_ps == 1) & (ps_pa > 0)

    # Event-level xPass from xmetrics_bymatch (side-by-side reference)
    ev_pa = df["passes_attempted"].fillna(0.0).values.astype(np.float64)
    ev_pc = df["passes_completed"].fillna(0.0).values.astype(np.float64)
    ev_sxp = df["sum_xpass"].fillna(0.0).values.astype(np.float64)

    # Player state arrays
    last_day = np.full(n_p, np.nan, dtype=np.float64)

    acc_gc = np.zeros(n_p); acc_xf = np.zeros(n_p)
    fast_gc = np.zeros(n_p); fast_xf = np.zeros(n_p)

    acc_ghc = np.zeros(n_p); acc_xcl = np.zeros(n_p)
    fast_ghc = np.zeros(n_p); fast_xcl = np.zeros(n_p)

    acc_aswp = np.zeros(n_p); acc_m90 = np.zeros(n_p)
    fast_aswp = np.zeros(n_p); fast_m90 = np.zeros(n_p)

    acc_dover = np.zeros(n_p); acc_dpa = np.zeros(n_p)
    fast_dover = np.zeros(n_p); fast_dpa = np.zeros(n_p)

    # Career totals (undecayed)
    tot_m = np.zeros(n_p, dtype=np.int32)
    tot_m_ps = np.zeros(n_p, dtype=np.int32)
    tot_min = np.zeros(n_p)
    tot_xf_arr = np.zeros(n_p); tot_gc_arr = np.zeros(n_p)
    tot_ghc_arr = np.zeros(n_p); tot_thc_arr = np.zeros(n_p); tot_ox_arr = np.zeros(n_p)
    tot_aswp_arr = np.zeros(n_p); tot_tswp_arr = np.zeros(n_p)
    tot_pa_arr = np.zeros(n_p); tot_pc_arr = np.zeros(n_p)
    tot_lb_att_arr = np.zeros(n_p); tot_lb_cmp_arr = np.zeros(n_p)
    tot_lch_att_arr = np.zeros(n_p); tot_lch_cmp_arr = np.zeros(n_p)
    tot_ev_pa = np.zeros(n_p); tot_ev_pc = np.zeros(n_p); tot_ev_sxp = np.zeros(n_p)

    # Causal global + league-level baselines
    g_gc = 0.0; g_xf = 0.0
    g_ghc = 0.0; g_ox = 0.0
    xtx = np.eye(3) * 1e-3
    xty = np.array([0.038, 0.029, 0.031]) * 1e-3
    g_xc_n = 0
    g_aswp = 0.0; g_m90 = 0.0

    # 3-tier global and per-league pass accumulators (strictly causal)
    g_sp = 0.0; g_sc = 0.0
    g_tp = 0.0; g_tc = 0.0
    g_lp = 0.0; g_lc = 0.0
    lg_sp = np.zeros(n_lg); lg_sc = np.zeros(n_lg)
    lg_tp = np.zeros(n_lg); lg_tc = np.zeros(n_lg)
    lg_lp = np.zeros(n_lg); lg_lc = np.zeros(n_lg)

    # Pre-match causal predictions for OOS verification
    pred_gc_base = np.full(n, np.nan); pred_gc_eb = np.full(n, np.nan)
    pred_hc_base = np.full(n, np.nan); pred_hc_eb = np.full(n, np.nan)
    pred_swp_base = np.full(n, np.nan); pred_swp_eb = np.full(n, np.nan)
    pred_pc_base = np.full(n, np.nan); pred_pc_eb = np.full(n, np.nan)
    prior_matches_arr = np.zeros(n, dtype=np.int32)

    ln2 = math.log(2.0)
    d_chg = np.concatenate(([0], np.where(days[1:] != days[:-1])[0] + 1, [n]))

    for b in range(len(d_chg) - 1):
        i0, i1 = int(d_chg[b]), int(d_chg[b + 1])
        cur_day = days[i0]
        p_idx = p_idx_all[i0:i1]
        u_p = np.unique(p_idx)

        alpha_gc = (g_gc / g_xf) if g_xf > 100.0 else 1.0
        alpha_swp = (g_aswp / g_m90) if g_m90 > 100.0 else 0.41
        if g_xc_n >= 500:
            beta_xc = np.clip(np.linalg.solve(xtx, xty), 0.005, 0.15)
        else:
            beta_xc = np.array([0.038, 0.029, 0.031])

        r_short_g = (g_sc / g_sp) if g_sp > 500.0 else 0.984
        r_tlong_g = (g_tc / g_tp) if g_tp > 500.0 else 0.453
        r_lch_g = (g_lc / g_lp) if g_lp > 500.0 else 0.302

        r_short_lg = (k_lg_pass * r_short_g + lg_sc) / (k_lg_pass + lg_sp)
        r_tlong_lg = (k_lg_pass * r_tlong_g + lg_tc) / (k_lg_pass + lg_tp)
        r_lch_lg = (k_lg_pass * r_lch_g + lg_lc) / (k_lg_pass + lg_lp)

        prev_days = last_day[u_p]
        has_prev = ~np.isnan(prev_days)
        if np.any(has_prev):
            up_prev = u_p[has_prev]
            dd = np.maximum(0.0, cur_day - last_day[up_prev])
            dec_s = np.exp(-ln2 * dd / half_life_days)
            dec_f = np.exp(-ln2 * dd / fast_half_life_days)

            acc_gc[up_prev] *= dec_s; acc_xf[up_prev] *= dec_s
            fast_gc[up_prev] *= dec_f; fast_xf[up_prev] *= dec_f

            acc_ghc[up_prev] *= dec_s; acc_xcl[up_prev] *= dec_s
            fast_ghc[up_prev] *= dec_f; fast_xcl[up_prev] *= dec_f

            acc_aswp[up_prev] *= dec_s; acc_m90[up_prev] *= dec_s
            fast_aswp[up_prev] *= dec_f; fast_m90[up_prev] *= dec_f

            acc_dover[up_prev] *= dec_s; acc_dpa[up_prev] *= dec_s
            fast_dover[up_prev] *= dec_f; fast_dpa[up_prev] *= dec_f

        prior_matches_arr[i0:i1] = tot_m[p_idx]

        # 1. Shot-stopping pre-match prediction
        m_ss_b = valid_ss[i0:i1]
        if np.any(m_ss_b):
            idx_s = np.arange(i0, i1)[m_ss_b]
            pp_s = p_idx_all[idx_s]
            raw_rate_ss = (k_ss * alpha_gc + acc_gc[pp_s]) / (k_ss + acc_xf[pp_s])
            pred_gc_base[idx_s] = alpha_gc * xf[idx_s]
            pred_gc_eb[idx_s] = raw_rate_ss * xf[idx_s]

        # 2. Cross-claiming pre-match prediction
        m_xc_b = valid_xc[i0:i1]
        xcl_day = np.zeros(i1 - i0)
        if np.any(m_xc_b):
            idx_c = np.arange(i0, i1)[m_xc_b]
            pp_c = p_idx_all[idx_c]
            x_c = np.maximum(
                0.02,
                (beta_xc[0] * opp_open[idx_c] + beta_xc[1] * opp_corn[idx_c] + beta_xc[2] * opp_fk[idx_c]) * min90[idx_c],
            )
            xcl_day[m_xc_b] = x_c
            mult_xc = (k_xc * 1.0 + acc_ghc[pp_c]) / (k_xc + acc_xcl[pp_c])
            pred_hc_base[idx_c] = x_c
            pred_hc_eb[idx_c] = mult_xc * x_c

        # 3. Sweeping pre-match prediction
        m_sw_b = valid_swp[i0:i1]
        if np.any(m_sw_b):
            idx_w = np.arange(i0, i1)[m_sw_b]
            pp_w = p_idx_all[idx_w]
            rate_swp = (k_swp * alpha_swp + acc_aswp[pp_w]) / (k_swp + acc_m90[pp_w])
            pred_swp_base[idx_w] = alpha_swp * min90[idx_w]
            pred_swp_eb[idx_w] = rate_swp * min90[idx_w]

        # 4. Distribution (3-tier length/launch GK-xPass) pre-match prediction
        m_d_b = valid_dist[i0:i1]
        exp_pc_day = np.zeros(i1 - i0)
        if np.any(m_d_b):
            idx_d = np.arange(i0, i1)[m_d_b]
            pp_d = p_idx_all[idx_d]
            ll_d = lg_idx_all[idx_d]
            exp_pc = (
                r_short_lg[ll_d] * short_pa[idx_d]
                + r_tlong_lg[ll_d] * tlong_pa[idx_d]
                + r_lch_lg[ll_d] * lch_pa[idx_d]
            )
            exp_pc_day[m_d_b] = exp_pc
            over_rate = acc_dover[pp_d] / (k_dist + acc_dpa[pp_d])
            pred_pc_base[idx_d] = exp_pc
            pred_pc_eb[idx_d] = np.clip(exp_pc + over_rate * ps_pa[idx_d], 0.0, ps_pa[idx_d])

        # Update state with cur_day observations
        for k, j in enumerate(range(i0, i1)):
            pp = p_idx_all[j]
            ll = lg_idx_all[j]
            tot_m[pp] += 1
            tot_min[pp] += mins[j]
            last_day[pp] = cur_day
            tot_ev_pa[pp] += ev_pa[j]; tot_ev_pc[pp] += ev_pc[j]; tot_ev_sxp[pp] += ev_sxp[j]

            if valid_ss[j]:
                acc_gc[pp] += gc[j]; acc_xf[pp] += xf[j]
                fast_gc[pp] += gc[j]; fast_xf[pp] += xf[j]
                tot_gc_arr[pp] += gc[j]; tot_xf_arr[pp] += xf[j]
                g_gc += gc[j]; g_xf += xf[j]

            if valid_xc[j]:
                xc_j = xcl_day[k]
                acc_ghc[pp] += good_hc[j]; acc_xcl[pp] += xc_j
                fast_ghc[pp] += good_hc[j]; fast_xcl[pp] += xc_j
                tot_ghc_arr[pp] += good_hc[j]; tot_thc_arr[pp] += tot_hc[j]
                tot_ox_arr[pp] += opp_x[j] * min90[j]
                g_ghc += good_hc[j]; g_ox += opp_x[j] * min90[j]
                xv = np.array([opp_open[j], opp_corn[j], opp_fk[j]]) * min90[j]
                xtx += np.outer(xv, xv)
                xty += xv * good_hc[j]
                g_xc_n += 1

            if valid_swp[j]:
                tot_m_ps[pp] += 1
                acc_aswp[pp] += acc_swp[j]; acc_m90[pp] += min90[j]
                fast_aswp[pp] += acc_swp[j]; fast_m90[pp] += min90[j]
                tot_aswp_arr[pp] += acc_swp[j]; tot_tswp_arr[pp] += tot_swp[j]
                g_aswp += acc_swp[j]; g_m90 += min90[j]

            if valid_dist[j]:
                over_j = ps_pc[j] - exp_pc_day[k]
                acc_dover[pp] += over_j; acc_dpa[pp] += ps_pa[j]
                fast_dover[pp] += over_j; fast_dpa[pp] += ps_pa[j]
                tot_pa_arr[pp] += ps_pa[j]; tot_pc_arr[pp] += ps_pc[j]
                tot_lb_att_arr[pp] += lb_pa[j]; tot_lb_cmp_arr[pp] += lb_pc[j]
                tot_lch_att_arr[pp] += lch_pa[j]; tot_lch_cmp_arr[pp] += lch_pc[j]
                g_sp += short_pa[j]; g_sc += short_pc[j]
                g_tp += tlong_pa[j]; g_tc += tlong_pc[j]
                g_lp += lch_pa[j]; g_lc += lch_pc[j]
                lg_sp[ll] += short_pa[j]; lg_sc[ll] += short_pc[j]
                lg_tp[ll] += tlong_pa[j]; lg_tc[ll] += tlong_pc[j]
                lg_lp[ll] += lch_pa[j]; lg_lc[ll] += lch_pc[j]

    # Strictly causal OOS verification (matches >= 2018-08-01, >=10 prior matches)
    oos_mask = (df["match_date"] >= "2018-08-01").values & (prior_matches_arr >= 10)
    oos_report: dict[str, dict[str, Any]] = {}

    m1 = oos_mask & valid_ss & np.isfinite(pred_gc_eb)
    b1, e1 = poisson_deviance(gc[m1], pred_gc_base[m1]), poisson_deviance(gc[m1], pred_gc_eb[m1])
    oos_report["1. Shot-Stopping"] = {
        "n_obs": int(m1.sum()), "metric": "Poisson Deviance (goals_conceded)",
        "baseline": b1, "causal_eb": e1, "delta": e1 - b1, "pct_gain": 100.0 * (b1 - e1) / b1,
    }

    m2 = oos_mask & valid_xc & np.isfinite(pred_hc_eb)
    b2, e2 = poisson_deviance(good_hc[m2], pred_hc_base[m2]), poisson_deviance(good_hc[m2], pred_hc_eb[m2])
    oos_report["2. Cross-Claiming"] = {
        "n_obs": int(m2.sum()), "metric": "Poisson Deviance (goodHighClaim)",
        "baseline": b2, "causal_eb": e2, "delta": e2 - b2, "pct_gain": 100.0 * (b2 - e2) / b2,
    }

    m3 = oos_mask & valid_swp & np.isfinite(pred_swp_eb)
    b3, e3 = poisson_deviance(acc_swp[m3], pred_swp_base[m3]), poisson_deviance(acc_swp[m3], pred_swp_eb[m3])
    oos_report["3. Sweeping"] = {
        "n_obs": int(m3.sum()), "metric": "Poisson Deviance (accKeeperSweeper)",
        "baseline": b3, "causal_eb": e3, "delta": e3 - b3, "pct_gain": 100.0 * (b3 - e3) / b3,
    }

    m4 = oos_mask & valid_dist & np.isfinite(pred_pc_eb)
    b4 = float(np.mean((ps_pc[m4] - pred_pc_base[m4]) ** 2))
    e4 = float(np.mean((ps_pc[m4] - pred_pc_eb[m4]) ** 2))
    oos_report["4. Distribution (GK-xPass)"] = {
        "n_obs": int(m4.sum()), "metric": "MSE (accuratePass)",
        "baseline": b4, "causal_eb": e4, "delta": e4 - b4, "pct_gain": 100.0 * (b4 - e4) / b4,
    }

    # End-of-sample snapshot
    end_day = float(np.max(days))
    alpha_gc_end = g_gc / max(1.0, g_xf)
    alpha_swp_end = g_aswp / max(1.0, g_m90)
    alpha_xc_end = g_ghc / max(1.0, g_ox)
    r_short_end = g_sc / max(1.0, g_sp)
    r_tlong_end = g_tc / max(1.0, g_tp)
    r_lch_end = g_lc / max(1.0, g_lp)

    dd_end = np.maximum(0.0, end_day - last_day)
    dec_s_end = np.exp(-ln2 * dd_end / half_life_days)
    dec_f_end = np.exp(-ln2 * dd_end / fast_half_life_days)

    # 1. Shot-stopping
    egc = acc_gc * dec_s_end; exf = acc_xf * dec_s_end
    conc_mult = ((k_ss * alpha_gc_end + egc) / (k_ss + exf)) / alpha_gc_end
    saved_per_100 = (1.0 - conc_mult) * 100.0
    ss_sd_100 = (1.0 / np.sqrt(np.maximum(1.0, k_ss * alpha_gc_end + egc))) * 100.0
    fgc = fast_gc * dec_f_end; fxf = fast_xf * dec_f_end
    form_saved_100 = (1.0 - ((k_ss * 0.5 * alpha_gc_end + fgc) / (k_ss * 0.5 + fxf)) / alpha_gc_end) * 100.0

    # 2. Cross-claiming
    eghc = acc_ghc * dec_s_end; excl = acc_xcl * dec_s_end
    claim_mult = (k_xc * 1.0 + eghc) / (k_xc + excl)
    claims_above_exp_per_100x = (claim_mult - 1.0) * (100.0 * alpha_xc_end)
    claims_above_exp_pct = (claim_mult - 1.0) * 100.0
    claim_succ_pct = 100.0 * (tot_ghc_arr / np.maximum(1.0, tot_thc_arr))

    # 3. Sweeping
    easwp = acc_aswp * dec_s_end; em90 = acc_m90 * dec_s_end
    swp_rate_90 = (k_swp * alpha_swp_end + easwp) / (k_swp + em90)
    sweeps_above_exp_per_90 = swp_rate_90 - alpha_swp_end
    sweep_succ_pct = 100.0 * (tot_aswp_arr / np.maximum(1.0, tot_tswp_arr))

    # 4. Distribution (3-tier length/launch GK-xPass)
    edover = acc_dover * dec_s_end; edpa = acc_dpa * dec_s_end
    gk_xpass_over_100 = 100.0 * (edover / (k_dist + edpa))
    long_ball_share = 100.0 * (tot_lb_att_arr / np.maximum(1.0, tot_pa_arr))
    launch_share = 100.0 * (tot_lch_att_arr / np.maximum(1.0, tot_pa_arr))
    lb_acc_pct = 100.0 * (tot_lb_cmp_arr / np.maximum(1.0, tot_lb_att_arr))
    ev_xpass_raw_100 = 100.0 * ((tot_ev_pc - tot_ev_sxp) / np.maximum(1.0, tot_ev_pa))

    # Metadata (latest club team/league)
    meta_all = df.groupby("player_id", sort=False).agg(
        player_name=("player_name", "last"),
        team=("team_name", "last"),
        league=("league", "last"),
        last_match_date=("match_date", "max"),
    )
    club_df = df[~df["league"].isin(INTL_LEAGUES) & df["team_name"].notna()]
    meta_club = club_df.groupby("player_id", sort=False).agg(
        club_team=("team_name", "last"),
        club_league=("league", "last"),
    )
    meta = meta_all.join(meta_club, how="left").reindex(uniq_p)
    player_name_final = meta["player_name"].fillna(pd.Series(uniq_p, index=uniq_p)).astype(str).values
    team_final = meta["club_team"].fillna(meta["team"]).fillna("Unknown").astype(str).values
    league_final = meta["club_league"].fillna(meta["league"]).fillna("UNK").astype(str).values

    lb = pd.DataFrame({
        "player_id": uniq_p.astype(str),
        "player_name": player_name_final,
        "team": team_final,
        "league": league_final,
        "last_match_date": pd.to_datetime(meta["last_match_date"].values).strftime("%Y-%m-%d"),
        "matches": tot_m.astype(np.int32),
        "matches_ps": tot_m_ps.astype(np.int32),
        "minutes": np.round(tot_min, 0).astype(np.int32),
        "xgot_faced": np.round(tot_xf_arr, 1),
        "goals_conceded": np.round(tot_gc_arr, 0).astype(np.int32),
        "gsaa_total": np.round(tot_xf_arr * alpha_gc_end - tot_gc_arr, 1),
        "saved_per_100_xgot": np.round(saved_per_100, 2),
        "saved_sd_100": np.round(ss_sd_100, 2),
        "form_180d_saved_100": np.round(form_saved_100, 2),
        "good_high_claims": np.round(tot_ghc_arr, 0).astype(np.int32),
        "opp_crosses_faced": np.round(tot_ox_arr, 0).astype(np.int32),
        "claims_above_exp_per_100x": np.round(claims_above_exp_per_100x, 2),
        "claims_above_exp_pct": np.round(claims_above_exp_pct, 1),
        "claim_success_pct": np.round(claim_succ_pct, 1),
        "acc_sweeper_total": np.round(tot_aswp_arr, 0).astype(np.int32),
        "sweeps_per_90": np.round(swp_rate_90, 3),
        "sweeps_above_exp_per_90": np.round(sweeps_above_exp_per_90, 3),
        "sweep_success_pct": np.round(sweep_succ_pct, 1),
        "passes_attempted": np.round(tot_pa_arr, 0).astype(np.int32),
        "gk_xpass_over_100": np.round(gk_xpass_over_100, 2),
        "long_ball_share_pct": np.round(long_ball_share, 1),
        "launch_share_pct": np.round(launch_share, 1),
        "long_ball_acc_pct": np.round(lb_acc_pct, 1),
        "event_xpass_raw_100": np.round(ev_xpass_raw_100, 2),
        "sign_convention": "positive_is_good",
    })

    elig = lb[(lb["xgot_faced"] >= 25.0) & (lb["matches_ps"] >= 20) & (lb["passes_attempted"] >= 300)].copy()

    # Standardize pillars on qualified GKs (>=40 matches)
    ref = elig[elig["matches_ps"] >= 40]
    for col, zcol in [
        ("saved_per_100_xgot", "z_shotstop"),
        ("claims_above_exp_per_100x", "z_claim"),
        ("sweeps_above_exp_per_90", "z_sweep"),
        ("gk_xpass_over_100", "z_dist"),
    ]:
        mu, sd = float(ref[col].mean()), float(ref[col].std(ddof=0))
        if sd <= 0.0 or not np.isfinite(sd):
            raise ValueError(f"Degenerate standard deviation for {col}: {sd}")
        elig[zcol] = np.round((elig[col] - mu) / sd, 3)

    # Empirical goal-value composite (zero hand-set z-score weights):
    # Each pillar is priced directly in Goals Saved / 38 Matches from Big-5 Opta
    # next-15s/25s real-goal deltas (<= 2025-26, cross-checked vs panna EPV & RAPM):
    #   - Shot-Stopping : +1.0000 goals / goal saved (exact definition)
    #   - Cross-Claiming: +0.03051 goals / good high claim vs unclaimed box cross (n = 854,142; game_logs EPV = +0.0352)
    #   - Sweeping      : +0.03499 goals / accurate sweeper across deep & through-balls (n = 583,943; RAPM = +0.0481)
    #   - Distribution  : +0.00550 goals / extra completed pass (tier-weighted Big-5 n = 1.67M; game_logs EPV = +0.0042)
    # Evaluated at median qualified-GK 38-match exposure so all 4 pillars share native goal units.
    m90_ref = np.maximum(1.0, ref["minutes"].values / 90.0)
    exp_xgot_38 = float(np.median((ref["xgot_faced"].values / m90_ref) * 38.0))
    exp_cross_38 = float(np.median((ref["opp_crosses_faced"].values / m90_ref) * 38.0))
    exp_pass_38 = float(np.median((ref["passes_attempted"].values / m90_ref) * 38.0))

    g_ss_raw = elig["saved_per_100_xgot"] * (exp_xgot_38 / 100.0) * 1.0000
    g_cl_raw = elig["claims_above_exp_per_100x"] * (exp_cross_38 / 100.0) * 0.03051
    g_sw_raw = elig["sweeps_above_exp_per_90"] * 38.0 * 0.03499
    g_ds_raw = elig["gk_xpass_over_100"] * (exp_pass_38 / 100.0) * 0.00550
    g_tot_raw = g_ss_raw + g_cl_raw + g_sw_raw + g_ds_raw

    ref_mask = elig["matches_ps"] >= 40
    g_mu = float(g_tot_raw[ref_mask].mean())
    g_sd = float(g_tot_raw[ref_mask].std(ddof=0))
    if g_sd <= 0.0 or not np.isfinite(g_sd):
        raise ValueError(f"Degenerate standard deviation for complete_gk_goals_38: {g_sd}")

    elig["complete_gk_z"] = np.round((g_tot_raw - g_mu) / g_sd, 3)
    elig["goals_38_shotstop"] = np.round(g_ss_raw, 2)
    elig["goals_38_claim"] = np.round(g_cl_raw, 2)
    elig["goals_38_sweep"] = np.round(g_sw_raw, 2)
    elig["goals_38_dist"] = np.round(g_ds_raw, 2)
    elig["complete_gk_goals_38"] = np.round(g_tot_raw, 2)

    cutoff_str = resolve_active_since(df["match_date"].max(), active_since)
    elig["is_active"] = (elig["last_match_date"] >= cutoff_str).astype(bool)
    elig = elig.sort_values(["complete_gk_goals_38", "complete_gk_z"], ascending=False).reset_index(drop=True)
    elig.insert(0, "rank", np.arange(1, len(elig) + 1, dtype=np.int32))

    return elig, oos_report, {
        "alpha_gc": alpha_gc_end,
        "alpha_xc": alpha_xc_end,
        "alpha_swp": alpha_swp_end,
        "beta_xc": np.linalg.solve(xtx, xty),
        "r_short": r_short_end,
        "r_tlong": r_tlong_end,
        "r_lch": r_lch_end,
        "uniq_lg": uniq_lg,
        "r_short_lg": (k_lg_pass * r_short_end + lg_sc) / (k_lg_pass + lg_sp),
        "r_tlong_lg": (k_lg_pass * r_tlong_end + lg_tc) / (k_lg_pass + lg_tp),
        "r_lch_lg": (k_lg_pass * r_lch_end + lg_lc) / (k_lg_pass + lg_lp),
        "active_since": cutoff_str,
    }


def split_half_reliability_table(df: pd.DataFrame, baselines: dict[str, Any]) -> pd.DataFrame:
    """Odd-vs-even match split-half repeatability on GKs with >=20 matches per half."""
    sub = df[(df["has_ps"] == 1) & (df["mins_played"] >= 45)].copy()
    sub = sub.sort_values(["player_id", "match_date", "match_id"]).reset_index(drop=True)
    sub["idx"] = sub.groupby("player_id").cumcount()
    sub["half"] = sub["idx"] % 2

    cnt = sub.groupby(["player_id", "half"]).size().unstack(fill_value=0)
    qual = cnt[(cnt[0] >= 20) & (cnt[1] >= 20)].index
    qdf = sub[sub["player_id"].isin(qual)].copy()

    b = baselines["beta_xc"]
    min90 = np.clip(qdf["mins_played"].values, 1.0, 120.0) / 90.0
    qdf["min90"] = min90
    qdf["x_claims"] = np.maximum(
        0.02,
        (b[0] * qdf["opp_crosses_open"].fillna(0) + b[1] * qdf["opp_corners_box"].fillna(0) + b[2] * qdf["opp_fk_crosses"].fillna(0)) * min90,
    )

    lg_map = {lg: i for i, lg in enumerate(baselines["uniq_lg"])}
    lidx = qdf["league"].fillna("UNK").map(lg_map).fillna(0).astype(int).values
    ps_pa = qdf["ps_pass_att"].fillna(0.0).values
    ps_pc = qdf["ps_pass_cmp"].fillna(0.0).values
    lb_pa = np.minimum(ps_pa, qdf["ps_lb_att"].fillna(0.0).values)
    lch_pa = np.minimum(lb_pa, qdf["ps_lch_att"].fillna(0.0).values)
    tlong_pa = np.maximum(0.0, lb_pa - lch_pa)
    short_pa = np.maximum(0.0, ps_pa - lb_pa)
    qdf["exp_ps_pc"] = (
        baselines["r_short_lg"][lidx] * short_pa
        + baselines["r_tlong_lg"][lidx] * tlong_pa
        + baselines["r_lch_lg"][lidx] * lch_pa
    )
    qdf["ps_pa_c"] = ps_pa
    qdf["ps_pc_c"] = ps_pc

    agg = qdf.groupby(["player_id", "half"]).agg(
        matches=("match_id", "count"),
        min90=("min90", "sum"),
        xgot=("xgot_faced", "sum"),
        gc=("goals_conceded", "sum"),
        ghc=("good_hc", "sum"),
        xcl=("x_claims", "sum"),
        ox=("opp_crosses", "sum"),
        aswp=("acc_swp", "sum"),
        pa=("ps_pa_c", "sum"),
        pc=("ps_pc_c", "sum"),
        exp_pc=("exp_ps_pc", "sum"),
    ).reset_index()

    agg["p1_shotstop"] = 100.0 * (agg["xgot"] * baselines["alpha_gc"] - agg["gc"]) / np.maximum(1.0, agg["xgot"] * baselines["alpha_gc"])
    agg["p2_xclaim"] = 100.0 * (agg["ghc"] - agg["xcl"]) / np.maximum(1.0, agg["ox"])
    agg["p3_sweep"] = agg["aswp"] / np.maximum(1.0, agg["min90"])
    agg["p4_gk_xpass"] = 100.0 * (agg["pc"] - agg["exp_pc"]) / np.maximum(1.0, agg["pa"])

    agg["p1_eb"] = (1.0 - ((120 * baselines["alpha_gc"] + agg["gc"]) / (120 + agg["xgot"])) / baselines["alpha_gc"]) * 100.0
    agg["p2_eb"] = ((20 + agg["ghc"]) / (20 + agg["xcl"]) - 1.0) * 100.0 * baselines["alpha_xc"]
    agg["p3_eb"] = (25 * baselines["alpha_swp"] + agg["aswp"]) / (25 + agg["min90"]) - baselines["alpha_swp"]
    agg["p4_eb"] = 100.0 * (agg["pc"] - agg["exp_pc"]) / (600 + agg["pa"])

    h0 = agg[agg["half"] == 0].set_index("player_id")
    h1 = agg[agg["half"] == 1].set_index("player_id")

    for c in ["p1_eb", "p2_eb", "p3_eb", "p4_eb"]:
        mu = float(agg[c].mean()); sd = float(agg[c].std(ddof=0))
        h0[c + "_z"] = (h0[c] - mu) / sd
        h1[c + "_z"] = (h1[c] - mu) / sd
    h0["comp"] = 0.50 * h0["p1_eb_z"] + 0.17 * h0["p2_eb_z"] + 0.17 * h0["p3_eb_z"] + 0.16 * h0["p4_eb_z"]
    h1["comp"] = 0.50 * h1["p1_eb_z"] + 0.17 * h1["p2_eb_z"] + 0.17 * h1["p3_eb_z"] + 0.16 * h1["p4_eb_z"]

    specs = [
        ("p1_shotstop", "1. Shot-Stopping (GSAA / 100 xGOT, raw)"),
        ("p2_xclaim",   "2. Cross-Claiming (Good Claims > xClaim / 100x, raw)"),
        ("p3_sweep",    "3. Sweeping (Acc Keeper Sweeper / 90, raw)"),
        ("p4_gk_xpass", "4. Distribution (3-Tier GK-xPass > Exp / 100, raw)"),
        ("comp",        "Composite Complete GK Skill (EB-weighted)"),
    ]
    out = []
    for col, label in specs:
        v0 = h0[col].to_numpy(dtype=np.float64)
        v1 = h1[col].to_numpy(dtype=np.float64)
        mask = np.isfinite(v0) & np.isfinite(v1)
        if col == "p1_shotstop":
            mask = mask & (h0["xgot"].to_numpy() >= 15) & (h1["xgot"].to_numpy() >= 15)
        r = _pearson_r(v0[mask], v1[mask])
        rho = _spearman_rho(v0[mask], v1[mask])
        sb = 2.0 * r / (1.0 + r)
        out.append({
            "Pillar": label,
            "N_GKs": int(mask.sum()),
            "SplitHalf_r": round(r, 4),
            "SplitHalf_rho": round(rho, 4),
            "SpearmanBrown_Full": round(sb, 4),
        })
    return pd.DataFrame(out)


def validate_and_write_parquet(elig: pd.DataFrame, out_path: Path, max_date: str | None = None) -> None:
    if len(elig) == 0:
        raise ValueError("Refusing to write empty gk-complete-ratings table")

    expected_cols = [f.name for f in OUTPUT_SCHEMA]
    if list(elig.columns) != expected_cols:
        raise ValueError(f"Schema column mismatch: got {list(elig.columns)}, expected {expected_cols}")

    nan_counts = elig.isna().sum()
    bad_nans = nan_counts[nan_counts > 0]
    if len(bad_nans) > 0:
        raise ValueError(f"Zero-NaN assertion failed: {bad_nans.to_dict()}")

    for col in elig.select_dtypes(include=[np.number]).columns:
        vals = elig[col].to_numpy(dtype=np.float64)
        if not np.all(np.isfinite(vals)):
            raise ValueError(f"Non-finite values detected in numeric column '{col}'")

    if not (elig["sign_convention"] == "positive_is_good").all():
        raise ValueError("sign_convention assertion failed: expected 'positive_is_good' on all rows")

    if max_date and str(elig["last_match_date"].max()) > max_date:
        raise ValueError(f"max_date assertion failed: {elig['last_match_date'].max()} > {max_date}")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(elig, schema=OUTPUT_SCHEMA, preserve_index=False)
    pq.write_table(table, out_path, compression="snappy")

    # Post-write read-back audit
    pf = pq.ParquetFile(out_path)
    if pf.metadata.num_rows != len(elig):
        raise RuntimeError(f"Row count mismatch after write: {pf.metadata.num_rows} != {len(elig)}")
    for rg in range(pf.metadata.num_row_groups):
        row_grp = pf.metadata.row_group(rg)
        for ci in range(row_grp.num_columns):
            codec = row_grp.column(ci).compression
            if str(codec).upper() != "SNAPPY":
                raise RuntimeError(f"Expected SNAPPY compression on col {ci}, got {codec}")
    check_df = pq.read_table(out_path).to_pandas()
    if int(check_df.isna().sum().sum()) != 0:
        raise RuntimeError("NaNs detected on Parquet read-back")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build strictly causal 4-pillar Complete Goalkeeper ratings parquet."
    )
    parser.add_argument(
        "--opta-dir",
        type=Path,
        default=REPO_ROOT / "data" / "opta",
        help="Directory containing opta_fixtures.parquet and opta_player_stats.parquet.",
    )
    parser.add_argument(
        "--xmetrics",
        type=Path,
        default=None,
        help="Path to opta_xmetrics_bymatch.parquet (defaults to panna EPV cache if present, else <opta-dir>/opta_xmetrics_bymatch.parquet).",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=REPO_ROOT / "blog" / "gk-complete-ratings.parquet",
        help="Output SNAPPY parquet path.",
    )
    parser.add_argument(
        "--max-date",
        type=str,
        default=None,
        help="Optional inclusive ISO date ceiling (YYYY-MM-DD) for holdout-safe builds.",
    )
    parser.add_argument(
        "--active-since",
        type=str,
        default=None,
        help="Optional inclusive ISO date for is_active flag (default: latest season July 1 cutoff).",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Suppress diagnostic leaderboard/OOS tables.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    opta_dir = args.opta_dir
    xmetrics_path = args.xmetrics if args.xmetrics is not None else _default_xmetrics(opta_dir)

    df = load_gk_match_data(opta_dir=opta_dir, xmetrics_path=xmetrics_path, max_date=args.max_date)
    print(
        f"Loaded {len(df):,} GK-match rows, {df['player_id'].nunique():,} GKs "
        f"({df['match_date'].min().date()} to {df['match_date'].max().date()})"
    )

    elig, oos_report, baselines = run_causal_eb_complete_gk(df, active_since=args.active_since)

    if not args.quiet:
        print("\n=== CAUSAL BASELINES (END OF SAMPLE) ===")
        print(f"  goals_conceded / xgot_faced  = {baselines['alpha_gc']:.4f}")
        print(
            f"  goodHighClaim / 100 crosses  = {100*baselines['alpha_xc']:.2f} "
            f"(open={baselines['beta_xc'][0]:.4f}, corner={baselines['beta_xc'][1]:.4f}, fk={baselines['beta_xc'][2]:.4f})"
        )
        print(f"  accKeeperSweeper / 90        = {baselines['alpha_swp']:.3f}")
        print(
            f"  3-tier pass completion       = short {baselines['r_short']:.3f}, "
            f"targeted_long {baselines['r_tlong']:.3f}, launch {baselines['r_lch']:.3f}"
        )
        print(f"  is_active cutoff             = >= {baselines['active_since']}")

        print("\n=== STRICTLY CAUSAL OOS PREDICTIVE LIFT (2018-08-01+, >=10 prior matches) ===")
        oos_df = pd.DataFrame.from_dict(oos_report, orient="index").reset_index().rename(columns={"index": "Pillar"})
        print(oos_df.to_string(index=False))

        print("\n=== ODD-VS-EVEN MATCH SPLIT-HALF REPEATABILITY (>=20 matches/half) ===")
        sh_df = split_half_reliability_table(df, baselines)
        print(sh_df.to_string(index=False))

        cur = elig[elig["is_active"] & (elig["matches_ps"] >= 50) & (elig["xgot_faced"] >= 40)].copy()
        cur = cur.sort_values(["complete_gk_z", "complete_gk_goals_38"], ascending=False).reset_index(drop=True)
        cur["cur_rank"] = np.arange(1, len(cur) + 1)
        disp_cols = [
            "cur_rank", "player_name", "team", "league", "matches",
            "complete_gk_z", "complete_gk_goals_38",
            "saved_per_100_xgot", "claims_above_exp_per_100x",
            "sweeps_above_exp_per_90", "gk_xpass_over_100",
        ]
        print(f"\n=== TOP 15 CURRENT COMPLETE GKs (Active >= {baselines['active_since']}, >=50m, N={len(cur)}) ===")
        print(cur[disp_cols].head(15).to_string(index=False))

        spotlight_ids = {
            "53d0pvr7ylvfhp6p749iniqc5",  # Alisson Becker
            "6crmq7vzqts58wg196q48sc7p",  # T. Courtois
            "4cetkl0w2uq40ccti5ka6a4t1",  # G. Donnarumma
            "4iijb6llnz28unsz4rirr3umt",  # David Raya
            "23637o19ff0sw18pqv8g96ndh",  # Ederson
            "d79vlrccz170hzdh35nhsf1ed",  # Diogo Costa
            "bagn0ce4xunsiz3mezrtqx1p1",  # Y. Sommer
            "h12c7ocq35slzrop3ltnrsnp",   # G. Vicario
            "3fpnfgoy4lbpapv2th6g60cet",  # M. Maignan
        }
        spot = cur[cur["player_id"].isin(spotlight_ids)].sort_values("cur_rank")
        print(f"\n=== SPOTLIGHT 9 GKs (Ranks out of {len(cur)} active GKs) ===")
        print(spot[disp_cols].to_string(index=False))

    validate_and_write_parquet(elig, args.out, max_date=args.max_date)
    size_kb = args.out.stat().st_size / 1024.0
    print(
        f"\nWrote {args.out} ({len(elig):,} rows, {size_kb:.1f} KB, SNAPPY, 0 NaNs, "
        f"sign_convention=positive_is_good)"
    )


if __name__ == "__main__":
    main()
