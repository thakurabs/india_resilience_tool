"""State climate profile panel for selected state + all districts/blocks."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping, Optional

import pandas as pd

from india_resilience_tool.analysis.area_weighting import (
    AREA_WEIGHT_COL as _AREA_WEIGHT_COL,
    weighted_state_mean as _weighted_state_mean,
    with_area_weights as _with_area_weights,
)
from india_resilience_tool.data.optimized_bundle import (
    is_optimized_metric_root,
    optimized_state_values_path_from_metric_root,
    optimized_yearly_models_path_from_metric_root,
)
from india_resilience_tool.utils.processed_io import read_table
from india_resilience_tool.viz.formatting import format_metric_value, get_metric_display_units


def _normalize_name(value: str) -> str:
    return str(value or "").strip().lower()


def _parse_metric_parts(metric_col: str) -> tuple[str, str, str, str]:
    parts = str(metric_col or "").split("__")
    if len(parts) == 4:
        return parts[0], parts[1], parts[2], parts[3]
    return str(metric_col or ""), "", "", ""


def _find_baseline_column(df_cols: list[str], base_metric: str) -> Optional[str]:
    candidates: list[tuple[str, str]] = []
    for c in df_cols:
        p = str(c).split("__")
        if len(p) == 4 and p[0] == base_metric and p[1].lower() == "historical" and p[3] == "mean":
            candidates.append((c, p[2]))
    if not candidates:
        return None
    for c, period in candidates:
        if period.replace(" ", "") in ("1995-2014", "1995_2014", "1985-2014", "1990-2010"):
            return c
    candidates.sort(key=lambda x: x[1])
    return candidates[0][0]


def _weighted_mean(df: pd.DataFrame, value_col: Optional[str]) -> Optional[float]:
    """Thin alias preserving the legacy value-only return for the live view.

    The canonical implementation lives in
    :mod:`india_resilience_tool.analysis.area_weighting`; here we keep the
    value-only signature the view already depends on.
    """
    value, _n_units = _weighted_state_mean(df, value_col)
    return value


def state_coverage_note(df_state: pd.DataFrame, value_col: Optional[str]) -> str:
    """Describe which units and how much area stand behind a state headline.

    Only for metrics that publish per-unit coverage provenance (``exclusion_reason``):
    their headline is an area-weighted mean over contributing units, renormalised
    over the covered area, so a reader needs the covered share and unit count
    beside it. Returns "" for every other metric or when nothing is known.
    """
    if (
        df_state is None
        or df_state.empty
        or not value_col
        or value_col not in df_state.columns
        or "exclusion_reason" not in df_state.columns
        or _AREA_WEIGHT_COL not in df_state.columns
    ):
        return ""
    area = pd.to_numeric(df_state[_AREA_WEIGHT_COL], errors="coerce").fillna(0.0).clip(lower=0.0)
    values = pd.to_numeric(df_state[value_col], errors="coerce")
    contributing = values.notna() & (area > 0)
    total_area = float(area.sum())
    if total_area <= 0:
        return ""
    share = float(area[contributing].sum()) / total_area
    gated = df_state["exclusion_reason"].astype(str).str.startswith("coverage_below_gate").any()
    left_out = "units below the coverage gate are excluded" if gated else "units without a value are left out"
    return (
        f"Area-weighted over {int(contributing.sum())} of {len(df_state)} units, "
        f"covering {share:.0%} of the state's area; {left_out}."
    )


def _norm_period_token(value: str) -> str:
    """Normalize cosmetic period separators for tolerant matching."""
    return str(value or "").strip().replace("_", "-").replace("–", "-").replace(" ", "").lower()


def _load_precomputed_state_values(processed_root: Path, level_norm: str) -> Optional[pd.DataFrame]:
    """Read the precomputed area-weighted state-values table when present.

    Returns ``None`` when the optimized bundle/file is absent or unreadable, so
    the caller falls back to the live area-weighted computation.
    """
    if not is_optimized_metric_root(processed_root):
        return None
    try:
        path = optimized_state_values_path_from_metric_root(processed_root, level=level_norm)
    except ValueError:
        return None
    if not path.exists():
        return None
    try:
        df = read_table(path)
    except Exception:
        return None
    if df is None or df.empty:
        return None
    return df


def _precomputed_state_value_map(
    values_df: Optional[pd.DataFrame],
    *,
    base_metric: str,
    scenario: str,
    period: str,
    stat: str,
) -> tuple[dict[str, float], set[str]]:
    """Resolve ``{normalized_state: value}`` for one (metric, scenario, period, stat).

    Returns ``(state_value_map, matched_states)`` where ``matched_states`` holds
    every state that has a row for the key (even when its value is null), and the
    map contains only the non-null values (mirroring the live
    ``state_value_map`` semantics). The matched-states set lets the caller
    distinguish a legitimate present-but-null value (render N/A) from a state
    that is simply absent from the file (fall back to the live value).
    """
    if values_df is None or values_df.empty:
        return {}, set()
    required = {"state", "metric", "scenario", "period", "stat", "value"}
    if not required.issubset(set(values_df.columns)):
        return {}, set()
    if not str(base_metric or "").strip():
        return {}, set()

    mask = (
        (values_df["metric"].astype(str) == str(base_metric).strip())
        & (values_df["scenario"].astype(str).str.strip().str.lower() == str(scenario).strip().lower())
        & (values_df["stat"].astype(str).str.strip().str.lower() == str(stat).strip().lower())
        & (values_df["period"].map(_norm_period_token) == _norm_period_token(period))
    )
    sub = values_df[mask]
    if sub.empty:
        return {}, set()

    matched_states: set[str] = set()
    out: dict[str, float] = {}
    for state_name, raw_value in zip(sub["state"], sub["value"]):
        key = _normalize_name(state_name)
        matched_states.add(key)
        value = pd.to_numeric(pd.Series([raw_value]), errors="coerce").iloc[0]
        if pd.notna(value):
            out[key] = float(value)
    return out, matched_states


def _coerce_trend_central_tendency(df: pd.DataFrame, sel_stat: str) -> pd.DataFrame:
    """
    Prepare a yearly ensemble dataframe for the shared Plotly trend builder.

    Contract:
      - The Plotly builder expects the y-series under a column named 'mean'.
      - The builder will prefer 'median' over 'mean' when BOTH exist.
      - District/block yearly ensemble CSVs often lack 'median', but state summaries
        generated by build_master_metrics include both mean and median.

    To keep UI parity across levels:
      - If sel_stat == "mean": drop 'median' to prevent auto-overwrite.
      - If sel_stat == "median": set 'mean' = 'median' when possible.
    """
    if df is None or df.empty:
        return pd.DataFrame()

    out = df.copy()
    stat = str(sel_stat or "").strip().lower()

    if stat == "median":
        if "median" in out.columns:
            out["mean"] = out["median"]
        return out

    # Default: mean
    if "mean" not in out.columns and "median" in out.columns:
        out["mean"] = out["median"]
    if "median" in out.columns:
        out = out.drop(columns=["median"])
    return out


def _ensemble_band_from_state_yearly_models(model_df: pd.DataFrame) -> pd.DataFrame:
    """
    Compute ensemble stats (mean/median/p05/p95) from a state yearly model table.

    Expected input schema (from build_master_metrics state summaries):
      - scenario, year, model, value
    """
    if model_df is None or model_df.empty:
        return pd.DataFrame()
    required = {"scenario", "year", "model", "value"}
    if not required.issubset(set(model_df.columns)):
        return pd.DataFrame()

    d = model_df.copy()
    d["scenario"] = d["scenario"].astype(str).str.strip()
    d["model"] = d["model"].astype(str)
    d["year"] = pd.to_numeric(d["year"], errors="coerce")
    d["value"] = pd.to_numeric(d["value"], errors="coerce")
    d = d.dropna(subset=["scenario", "year", "model", "value"])
    if d.empty:
        return pd.DataFrame()

    # One row per model-year is expected, but handle duplicates safely.
    d = d.groupby(["scenario", "year", "model"], as_index=False)["value"].mean()

    def _q(p: float):
        return lambda s: float(s.quantile(p)) if not s.empty else float("nan")

    g = d.groupby(["scenario", "year"])["value"]
    out = g.agg(mean="mean", median="median", p05=_q(0.05), p95=_q(0.95)).reset_index()
    return out


def _merge_missing_trend_band(
    *,
    ensemble_df: pd.DataFrame,
    model_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    If percentile band columns are missing/NaN in ensemble_df, fill from model_df stats.
    """
    if ensemble_df is None or ensemble_df.empty:
        return pd.DataFrame()

    need = False
    if "p05" not in ensemble_df.columns or "p95" not in ensemble_df.columns:
        need = True
    else:
        p05 = pd.to_numeric(ensemble_df["p05"], errors="coerce")
        p95 = pd.to_numeric(ensemble_df["p95"], errors="coerce")
        need = bool(p05.isna().any() or p95.isna().any())
    if not need:
        return ensemble_df

    band = _ensemble_band_from_state_yearly_models(model_df)
    if band.empty:
        return ensemble_df

    out = ensemble_df.merge(
        band,
        on=["scenario", "year"],
        how="left",
        suffixes=("", "__from_models"),
    )

    for c in ("mean", "median", "p05", "p95"):
        src = f"{c}__from_models"
        if src not in out.columns:
            continue
        if c not in out.columns:
            out[c] = out[src]
        else:
            out[c] = pd.to_numeric(out[c], errors="coerce").fillna(pd.to_numeric(out[src], errors="coerce"))
        out = out.drop(columns=[src])

    return out


def _compute_position_in_india(
    state_value_map: Mapping[str, float],
    selected_state: str,
    higher_is_worse: bool,
) -> tuple[Optional[int], int]:
    """Return (rank, n_states) for selected state; rank is None when insufficient data."""
    from india_resilience_tool.analysis.metrics import compute_position_stats

    selected_key = _normalize_name(selected_state)
    selected_val = state_value_map.get(selected_key)
    distribution = pd.Series(list(state_value_map.values()), dtype=float)
    n = int(distribution.shape[0])
    if selected_val is None or n < 2:
        return None, n

    pos = compute_position_stats(distribution, float(selected_val), higher_is_worse=higher_is_worse)
    if pos.rank is None or pos.n is None:
        return None, n
    rank_i = int(pos.rank)
    n_i = int(pos.n)
    if rank_i > n_i:
        rank_i = n_i
    return rank_i, n_i


def _resolve_state_column(df: pd.DataFrame) -> Optional[str]:
    """Return the canonical state column name when present."""
    if "state_name" in df.columns:
        return "state_name"
    if "state" in df.columns:
        return "state"
    return None


def _supports_baseline_comparison(varcfg: Mapping[str, Any]) -> bool:
    return bool(varcfg.get("supports_baseline_comparison", True))


def _supports_scenario_comparison(varcfg: Mapping[str, Any]) -> bool:
    return bool(varcfg.get("supports_scenario_comparison", True))


def _is_non_hazard_metric(varcfg: Mapping[str, Any]) -> bool:
    pillars = {
        str(v).strip().lower()
        for v in (varcfg.get("pillars") or [])
        if str(v).strip()
    }
    return bool(pillars) and pillars.isdisjoint({"climate hazards", "bio-physical hazards"})


def _build_state_scenario_panel_from_master(
    *,
    merged_gdf: Any,
    selected_state: str,
    metric_col: str,
    sel_stat: str,
) -> pd.DataFrame:
    """Derive state-level scenario comparison rows from retained master columns."""
    base_metric, _sel_scenario, _sel_period, _sel_stat = _parse_metric_parts(metric_col)
    state_col = _resolve_state_column(merged_gdf)
    if not state_col:
        return pd.DataFrame()

    state_mask = merged_gdf[state_col].astype(str).str.strip().str.lower() == _normalize_name(selected_state)
    state_df = merged_gdf.loc[state_mask].copy()
    if state_df.empty:
        return pd.DataFrame()

    rows: list[dict[str, object]] = []
    stat_norm = str(sel_stat or "").strip().lower()
    for col in state_df.columns:
        metric_name, scenario, period, stat = _parse_metric_parts(str(col))
        if metric_name != base_metric or stat != stat_norm:
            continue
        values = pd.to_numeric(state_df[col], errors="coerce").dropna()
        if values.empty:
            continue
        rows.append(
            {
                "scenario": scenario,
                "period": period,
                "value": float(values.mean()),
            }
        )
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows).sort_values(["scenario", "period"]).reset_index(drop=True)


def render_state_summary_view(
    *,
    selected_state: str,
    variables: Mapping[str, Mapping[str, Any]],
    variable_slug: str,
    sel_scenario: str,
    sel_period: str,
    sel_stat: str,
    metric_col: str,
    merged_gdf: Any,
    processed_root: Path,
    level: str = "district",
) -> None:
    """Render state climate profile (risk summary + trend + scenario comparison)."""
    import plotly.graph_objects as go
    import streamlit as st
    from india_resilience_tool.analysis.timeseries import load_state_yearly
    from india_resilience_tool.data.discovery import (
        discover_state_period_ensemble_file,
        discover_state_yearly_model_file,
    )

    variable_label = variables.get(variable_slug, {}).get("label", variable_slug)
    units = get_metric_display_units(
        metric_slug=variable_slug,
        units=variables.get(variable_slug, {}).get("units") or variables.get(variable_slug, {}).get("unit"),
    )
    level_norm = str(level).strip().lower()
    varcfg = variables.get(variable_slug, {}) or {}
    rank_higher_is_worse = bool(varcfg.get("rank_higher_is_worse", True))
    supports_baseline_comparison = _supports_baseline_comparison(varcfg)
    supports_yearly_trend = bool(varcfg.get("supports_yearly_trend", True))
    supports_scenario_comparison = _supports_scenario_comparison(varcfg)
    summary_title = "Metric summary" if _is_non_hazard_metric(varcfg) else "Risk summary"

    profile_title = "State Profile" if _is_non_hazard_metric(varcfg) else "State Climate Profile"
    st.subheader(f"{selected_state} — {profile_title}")
    if supports_baseline_comparison:
        st.markdown(f"**Index:** {variable_label}  \n**Scenario:** {sel_scenario}  \n**Period:** {sel_period}")
    else:
        st.markdown(f"**Index:** {variable_label}  \n**Data snapshot:** {sel_period}")

    state_col = _resolve_state_column(pd.DataFrame(merged_gdf))
    if not state_col:
        st.info(
            "State summary is unavailable for the current selection because the loaded data "
            "does not include a state column."
        )
        return

    df_all = _with_area_weights(merged_gdf)
    sel_state_norm = _normalize_name(selected_state)
    df_state = df_all[df_all[state_col].astype(str).str.strip().str.lower() == sel_state_norm].copy()

    base_metric, _, _, _ = _parse_metric_parts(metric_col)
    baseline_col = _find_baseline_column(list(df_all.columns), base_metric)
    current_val = _weighted_mean(df_state, metric_col)
    baseline_val = _weighted_mean(df_state, baseline_col)

    state_value_map: dict[str, float] = {}
    for state_name, grp in df_all.groupby(state_col):
        wv = _weighted_mean(grp, metric_col)
        if wv is not None:
            state_value_map[_normalize_name(state_name)] = float(wv)

    rank_india, n_india = _compute_position_in_india(
        state_value_map,
        selected_state,
        higher_is_worse=rank_higher_is_worse,
    )

    # Prefer precomputed area-weighted state values when the optimized bundle
    # carries them. current/baseline are parity (identical to the live
    # area-weighted mean by construction); the all-states map additionally
    # enables a real Position-in-India rank where the single-state live path
    # renders N/A. Any miss (no file / state absent) falls back to the live
    # values computed above. A present-but-null value renders N/A by design.
    values_df = _load_precomputed_state_values(processed_root, level_norm)
    if values_df is not None:
        sel_key = _normalize_name(selected_state)
        _bm, cur_scn, cur_per, cur_stat = _parse_metric_parts(metric_col)
        cur_map, cur_states = _precomputed_state_value_map(
            values_df,
            base_metric=base_metric,
            scenario=cur_scn,
            period=cur_per,
            stat=cur_stat,
        )
        if sel_key in cur_states:
            current_val = cur_map.get(sel_key)
            state_value_map = cur_map
            rank_india, n_india = _compute_position_in_india(
                state_value_map,
                selected_state,
                higher_is_worse=rank_higher_is_worse,
            )
        if baseline_col:
            _bbm, base_scn, base_per, base_stat = _parse_metric_parts(baseline_col)
            base_map, base_states = _precomputed_state_value_map(
                values_df,
                base_metric=_bbm,
                scenario=base_scn,
                period=base_per,
                stat=base_stat,
            )
            if sel_key in base_states:
                baseline_val = base_map.get(sel_key)

    coverage_note = state_coverage_note(df_state, metric_col)

    with st.expander(summary_title, expanded=True):
        if coverage_note:
            st.caption(coverage_note)
        if supports_baseline_comparison:
            c1, c2, c3 = st.columns(3)
            with c1:
                st.markdown("**Historical baseline**")
                st.metric(
                    "",
                    format_metric_value(baseline_val, metric_slug=variable_slug, units=units)
                    if baseline_val is not None
                    else "N/A",
                )
            with c2:
                st.markdown("**Current value**")
                delta = (current_val - baseline_val) if (current_val is not None and baseline_val is not None) else None
                st.metric(
                    "",
                    format_metric_value(current_val, metric_slug=variable_slug, units=units)
                    if current_val is not None
                    else "N/A",
                    f"{delta:+.2f}" if delta is not None else None,
                )
            with c3:
                from india_resilience_tool.app._ui_text import rank_phrasing as _phrase
                _phr_state = _phrase(rank_higher_is_worse)
                st.markdown(
                    "**Position in India**",
                    help=f"Rank 1 = {_phr_state.rank_1_meaning} value across states. {_phr_state.direction_summary}",
                )
                if rank_india is not None and n_india >= 2:
                    st.metric("", f"#{rank_india} / {n_india}")
                else:
                    st.metric("", "N/A")
                    st.caption("Insufficient states to rank")
        else:
            c1, c2 = st.columns(2)
            with c1:
                st.markdown("**Selected value**")
                st.metric(
                    "",
                    format_metric_value(current_val, metric_slug=variable_slug, units=units)
                    if current_val is not None
                    else "N/A",
                )
            with c2:
                from india_resilience_tool.app._ui_text import rank_phrasing as _phrase
                _phr_state = _phrase(rank_higher_is_worse)
                st.markdown(
                    "**Position in India**",
                    help=f"Rank 1 = {_phr_state.rank_1_meaning} value across states. {_phr_state.direction_summary}",
                )
                if rank_india is not None and n_india >= 2:
                    st.metric("", f"#{rank_india} / {n_india}")
                else:
                    st.metric("", "N/A")
                    st.caption("Insufficient states to rank")

    if supports_yearly_trend:
        with st.expander("Trend over time (state average)", expanded=False):
            optimized_root = is_optimized_metric_root(processed_root)
            expected_yearly = processed_root / selected_state / f"state_yearly_ensemble_stats_{level_norm}.csv"
            if (not optimized_root) and (not expected_yearly.exists()):
                st.info(
                    "State yearly ensemble data not available (missing file). "
                    f"Expected: {expected_yearly}. Rebuild master dataset in this mode."
                )
            else:
                from india_resilience_tool.viz.charts import create_trend_figure_for_index_plotly

                yearly_df = load_state_yearly(
                    ts_root=processed_root,
                    state_dir=selected_state,
                    varcfg=None,
                    level=level_norm,
                )

                if yearly_df is None or yearly_df.empty or not {"scenario", "year"}.issubset(set(yearly_df.columns)):
                    st.info("State yearly ensemble data not available; file is empty or schema mismatch.")
                else:
                    d = yearly_df.copy()
                    d["scenario"] = d["scenario"].astype(str).str.strip()
                    d["year"] = pd.to_numeric(d["year"], errors="coerce")
                    if "mean" in d.columns:
                        d["mean"] = pd.to_numeric(d["mean"], errors="coerce")
                    if "median" in d.columns:
                        d["median"] = pd.to_numeric(d["median"], errors="coerce")
                    d = d.dropna(subset=["year"])

                    show_models = st.checkbox(
                        "Show model members",
                        key=f"state_trend_show_models_{variable_slug}_{selected_state}_{level_norm}_{sel_scenario}",
                        value=bool(
                            st.session_state.get(
                                f"state_trend_show_models_{variable_slug}_{selected_state}_{level_norm}_{sel_scenario}",
                                False,
                            )
                        ),
                    )

                    mdf = pd.DataFrame()
                    model_file = None
                    if optimized_root:
                        try:
                            model_file = optimized_yearly_models_path_from_metric_root(
                                processed_root,
                                level=level_norm,
                                state=selected_state if level_norm in {"district", "block"} else None,
                            )
                        except Exception:
                            model_file = None
                        if model_file is not None and Path(model_file).exists() and show_models:
                            try:
                                mdf = read_table(Path(model_file))
                            except Exception:
                                mdf = pd.DataFrame()
                    else:
                        model_file = discover_state_yearly_model_file(
                            ts_root=processed_root,
                            state_dir=selected_state,
                            level=level_norm,
                        )
                        if model_file is not None and show_models:
                            try:
                                mdf = pd.read_csv(model_file)
                            except Exception:
                                mdf = pd.DataFrame()

                    max_models = 0
                    model_ts_hist = pd.DataFrame()
                    model_ts_scen = pd.DataFrame()

                    if show_models:
                        required = {"scenario", "year", "model", "value"}
                        if model_file is None:
                            st.caption("Model members not available for this state/index; showing ensemble only.")
                        elif mdf.empty or not required.issubset(set(mdf.columns)):
                            st.caption("Model members not available for this state/index; showing ensemble only.")
                        else:
                            mdf2 = mdf.copy()
                            mdf2["scenario"] = mdf2["scenario"].astype(str).str.strip().str.lower()
                            mdf2["year"] = pd.to_numeric(mdf2["year"], errors="coerce")
                            mdf2["value"] = pd.to_numeric(mdf2["value"], errors="coerce")
                            mdf2["model"] = mdf2["model"].astype(str)
                            mdf2 = mdf2.dropna(subset=["year", "value"])

                            available_models = sorted(mdf2["model"].dropna().unique().tolist())
                            if not available_models:
                                st.caption("Model members not available for this state/index; showing ensemble only.")
                            else:
                                default_val = int(
                                    st.session_state.get(
                                        f"state_trend_max_models_{variable_slug}_{selected_state}_{level_norm}_{sel_scenario}",
                                        15,
                                    )
                                    or 15
                                )
                                default_val = min(max(1, default_val), int(len(available_models)))
                                max_models = int(
                                    st.slider(
                                        "Max models to draw",
                                        min_value=1,
                                        max_value=int(len(available_models)),
                                        value=default_val,
                                        step=1,
                                        key=f"state_trend_max_models_{variable_slug}_{selected_state}_{level_norm}_{sel_scenario}",
                                        help="Caps the number of model traces for readability and performance.",
                                    )
                                )

                                keep = set(available_models[:max_models])
                                mdf2 = mdf2[mdf2["model"].isin(keep)]
                                model_ts_hist = mdf2[mdf2["scenario"] == "historical"][["year", "model", "value"]].copy()
                                model_ts_scen = mdf2[mdf2["scenario"] == sel_scenario.strip().lower()][["year", "model", "value"]].copy()

                    effective_show_models = bool(
                        show_models and max_models > 0 and (not model_ts_hist.empty or not model_ts_scen.empty)
                    )
                    show_band = False

                    d = _coerce_trend_central_tendency(d, sel_stat)
                    if "mean" not in d.columns:
                        st.info("State trend not available; no central tendency series found (expected mean/median).")
                    else:
                        d["mean"] = pd.to_numeric(d["mean"], errors="coerce")
                        d = d.dropna(subset=["year", "mean"])

                        scen_norm = sel_scenario.strip().lower()
                        hist_ts = d[d["scenario"].str.lower() == "historical"].copy()
                        scen_ts = d[d["scenario"].str.lower() == scen_norm].copy()

                        def _parse_period(s: str) -> tuple[Optional[int], Optional[int]]:
                            import re

                            txt = str(s or "").strip()
                            m = re.match(r"^(\d{4})\D+(\d{4})$", txt)
                            if not m:
                                return None, None
                            return int(m.group(1)), int(m.group(2))

                        def _period_mean_from_ts(df: pd.DataFrame, start: int, end: int) -> Optional[float]:
                            if df is None or df.empty:
                                return None
                            if "year" not in df.columns or "mean" not in df.columns:
                                return None
                            tmp = df.copy()
                            tmp["year"] = pd.to_numeric(tmp["year"], errors="coerce")
                            tmp["mean"] = pd.to_numeric(tmp["mean"], errors="coerce")
                            tmp = tmp.dropna(subset=["year", "mean"])
                            tmp = tmp[(tmp["year"] >= start) & (tmp["year"] <= end)]
                            if tmp.empty:
                                return None
                            return float(tmp["mean"].mean())

                        p0, p1 = _parse_period(sel_period)
                        compare_period_label = str(sel_period or "").strip()
                        compare_period_mean: Optional[float] = None
                        if p0 is not None and p1 is not None:
                            hist_max = (
                                int(pd.to_numeric(hist_ts["year"], errors="coerce").max())
                                if not hist_ts.empty and "year" in hist_ts.columns
                                else None
                            )
                            if sel_scenario.strip().lower() == "historical":
                                base_ts = hist_ts
                            elif hist_max is not None and p1 <= hist_max:
                                base_ts = hist_ts
                            else:
                                base_ts = scen_ts
                            compare_period_mean = _period_mean_from_ts(base_ts, p0, p1)

                        fig_ts = create_trend_figure_for_index_plotly(
                            hist_ts=hist_ts,
                            scen_ts=scen_ts,
                            idx_label=variable_label,
                            scenario_name=sel_scenario,
                            compare_period_label=compare_period_label,
                            compare_period_mean=compare_period_mean,
                            units=units,
                            model_ts_hist=model_ts_hist,
                            model_ts_scen=model_ts_scen,
                            show_model_members=effective_show_models,
                            max_models=max_models or 15,
                            show_band=False,
                            render_context="dashboard",
                        )
                        st.plotly_chart(
                            fig_ts,
                            use_container_width=True,
                            config={"displaylogo": False, "responsive": True},
                        )

    if supports_scenario_comparison:
        with st.expander("Scenario comparison (period-mean)", expanded=False):
            optimized_root = is_optimized_metric_root(processed_root)
            f = None if optimized_root else discover_state_period_ensemble_file(ts_root=processed_root, state_dir=selected_state, level=level_norm)
            expected_period = processed_root / selected_state / f"state_ensemble_stats_{level_norm}.csv"
            if (not optimized_root) and (f is None or not expected_period.exists()):
                st.info(
                    "Scenario comparison not available (missing file). "
                    f"Expected: {expected_period}. Rebuild master dataset in this mode."
                )
            else:
                if optimized_root:
                    panel_df = _build_state_scenario_panel_from_master(
                        merged_gdf=merged_gdf,
                        selected_state=selected_state,
                        metric_col=metric_col,
                        sel_stat=sel_stat,
                    )
                else:
                    sdf = pd.read_csv(f)
                    y_col = "ensemble_median" if str(sel_stat).strip().lower() == "median" and "ensemble_median" in sdf.columns else "ensemble_mean"
                    if sdf.empty or not {"scenario", "period", y_col}.issubset(set(sdf.columns)):
                        st.info(
                            "Scenario comparison not available; file is empty or schema mismatch "
                            f"(expected columns include scenario, period, {y_col})."
                        )
                        panel_df = pd.DataFrame()
                    else:
                        panel_df = sdf[["scenario", "period", y_col]].copy()
                        panel_df = panel_df.rename(columns={y_col: "value"})
                        panel_df["value"] = pd.to_numeric(panel_df["value"], errors="coerce")
                        panel_df = panel_df.dropna(subset=["value"])

                if panel_df.empty:
                    st.info(
                        "Scenario comparison not available; file is empty or schema mismatch "
                        "(no state-level scenario-period values were derived)."
                    )
                else:
                    from india_resilience_tool.viz.charts import (
                        compute_scenario_y_range,
                        make_scenario_comparison_figure_plotly,
                    )

                    force_zero = st.checkbox(
                        "Start y-axis at zero",
                        key=f"state_scenario_y0_{variable_slug}_{selected_state}_{level_norm}_{sel_period}",
                        value=bool(
                            st.session_state.get(
                                f"state_scenario_y0_{variable_slug}_{selected_state}_{level_norm}_{sel_period}",
                                False,
                            )
                        ),
                    )
                    y_axis_policy = "zero" if force_zero else "auto"

                    fig_sc = make_scenario_comparison_figure_plotly(
                        panel_df=panel_df,
                        metric_label=variable_label,
                        sel_scenario=sel_scenario,
                        sel_period=sel_period,
                        sel_stat=sel_stat,
                        district_name=selected_state,  # label placeholder for API
                        y_axis_policy=y_axis_policy,
                        units=units,
                        render_context="dashboard",
                    )
                    if fig_sc is not None:
                        st.plotly_chart(
                            fig_sc,
                            use_container_width=True,
                            config={"displaylogo": False, "responsive": True},
                        )

                    if not force_zero:
                        try:
                            y_vals = panel_df["value"].astype(float).tolist()
                            zoomed, _ = compute_scenario_y_range(y_vals, y_axis_policy="auto")
                            if zoomed:
                                st.caption(
                                    "Note: y-axis is auto-zoomed (does not start at 0). "
                                    "Enable “Start y-axis at zero” to compare on a zero baseline."
                                )
                        except Exception:
                            pass
