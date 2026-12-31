"""Experimental, purged-period evaluation of rainfall exceedance probabilities.

The live rule and saved replay are read-only inputs. Fits are retrospective
cross-validation: a whole weather period and an eight-day embargo are withheld
at all sites. This is not a simulation of a calibrated model trained in 2024.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path

import numpy as np
import pandas as pd

from .calibration import fit_logistic, probability_scores
from .config import DATA_DIR, THRESHOLD_MM_24H
from .events import events_frame, merge_spells, replay
from .rainfall import forecast_rolling_24h
from .replay import load_forecast, run_availability
from .verify import score, summarise

KEYS = ["site_id", "run_time", "window_end"]
SITES = ["GUM", "JAJ", "HAL"]
# Nonoverlapping target-period folds, fixed from the existing six-case replay.
FOLDS = [
    ("quiet_early_october", "2024-10-01", "2024-10-14"),
    ("october_rain", "2024-10-14", "2024-10-18"),
    ("quiet_mid_october", "2024-10-18", "2024-10-22"),
    ("Dana", "2024-10-22", "2024-10-28"),
    ("quiet_late_october", "2024-10-28", "2024-11-10"),
    ("november_unflagged_rain", "2024-11-10", "2024-11-15"),
    ("quiet_mid_november", "2024-11-15", "2024-11-24"),
    ("Fengal", "2024-11-24", "2024-12-03"),
    ("quiet_early_december", "2024-12-03", "2024-12-10"),
    ("december_rain", "2024-12-10", "2024-12-15"),
    ("quiet_mid_december", "2024-12-15", "2024-12-18"),
    ("late_december_rain", "2024-12-18", "2024-12-25"),
]
CASES = {name: (pd.Timestamp(lo, tz="UTC"), pd.Timestamp(hi, tz="UTC"))
         for name, lo, hi in FOLDS if not name.startswith("quiet_")}


def ensemble_features(windows: pd.DataFrame, prefix: str, expected_members: int,
                      threshold: float) -> pd.DataFrame:
    """Summarise member fractions only for complete, finite common windows."""
    if windows.duplicated(KEYS+["member"]).any():
        raise ValueError(f"Duplicate {prefix} member/window rows")
    valid = windows[np.isfinite(windows["rain_mm_24h"])].copy()
    valid["exceeds"] = valid["rain_mm_24h"] >= threshold
    grouped = valid.groupby(KEYS)
    result = grouped.agg(**{f"{prefix}_n": ("member", "nunique"),
                           f"{prefix}_fraction": ("exceeds", "mean"),
                           f"{prefix}_median_mm": ("rain_mm_24h", "median")}).reset_index()
    return result[result[f"{prefix}_n"] == expected_members].copy()


def build_features(gfs_dir: Path | None, gefs_file: Path | None, daily: bool,
                   threshold: float, allow_missing_gefs_runs: bool = False) -> tuple[pd.DataFrame, dict]:
    """Join exact valid windows from qualified source products at the three sites."""
    deterministic = load_forecast("ifs_oper", "2024-10-01", "2024-12-15")
    ensemble = load_forecast("ifs_ens", "2024-10-01", "2024-12-15")
    deterministic = deterministic[deterministic.site_id.isin(SITES)]
    ensemble = ensemble[ensemble.site_id.isin(SITES)]
    oper_windows = forecast_rolling_24h(deterministic)
    ens_windows = forecast_rolling_24h(ensemble)
    features = oper_windows[KEYS+["window_start", "rain_mm_24h"]].rename(columns={"rain_mm_24h": "ifs_deterministic_mm"})
    features = features.merge(ensemble_features(ens_windows, "ifs", 51, threshold), on=KEYS, validate="one_to_one")
    oper_times, ens_times = run_availability(deterministic), run_availability(ensemble)
    times = oper_times.merge(ens_times, on="run_time", suffixes=("_oper", "_ens"), validate="one_to_one")
    times["ifs_available_time"] = times[["available_time_oper", "available_time_ens"]].max(axis=1)
    features = features.merge(times[["run_time", "ifs_available_time"]], on="run_time", validate="many_to_one")
    coverage = {"ifs_window_rows": len(features), "ifs_members_required": 51,
                "original_replay_run_dates": ["2024-10-01", "2024-12-15"],
                "operational_replay_modified": False}
    if daily:
        features = features[(features.run_time.dt.hour == 0) &
                            ((features.window_end-features.run_time).dt.total_seconds() % 86400 == 0)]
    if gfs_dir is not None:
        paths = sorted(gfs_dir.glob("runs/*/points.parquet"))
        if len(paths) != (76 if daily else 152):
            raise ValueError(f"Historical GFS has {len(paths)} complete runs; expected {76 if daily else 152}")
        raw = pd.concat([pd.read_parquet(path) for path in paths], ignore_index=True)
        windows = forecast_rolling_24h(raw)
        features = features.merge(windows[KEYS+["rain_mm_24h"]].rename(columns={"rain_mm_24h": "gfs_deterministic_mm"}),
                                  on=KEYS, validate="one_to_one")
        if "source_last_modified" in raw:
            published = pd.to_datetime(raw.source_last_modified, format="%a, %d %b %Y %H:%M:%S GMT", utc=True)
            available = published.groupby(raw.run_time).max().rename("gfs_available_time").reset_index()
            lag = (available.gfs_available_time-available.run_time).dt.total_seconds()/3600
            if not lag.between(0, 24).all():
                raise ValueError("GFS archive publication timestamps do not establish plausible run availability")
            features = features.merge(available, on="run_time", validate="many_to_one")
            coverage["gfs_timing"] = "NOAA S3 Last-Modified of the latest requested lead"
        else:
            features["gfs_available_time"] = features.run_time+pd.Timedelta(hours=12)
            coverage["gfs_timing"] = "assumed run+12h; source publication timing unverified"
    if gefs_file is not None:
        if not daily:
            raise ValueError("The qualified GEFS pilot supports daily 00 UTC initialisations only")
        windows = pd.read_parquet(gefs_file)
        cycle_counts = windows.groupby("site_id").run_time.nunique()
        if set(cycle_counts.index) != set(SITES) or not cycle_counts.eq(76).all():
            raise ValueError("GEFS daily study does not cover all 76 run dates and the original three sites")
        valid_counts = windows[np.isfinite(windows.rain_mm_24h)].groupby("run_time").size()
        complete_runs = set(valid_counts[valid_counts == 31*7*len(SITES)].index)
        missing_runs = sorted(set(windows.run_time)-complete_runs)
        if missing_runs and not allow_missing_gefs_runs:
            raise ValueError(f"GEFS has {len(missing_runs)} missing/incomplete cycles; explicitly opt into a common-run pilot with --allow-missing-gefs-runs")
        windows = windows[windows.run_time.isin(complete_runs)]
        features = features[features.run_time.isin(complete_runs)]
        coverage.update(gefs_qualified_runs=len(complete_runs),
                        excluded_gefs_run_dates=[run.isoformat() for run in missing_runs],
                        exclusions="same missing GEFS cycles removed from every candidate and benchmark")
        features = features.merge(ensemble_features(windows, "gefs", 31, threshold), on=KEYS, validate="one_to_one")
        coverage.update(gefs_members_required=31, gefs_grid_degrees=1,
                        gefs_timing="IRI/CPC subset publication time unknown; explicit latency scenarios only",
                        gefs_daily_intervals="+24..48 h through +168..192 h; no first-day interval")
    features["lead_days"] = (features.window_start-features.run_time).dt.total_seconds()/86400
    features["ifs_deterministic_scaled"] = np.log1p(features.ifs_deterministic_mm/threshold)
    if "gfs_deterministic_mm" in features:
        features["gfs_deterministic_scaled"] = np.log1p(features.gfs_deterministic_mm/threshold)
    features = features.sort_values(KEYS).reset_index(drop=True)
    if features.empty:
        raise ValueError("No complete, matching forecast windows remain for the requested study")
    expected_runs = coverage.get("gefs_qualified_runs", 76 if daily else 152)
    expected = expected_runs*len(SITES)*(7 if gefs_file is not None else (8 if daily else 15))
    if len(features) != expected:
        raise ValueError(f"Incomplete forecast intersection: {len(features)} windows, expected {expected}; missing forecasts cannot be scored as dry or missed warnings")
    if daily:
        covered_days = {}
        for site, group in features.groupby("site_id"):
            expected_days = set(pd.date_range(group.window_end.min(), group.window_end.max(), freq="D"))
            if expected_days-set(group.window_end):
                raise ValueError(f"{site} has unsupported target days; event scoring must not count them as missed warnings")
            covered_days[site] = len(expected_days)
        coverage["covered_daily_target_ends"] = covered_days
    coverage.update(paired_window_rows=len(features), paired_runs=int(features.run_time.nunique()),
                    daily=daily, first_window_end=features.window_end.min().isoformat(),
                    last_window_end=features.window_end.max().isoformat(), threshold_mm_24h=threshold)
    return features, coverage


def purged_split(frame: pd.DataFrame, start: pd.Timestamp, end: pd.Timestamp,
                  embargo_days: int = 8) -> tuple[pd.Series, pd.Series]:
    """Withhold a target period at every site and purge overlapping forecast horizons."""
    if start.tzinfo is None or end.tzinfo is None or start >= end or embargo_days < 8:
        raise ValueError("Validation needs an ordered timezone-aware period and at least an eight-day embargo")
    test = (frame.window_end >= start) & (frame.window_end < end)
    margin = pd.Timedelta(days=embargo_days)
    train = (frame.window_end < start-margin) | (frame.window_start >= end+margin)
    return train, test


def out_of_fold(features: pd.DataFrame, observed: pd.DataFrame, ridge: float,
                threshold: float) -> tuple[pd.DataFrame, list[dict], dict[str, list[str]]]:
    """Fit on other weather periods, never on the withheld targets or transform statistics."""
    truth = observed[["site_id", "window_end", "rain_mm_24h"]].rename(columns={"rain_mm_24h": "observed_mm"})
    if truth.duplicated(["site_id", "window_end"]).any():
        raise ValueError("Duplicate observed verification windows")
    frame = features.merge(truth, on=["site_id", "window_end"], validate="many_to_one")
    frame = frame[np.isfinite(frame.observed_mm)].copy().reset_index(drop=True)
    frame["outcome"] = (frame.observed_mm >= threshold).astype(int)
    frame["p__ifs_deterministic"] = (frame.ifs_deterministic_mm >= threshold).astype(float)
    frame["p__ifs_ensemble"] = frame.ifs_fraction
    model_specs = {"logistic_ifs": ["ifs_fraction", "lead_days"],
                   "logistic_ifs_with_deterministic": ["ifs_fraction", "ifs_deterministic_scaled", "lead_days"]}
    if "gfs_deterministic_mm" in frame:
        frame["p__gfs_deterministic"] = (frame.gfs_deterministic_mm >= threshold).astype(float)
        model_specs["logistic_ifs_and_gfs_deterministic"] = ["ifs_fraction", "ifs_deterministic_scaled", "gfs_deterministic_scaled", "lead_days"]
    if "gefs_fraction" in frame:
        frame["p__gefs_ensemble"] = frame.gefs_fraction
        frame["p__equal_ensemble_pool"] = (frame.ifs_fraction+frame.gefs_fraction)/2
        model_specs["logistic_both_ensembles"] = ["ifs_fraction", "gefs_fraction", "lead_days"]
        if "gfs_deterministic_mm" in frame:
            model_specs["logistic_all_four_products"] = ["ifs_fraction", "gefs_fraction", "ifs_deterministic_scaled", "gfs_deterministic_scaled", "lead_days"]
    for model in model_specs:
        frame[f"p__{model}"] = np.nan
    frame["p__training_climatology"] = np.nan
    frame["fold"] = "unassigned"
    fits = []
    for fold, lo, hi in FOLDS:
        start, end = pd.Timestamp(lo, tz="UTC"), pd.Timestamp(hi, tz="UTC")
        train, test = purged_split(frame, start, end)
        if not test.any():
            continue
        if set(frame.loc[train, "run_time"]) & set(frame.loc[test, "run_time"]):
            raise ValueError("A forecast initialisation leaked across a purged validation fold")
        frame.loc[test, "fold"] = fold
        frame.loc[test, "p__training_climatology"] = frame.loc[train, "outcome"].mean()
        for name, columns in model_specs.items():
            record = {"fold": fold, "model": name, "test_start": lo, "test_end": hi,
                      "test_rows": int(test.sum()), "embargo_days": 8}
            try:
                model = fit_logistic(frame.loc[train, columns].to_numpy(), frame.loc[train, "outcome"].to_numpy(), ridge)
                frame.loc[test, f"p__{name}"] = model.predict(frame.loc[test, columns].to_numpy())
                record.update(model.as_dict(columns))
            except ValueError as exc:
                record.update(status="unassessed training fold", reason=str(exc))
            fits.append(record)
    if (frame.fold == "unassigned").any():
        raise ValueError("Some verification targets fall outside the predefined holdout periods")
    return frame, fits, model_specs


def replay_probability(frame: pd.DataFrame, probability_column: str, cutoff: float,
                       gefs_latency_hours: float | None,
                       preparation_cutoff: float | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Turn candidate probabilities into outlook/preparation events under stated timing.

    Peak rainfall retained on event records is the IFS deterministic support
    value, not a rainfall amount predicted by the logistic classifier.
    """
    if not 0 < cutoff <= 1 or (preparation_cutoff is not None and not 0 < preparation_cutoff <= 1):
        raise ValueError("Alert probabilities must be in (0,1]")
    rows = frame[np.isfinite(frame[probability_column])].copy()
    time_columns = ["ifs_available_time"]
    if "gfs_available_time" in rows:
        time_columns.append("gfs_available_time")
    if gefs_latency_hours is not None:
        rows["gefs_available_time"] = rows.run_time+pd.Timedelta(hours=gefs_latency_hours)
        time_columns.append("gefs_available_time")
    rows["available_time"] = rows[time_columns].max(axis=1)
    runs = rows.groupby("run_time").available_time.max().reset_index()
    lead_hours = (rows.window_start-rows.available_time).dt.total_seconds()/3600
    minimum = np.where(lead_hours <= 48, cutoff if preparation_cutoff is None else preparation_cutoff, cutoff)
    accepted = rows[rows[probability_column] >= minimum].copy()
    accepted["rain_mm_24h"] = accepted.ifs_deterministic_mm
    spells = merge_spells(accepted, float("-inf"), by=["site_id", "run_time"])
    events, notices = replay(spells, runs, gate=None)
    return events_frame(events), notices


def warning_burden(notices: pd.DataFrame, start: pd.Timestamp, end: pd.Timestamp) -> dict:
    """Measure unique site-time under warning so overbroad intervals stay visible."""
    durations, hours = [], 0.0
    for site in SITES:
        intervals = []
        for row in notices[notices.site_id == site].itertuples():
            lo, hi = max(row.interval_start, start), min(row.interval_end, end)
            if lo < hi:
                intervals.append((lo, hi))
                durations.append((hi-lo).total_seconds()/3600)
        merged = []
        for lo, hi in sorted(intervals):
            if merged and lo <= merged[-1][1]:
                merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
            else:
                merged.append((lo, hi))
        hours += sum((hi-lo).total_seconds()/3600 for lo, hi in merged)
    assessed = (end-start).total_seconds()/3600*len(SITES)
    return {"warning_site_days": hours/24, "assessed_site_days": assessed/24,
            "warning_time_fraction": hours/assessed if assessed else None,
            "max_notice_interval_hours": max(durations) if durations else 0.0}


def evaluate(features: pd.DataFrame, output: Path, sources: list[str], ridge: float,
             cutoffs: list[float], gefs_latency_hours: float | None,
             preparation_cutoff: float | None = None) -> dict:
    """Write auditable candidate probabilities, folds and replay outcome tables."""
    output.mkdir(parents=True, exist_ok=True)
    replay_dir = DATA_DIR / "replay"
    probability_rows, alert_rows, case_rows, fit_records = [], [], [], []
    original = pd.read_parquet(replay_dir / "screening_comparison.parquet")
    original.to_csv(output / "original_ifs_screening.csv", index=False)
    verification = {source: (pd.read_parquet(replay_dir/f"observed_windows_{source}.parquet"),
                             pd.read_parquet(replay_dir/f"observed_spells_{source}.parquet"))
                    for source in ["imerg", "cmorph", "imd", "gsod"]}
    for source in sources:
        frame, fits, _ = out_of_fold(features, verification[source][0], ridge, THRESHOLD_MM_24H)
        frame.to_parquet(output/f"predictions_{source}.parquet", index=False)
        frame.to_csv(output/f"predictions_{source}.csv", index=False)
        fit_records.extend({"training_reference": source, **fit} for fit in fits)
        models = [column for column in frame if column.startswith("p__")]
        common = np.isfinite(frame[models]).all(axis=1)
        for column in models:
            model = column[3:]
            metrics = probability_scores(frame.loc[common, "outcome"].to_numpy(), frame.loc[common, column].to_numpy())
            climate = probability_scores(frame.loc[common, "outcome"].to_numpy(), frame.loc[common, "p__training_climatology"].to_numpy())
            bss = None if not climate["brier"] else 1-metrics["brier"]/climate["brier"]
            probability_rows.append({"training_reference": source, "model": model, "comparison": "common assessed rows",
                                     "candidate_available_rows": int(np.isfinite(frame[column]).sum()),
                                     "total_target_rows": len(frame), "brier_skill_vs_training_climatology": bss, **metrics})
            if model == "training_climatology":
                continue
            for cutoff in ([0.5] if model in {"ifs_deterministic", "gfs_deterministic"} else cutoffs):
                events, notices = replay_probability(frame.loc[common], column, cutoff, gefs_latency_hours, preparation_cutoff)
                tag = f"{source}_{model}_p{cutoff:g}"
                events.to_csv(output/f"events_{tag}.csv", index=False)
                notices.to_csv(output/f"notices_{tag}.csv", index=False)
                for observed_source, (windows, spells) in verification.items():
                    # Keep the existing observed-event definitions; limit only the assessed study span/sites.
                    spells = spells[spells.site_id.isin(SITES) &
                                    (spells.first_window_end > frame.ifs_available_time.min()) &
                                    (spells.first_window_end <= frame.window_end.max())]
                    for stage in ["preparation", "any"]:
                        observed_scored, notice_scored = score(events, spells, windows, stage)
                        summary = summarise(observed_scored, notice_scored, SITES)
                        hits = observed_scored.loc[observed_scored.outcome == "hit", "notice_hours"].astype(float)
                        burden = warning_burden(notice_scored, frame.window_start.min(), frame.window_end.max())
                        alert_rows.append({"training_reference": source, "verification_source": observed_source,
                                           "model": model, "probability_cutoff": cutoff,
                                           "preparation_probability_cutoff": cutoff if preparation_cutoff is None else preparation_cutoff,
                                           "stage": stage,
                                           "observed_spells": int(summary.observed_spells.sum()),
                                           "hits": int(summary.hits.sum()), "late": int(summary.late.sum()),
                                           "misses": int(summary.misses.sum()), "notices": int(summary.notices.sum()),
                                           "false_alarms": int(summary.false_alarms.sum()),
                                           "median_notice_hours": float(hits.median()) if len(hits) else None, **burden})
                        if stage == "preparation":
                            for case, (lo, hi) in CASES.items():
                                observed_case = observed_scored[(observed_scored.obs_end > lo) & (observed_scored.obs_start < hi)]
                                notice_case = notice_scored[(notice_scored.interval_end > lo) & (notice_scored.interval_start < hi)]
                                for site in SITES:
                                    o, n = observed_case[observed_case.site_id == site], notice_case[notice_case.site_id == site]
                                    case_rows.append({"training_reference": source, "verification_source": observed_source,
                                                      "model": model, "probability_cutoff": cutoff,
                                                      "preparation_probability_cutoff": cutoff if preparation_cutoff is None else preparation_cutoff,
                                                      "case": case, "site": site,
                                                      "observed_spells": len(o), "hits": int((o.outcome == "hit").sum()),
                                                      "late": int((o.outcome == "late").sum()), "misses": int((o.outcome == "miss").sum()),
                                                      "notices": len(n), "false_alarms": int((n.outcome == "false alarm").sum()),
                                                      "first_preparation": None if n.empty else n.issued_at.min().isoformat()})
    probability_frame = pd.DataFrame([{k: v for k, v in row.items() if k != "reliability"} for row in probability_rows])
    probability_frame.to_csv(output/"probability_scores.csv", index=False)
    pd.DataFrame(alert_rows).to_csv(output/"alert_scores.csv", index=False)
    pd.DataFrame(case_rows).to_csv(output/"case_scores.csv", index=False)
    report = {"generated_at": datetime.now(timezone.utc).isoformat(), "status": "exploratory retrospective period-held-out study",
              "ridge_penalty": ridge, "probability_cutoffs": cutoffs, "gefs_latency_scenario_hours": gefs_latency_hours,
              "preparation_probability_cutoff": preparation_cutoff,
              "deterministic_score_encoding": "binary threshold decisions encoded 0/1 for benchmarking, not claims of certain weather",
              "probability_scores": probability_rows, "fits": fit_records,
              "limits": ["one season and three correlated sites; no claim of operational calibration",
                         "final satellite observations used as retrospective labels, not contemporaneous model inputs",
                         "GEFS daily subset publication timing unqualified; warning-time results are latency scenarios",
                         "fixed cutoffs are sensitivity experiments, not approved industrial action thresholds",
                         "existing observed-event overlap scoring retained; IMD/GSOD daily windows differ from the satellite target windows",
                         "unavailable fitted folds stay missing; probability comparisons use common assessed rows"]}
    (output/"results.json").write_text(json.dumps(report, indent=2, allow_nan=False))
    return report


def main(argv: list[str] | None = None) -> int:
    """Run a clearly isolated retrospective calibration/replay experiment."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--gfs-dir", type=Path)
    parser.add_argument("--gefs-file", type=Path)
    parser.add_argument("--daily", action="store_true")
    parser.add_argument("--allow-missing-gefs-runs", action="store_true", help="exclude incomplete GEFS runs from every candidate; require continuous target-day coverage")
    parser.add_argument("--obs-sources", default="imerg,cmorph")
    parser.add_argument("--ridge", type=float, default=1.0)
    parser.add_argument("--cutoffs", default="0.1,0.2,0.3,0.5")
    parser.add_argument("--gefs-latency-hours", type=float, default=12.0)
    parser.add_argument("--preparation-cutoff", type=float, help="optional separate preparation probability; otherwise use each sweep cutoff")
    args = parser.parse_args(argv)
    sources, cutoffs = args.obs_sources.split(","), [float(x) for x in args.cutoffs.split(",")]
    if not sources or any(s not in {"imerg", "cmorph"} for s in sources) or not cutoffs or any(not 0 < p <= 1 for p in cutoffs):
        parser.error("Choose imerg/cmorph training references and probability cutoffs in (0,1]")
    if args.preparation_cutoff is not None and not 0 < args.preparation_cutoff <= 1:
        parser.error("Preparation probability must be in (0,1]")
    if not np.isfinite(args.gefs_latency_hours) or not 0 <= args.gefs_latency_hours <= 48:
        parser.error("GEFS latency scenario must be between zero and 48 hours")
    features, coverage = build_features(args.gfs_dir, args.gefs_file, args.daily, THRESHOLD_MM_24H, args.allow_missing_gefs_runs)
    args.output.mkdir(parents=True, exist_ok=True)
    features.to_parquet(args.output/"features.parquet", index=False)
    (args.output/"coverage.json").write_text(json.dumps(coverage, indent=2))
    print(json.dumps(coverage), flush=True)
    result = evaluate(features, args.output, sources, args.ridge, cutoffs,
                      args.gefs_latency_hours if args.gefs_file is not None else None, args.preparation_cutoff)
    from .study_report import render_report
    print(f"Report: {render_report(args.output)}", flush=True)
    for row in result["probability_scores"]:
        value = "unassessed" if row["brier"] is None else f"{row['brier']:.5f}"
        print(f"{row['training_reference']} {row['model']}: n={row['rows']} Brier={value}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
