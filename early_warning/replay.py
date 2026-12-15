"""Replay the archived forecasts as issued and score them against observed rainfall.

Reads the forecast and observation archives, writes result tables to
``<EWS_DATA_DIR>/replay/`` and prints the scorecard.

Example:
    python -m early_warning.replay --obs-sources imd,gsod,cmorph,imerg --min-members 0,5,10,15,26

``--min-members`` lists ensemble screening levels to compare: a notice needs at
least that many of the 51 members to agree (0 = no screening). Tables for each
level are written with the suffix ``_m<N>``.

Each observed source is scored separately. An hourly source (cmorph) is turned
into rolling 24-hour totals; a daily source (imd) is used as fixed 24-hour
windows ending 08:30 IST, so a spell split across that boundary can be missed.
"""
from __future__ import annotations

import argparse
import json
import sys

import pandas as pd

from .config import DATA_DIR, FORECAST_DIR, HINDCAST_END, HINDCAST_START, THRESHOLD_MM_24H
from .events import events_frame, merge_spells, replay
from .rainfall import forecast_rolling_24h, observed_rolling_24h
from .sites import load_sites
from .verify import ensemble_support, make_gate, score, summarise

REPLAY_DIR = DATA_DIR / "replay"
_HTTP_DATE = "%a, %d %b %Y %H:%M:%S GMT"


def load_forecast(model: str, start: str | None = None, end: str | None = None) -> pd.DataFrame:
    """Load archived runs of one model, optionally limited to run dates ``start``..``end`` (YYYY-MM-DD)."""
    lo = (start or "0000-00-00").replace("-", "") + "00"
    hi = (end or "9999-99-99").replace("-", "") + "23"
    files = [f for f in sorted((FORECAST_DIR / f"model={model}").glob("run=*.parquet")) if lo <= f.stem[4:] <= hi]
    if not files:
        raise FileNotFoundError(f"No archived runs for {model} in {start}..{end} under {FORECAST_DIR}")
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def run_availability(forecast: pd.DataFrame) -> pd.DataFrame:
    """When each run became available: the latest publication time of its files.

    Runs fetched from a mirror carry no publication time. They are given the
    median publication lag of the runs that do have one (9 hours if none do).
    """
    published = pd.to_datetime(forecast["source_last_modified"], format=_HTTP_DATE, utc=True)
    runs = published.groupby(forecast["run_time"]).max().rename("available_time").reset_index()
    known = runs["available_time"].notna()
    typical = (runs.loc[known, "available_time"] - runs.loc[known, "run_time"]).median() if known.any() else pd.Timedelta(hours=9)
    runs.loc[~known, "available_time"] = runs.loc[~known, "run_time"] + typical
    lag_h = (runs["available_time"] - runs["run_time"]).dt.total_seconds() / 3600
    if not lag_h.between(3, 24).all():
        raise ValueError(f"Publication lag outside 3-24 h (min {lag_h.min():.1f}, max {lag_h.max():.1f}); "
                         "the archive timestamps cannot be used as availability times")
    return runs


def observed_windows(source: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Load one observed source and return (intervals, 24-hour windows)."""
    files = sorted((DATA_DIR / "obs" / f"source={source}").glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No observed data for source {source}")
    intervals = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    span = (intervals["interval_end"] - intervals["interval_start"]).unique()
    if len(span) == 1 and span[0] == pd.Timedelta(hours=1):
        return intervals, observed_rolling_24h(intervals)
    if len(span) == 1 and span[0] == pd.Timedelta(hours=24):
        windows = intervals.dropna(subset=["rain_mm"]).rename(
            columns={"interval_start": "window_start", "interval_end": "window_end", "rain_mm": "rain_mm_24h"})
        return intervals, windows[["site_id", "window_start", "window_end", "rain_mm_24h"]]
    raise ValueError(f"Observed source {source} must be all hourly or all daily intervals")


def eligible_replay_sites(forecast: pd.DataFrame, runs: pd.DataFrame, registered: list[str]) -> list[str]:
    """Select sites with some valid rainfall data in every archived forecast cycle.

    Newly registered or partly backfilled sites remain unassessed instead of
    becoming false misses when their observations arrive before their forecasts.
    This is a cycle-coverage gate, not a guarantee of every lead or observation.
    """
    expected = set(runs["run_time"])
    if not expected or forecast.empty:
        return []
    valid = forecast.dropna(subset=["tp_mm_since_run_start"])
    covered = {site: set(group["run_time"]) for site, group in valid.groupby("site_id")}
    return [site for site in registered if covered.get(site, set()) == expected]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--threshold", type=float, default=THRESHOLD_MM_24H, help="mm in 24 hours")
    parser.add_argument("--obs-sources", default="imd,gsod,cmorph,imerg",
                        help="observed sources under obs/, comma-separated; a source with no data is skipped")
    parser.add_argument("--min-members", default="0,5,10,15,26", help="ensemble screening levels to compare")
    parser.add_argument("--start", default=HINDCAST_START, help="first run date, YYYY-MM-DD")
    parser.add_argument("--end", default=HINDCAST_END, help="last run date, YYYY-MM-DD")
    args = parser.parse_args(argv)
    site_ids = [s.site_id for s in load_sites()]
    levels = [int(v) for v in args.min_members.split(",")]

    oper = load_forecast("ifs_oper", args.start, args.end)
    runs = run_availability(oper)
    registered_sites = site_ids
    site_ids = eligible_replay_sites(oper, runs, registered_sites)
    unassessed_sites = sorted(set(registered_sites) - set(site_ids))
    if not site_ids:
        raise ValueError("No registered site has valid rainfall data in every replay forecast cycle")
    if unassessed_sites:
        print(f"Unassessed (incomplete forecast-cycle coverage): {', '.join(unassessed_sites)}")
    oper = oper[oper["site_id"].isin(site_ids)]
    fc_windows = forecast_rolling_24h(oper)
    spells = merge_spells(fc_windows, args.threshold, by=["site_id", "run_time"])
    first_issue = runs["available_time"].min()

    ens_windows = ens_runs = None
    try:
        ens = load_forecast("ifs_ens", args.start, args.end)
        ens_windows, ens_runs = forecast_rolling_24h(ens), run_availability(ens)
    except FileNotFoundError:
        print("No ensemble archive; screening levels above 0 are skipped")
        levels = [0]
    cycles_without_ens = 0 if ens_runs is None else int((~runs["run_time"].isin(ens_runs["run_time"])).sum())

    REPLAY_DIR.mkdir(parents=True, exist_ok=True)
    tables = {"forecast_windows": fc_windows, "run_availability": runs}
    obs = {}
    for source in args.obs_sources.split(","):
        try:
            intervals, obs_windows = observed_windows(source)
        except FileNotFoundError:
            print(f"Observed source {source} has no data; skipped")
            continue
        last_run = runs["run_time"].max()
        if obs_windows["window_end"].min() > first_issue + pd.Timedelta(days=2) or obs_windows["window_end"].max() < last_run:
            print(f"Observed source {source} does not cover the replay period; skipped")
            continue
        observed = merge_spells(obs_windows, args.threshold, by=["site_id"])
        # Score only what the replay period could have warned about and the observations cover.
        observed = observed[observed["site_id"].isin(site_ids) &
                            (observed["first_window_end"] > first_issue) & (observed["start"] <= runs["run_time"].max())]
        obs[source] = (obs_windows, observed)
        tables.update({f"observed_intervals_{source}": intervals, f"observed_windows_{source}": obs_windows,
                       f"observed_spells_{source}": observed})

    comparison = []
    for level in levels:
        gate = None if ens_windows is None else make_gate(ens_windows, ens_runs, args.threshold, level)
        events, notices = replay(spells, runs, gate=gate)
        ev = events_frame(events)
        tables.update({f"events_m{level}": ev, f"notices_m{level}": notices,
                       f"history_m{level}": pd.DataFrame([h for e in events for h in e.history])})
        for source, (obs_windows, observed) in obs.items():
            scoreable = ev[ev["span_end"] <= obs_windows["window_end"].max()]
            for stage in ("preparation", "any"):
                o, n = score(scoreable, observed, obs_windows, stage)
                tables.update({f"score_observed_{stage}_{source}_m{level}": o,
                               f"score_notices_{stage}_{source}_m{level}": n})
                card = summarise(o, n, site_ids)
                hits = o.loc[o["outcome"] == "hit", "notice_hours"].astype(float)
                comparison.append({
                    "min_members": level, "obs_source": source, "stage": stage,
                    "observed_spells": int(card["observed_spells"].sum()), "hits": int(card["hits"].sum()),
                    "late": int(card["late"].sum()), "misses": int(card["misses"].sum()),
                    "notices": int(card["notices"].sum()), "false_alarms": int(card["false_alarms"].sum()),
                    "median_notice_hours": round(float(hits.median()), 1) if len(hits) else None})
    comparison = pd.DataFrame(comparison)
    tables["screening_comparison"] = comparison
    if ens_windows is not None:
        tables["ensemble_support"] = ensemble_support(ens_windows, tables[f"events_m{levels[0]}"], args.threshold)
    for name, table in tables.items():
        table.to_parquet(REPLAY_DIR / f"{name}.parquet", index=False)
    summary = {"threshold_mm_24h": args.threshold, "first_run": str(runs["run_time"].min()),
               "assessed_sites": site_ids, "unassessed_sites": unassessed_sites,
               "last_run": str(runs["run_time"].max()), "runs": int(len(runs)),
               "ensemble_runs": 0 if ens_runs is None else int(len(ens_runs)),
               "forecast_cycles_without_ensemble": cycles_without_ens, "min_members_levels": levels,
               "obs_sources": list(obs)}
    (REPLAY_DIR / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    for stage in ("preparation", "any"):
        print(f"\n== {stage} notices ==")
        print(comparison[comparison["stage"] == stage].drop(columns="stage").to_string(index=False))
    print(f"\n{json.dumps(summary)}\nWrote {len(tables)} tables to {REPLAY_DIR}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
