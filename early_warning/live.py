"""Current status of every site from the most recent archived forecast runs.

Replays the last few days of runs with the operating ensemble screen, so open
events keep the IDs and notice history they would have in continuous operation.

Example:
    python -m early_warning.live --days 4
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta, timezone

import pandas as pd

from .config import DATA_DIR, OPERATING_MIN_MEMBERS, THRESHOLD_MM_24H
from .events import events_frame, merge_spells, replay
from .rainfall import forecast_rolling_24h
from .replay import load_forecast, run_availability
from .sites import load_sites
from .verify import make_gate

LIVE_DIR = DATA_DIR / "live"


def build_status(now: datetime, days: int, threshold: float, min_members: int) -> dict:
    """Compute live status as of ``now`` (UTC) from runs of the last ``days`` days."""
    start, end = f"{now - timedelta(days=days):%Y-%m-%d}", f"{now:%Y-%m-%d}"
    oper = load_forecast("ifs_oper", start, end)
    runs = run_availability(oper)
    runs = runs[runs["available_time"] <= now]
    windows = forecast_rolling_24h(oper[oper["run_time"].isin(runs["run_time"])])
    spells = merge_spells(windows, threshold, by=["site_id", "run_time"])
    gate, ens_windows, ens_latest = None, None, None
    try:
        ens = load_forecast("ifs_ens", start, end)
        ens_runs = run_availability(ens)
        ens_runs = ens_runs[ens_runs["available_time"] <= now]
        ens_windows = forecast_rolling_24h(ens[ens["run_time"].isin(ens_runs["run_time"])])
        gate = make_gate(ens_windows, ens_runs, threshold, min_members)
        ens_latest = ens_runs["run_time"].max()
    except FileNotFoundError:
        pass
    events, notices = replay(spells, runs, gate=gate)
    latest = runs.sort_values("run_time").iloc[-1]
    age_h = (now - latest["available_time"]).total_seconds() / 3600
    status = {"generated_at": now.isoformat(), "threshold_mm_24h": threshold, "min_members": min_members,
              "latest_run": latest["run_time"].isoformat(), "latest_run_available": latest["available_time"].isoformat(),
              "latest_run_age_hours": round(age_h, 1), "stale": bool(age_h > 18),
              "latest_ensemble_run": None if ens_latest is None or pd.isna(ens_latest) else ens_latest.isoformat(),
              "runs_used": int(len(runs)), "sites": []}
    for site in load_sites():
        w = windows[(windows["site_id"] == site.site_id) & (windows["run_time"] == latest["run_time"])
                    & (windows["window_end"] > now)]
        if w.empty:
            status["sites"].append({"site_id": site.site_id, "site_name": site.site_name,
                                    "state_name": site.state, "status": "Forecast data not yet loaded",
                                    "event": None, "peak_mm_24h": None, "peak_window_start": None,
                                    "peak_window_end": None, "ifs": [], "ens_median": [], "ens_p90": [],
                                    "ens_members_reaching_any": None})
            continue
        peak = w.loc[w["rain_mm_24h"].idxmax()]
        open_events = [e for e in events if e.site_id == site.site_id and e.end > now and e.history
                       and e.history[-1]["run_time"] == latest["run_time"]]
        state, event_info = "No heavy rain flagged", None
        if open_events:
            e = min(open_events, key=lambda ev: ev.start)
            last = e.history[-1]
            if e.first_preparation_at is not None:
                state = "Prepare"
            elif e.first_outlook_at is not None:
                state = "Outlook"
            else:
                state = "Watching (low ensemble support)"
            event_info = {"event_id": e.event_id, "window_start": last["window_start"].isoformat(),
                          "spell_end": last["spell_end"].isoformat(), "peak_mm_24h": last["peak_mm_24h"],
                          "members_reaching": last["members_reaching"], "members_assessed": last["members_assessed"],
                          "first_outlook_at": e.first_outlook_at.isoformat() if e.first_outlook_at is not None else None,
                          "first_preparation_at": e.first_preparation_at.isoformat() if e.first_preparation_at is not None else None}
        entry = {"site_id": site.site_id, "site_name": site.site_name, "state_name": site.state, "status": state,
                 "event": event_info, "peak_mm_24h": round(float(peak["rain_mm_24h"]), 1),
                 "peak_window_start": peak["window_start"].isoformat(), "peak_window_end": peak["window_end"].isoformat(),
                 "ifs": [[t.isoformat(), round(float(v), 1)] for t, v in zip(w["window_end"], w["rain_mm_24h"])],
                 "ens_median": [], "ens_p90": [], "ens_members_reaching_any": None}
        if ens_windows is not None and ens_latest is not None and not pd.isna(ens_latest):
            ew = ens_windows[(ens_windows["site_id"] == site.site_id) & (ens_windows["run_time"] == ens_latest)
                             & (ens_windows["window_end"] > now)]
            if ew.empty:
                status["sites"].append(entry)
                continue
            q = ew.groupby("window_end")["rain_mm_24h"].quantile([0.5, 0.9]).unstack()
            entry["ens_median"] = [[t.isoformat(), round(float(v), 1)] for t, v in q[0.5].items()]
            entry["ens_p90"] = [[t.isoformat(), round(float(v), 1)] for t, v in q[0.9].items()]
            entry["ens_members_reaching_any"] = int((ew.groupby("member")["rain_mm_24h"].max() >= threshold).sum())
        status["sites"].append(entry)
    order = {"Prepare": 0, "Outlook": 1, "Watching (low ensemble support)": 2, "No heavy rain flagged": 3,
             "Forecast data not yet loaded": 4}
    status["sites"].sort(key=lambda s: (order[s["status"]], s["event"]["window_start"] if s["event"] else "",
                                       -(s["peak_mm_24h"] or 0)))
    status["notices"] = json.loads(notices.to_json(orient="records", date_format="iso")) if len(notices) else []
    events_frame(events).to_parquet(LIVE_DIR / "events.parquet", index=False)
    return status


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--days", type=int, default=4, help="days of recent runs to replay")
    parser.add_argument("--now", default=None, help="evaluate as of this UTC time (ISO); default is the current time")
    args = parser.parse_args(argv)
    now = datetime.fromisoformat(args.now).replace(tzinfo=timezone.utc) if args.now else datetime.now(timezone.utc)
    LIVE_DIR.mkdir(parents=True, exist_ok=True)
    status = build_status(pd.Timestamp(now), args.days, THRESHOLD_MM_24H, OPERATING_MIN_MEMBERS)
    (LIVE_DIR / "status.json").write_text(json.dumps(status, indent=1), encoding="utf-8")
    print(f"Latest run {status['latest_run']} (age {status['latest_run_age_hours']} h, stale={status['stale']}); "
          f"ensemble {status['latest_ensemble_run']}")
    for s in status["sites"]:
        print(f"  {s['site_id']}: {s['status']}; peak {s['peak_mm_24h']} mm/24h ending {s['peak_window_end']}; "
              f"members reaching threshold in 7 days: {s['ens_members_reaching_any']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
