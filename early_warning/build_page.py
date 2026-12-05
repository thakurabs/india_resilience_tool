"""Build the self-contained demonstration dashboard and the drill emails.

Reads the replay tables and the live status, writes
``<EWS_DATA_DIR>/site/index.html`` and ``.eml`` files to the outbox.

The page has two tabs: "Today" (the current forecast for every unit, ranked by
priority, with a community map for the top sites) and "2024: would it have worked?"
(the hindcast replay that steps through every archived forecast update). The
performance scorecards sit under "Technical details". Everything the page shows is
exported here; the template only draws it.

Example:
    python -m early_warning.build_page
"""
from __future__ import annotations

import argparse
import json
import math
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from .config import (ARCGIS_COMMUNITY_APP, ARCGIS_COMMUNITY_SITES, CASE_NAMES, DATA_DIR, FORECAST_UNITS_DIR,
                     OPERATING_MIN_MEMBERS, THRESHOLD_MM_24H, WATCH_MIN_FRACTION)
from .emails import coordinator_email, site_email, write_eml
from .priority import assess
from .rainfall import accumulation_from_messages, forecast_rolling_24h
from .sites import load_sites, load_units

REPLAY_DIR, LIVE_DIR, SITE_DIR = DATA_DIR / "replay", DATA_DIR / "live", DATA_DIR / "site"
TEMPLATE = Path(__file__).with_name("page_template.html")
VENDOR = Path(__file__).with_name("vendor")
COMMUNITY_DIR = DATA_DIR / "community"
OUTLINE = DATA_DIR / "reference" / "india_outline_simplified.json"
#: Water features kept per site on the page (nearest first); dense cities carry hundreds.
COMMUNITY_MAX_WATER = 150
#: Village and town name labels kept per site (towns and villages first, then nearest), to keep the map readable.
COMMUNITY_MAX_PLACES = 25
#: Hours from publication to the next expected update: one 00 UTC run a day (daily_update.py, CHG-0889).
UPDATE_INTERVAL_H = 24
IST = "Asia/Kolkata"
#: label, kind, and whether the scorecard shows it without asking
SOURCES = {"imd": ("IMD gridded rain gauges", "daily", True), "gsod": ("Nearest official station", "daily", True),
           "cmorph": ("CMORPH satellite", "hourly", False), "imerg": ("IMERG satellite", "hourly", False)}
SHORT_NAMES = {"GUM": "Gummidipoondi", "JAJ": "Jajpur", "HAL": "Haldia",
               "MUM": "Mumbai", "BLR": "Bangalore", "ADP": "Adityapur"}
DAY = pd.Timedelta(days=1)


def _ms(stamp) -> int | None:
    return None if stamp is None or pd.isna(stamp) else int(pd.Timestamp(stamp).timestamp() * 1000)


def _num(value, digits: int = 1):
    return None if value is None or pd.isna(value) else round(float(value), digits)


def _clean(value):
    """Make a value JSON-safe: NaN and NaT become null."""
    if isinstance(value, dict):
        return {k: _clean(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_clean(v) for v in value]
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def _read(name: str) -> pd.DataFrame:
    return pd.read_parquet(REPLAY_DIR / f"{name}.parquet")


def build_releases(site_ids: list[str]) -> tuple[list[dict], list[int], pd.DataFrame]:
    """Every forecast update with its 24-hour totals per site.

    Returns (releases, steps, index) where ``steps`` are the window-end lead
    hours shared by all runs and ``index`` maps ``run_time`` to release number.
    """
    fc = _read("forecast_windows")
    avail = _read("run_availability").sort_values("available_time").reset_index(drop=True)
    fc["step_h"] = ((fc["window_end"] - fc["run_time"]).dt.total_seconds() / 3600).round().astype(int)
    steps = sorted(fc["step_h"].unique())
    wide = fc.pivot_table(index=["run_time", "site_id"], columns="step_h", values="rain_mm_24h").reindex(columns=steps)
    wide = wide.reindex(pd.MultiIndex.from_product([avail["run_time"], site_ids], names=["run_time", "site_id"]))
    releases = []
    for r in avail.itertuples():
        curves = {s: [_num(v) for v in wide.loc[(r.run_time, s)].tolist()] for s in site_ids}
        releases.append({"t": _ms(r.available_time), "run": _ms(r.run_time), "curves": curves})
    avail["index"] = range(len(avail))
    return releases, [int(s) for s in steps], avail


def build_level(level: int, index: pd.DataFrame, site_names: dict[str, str], sources: list[str], threshold: float,
                write_outbox: bool) -> dict:
    """Decisions, emails and scores for one ensemble screening level."""
    history, events, notices = _read(f"history_m{level}"), _read(f"events_m{level}"), _read(f"notices_m{level}")
    release_of = dict(zip(index["run_time"], index["index"]))
    rows: dict[str, dict] = {}
    for h in history.sort_values("window_start").itertuples():
        slot = rows.setdefault(str(release_of[h.run_time]), {})
        if h.site_id in slot:
            continue  # two spells for one site in one forecast: keep the earlier window
        slot[h.site_id] = {"event_id": h.event_id, "stage": h.stage, "lead_h": _num(h.lead_hours),
                           "ws": _ms(h.window_start), "se": _ms(h.spell_end), "fwe": _ms(h.first_window_end),
                           "peak": _num(h.peak_mm_24h), "mr": _num(h.members_reaching, 0), "ma": _num(h.members_assessed, 0),
                           "action": h.action, "held": bool(h.screened_out), "issued": _ms(h.issued_at)}
    emails: dict[str, dict] = {}
    if len(notices):
        for stamp, group in notices.groupby("issued_at"):
            batch = group.to_dict("records")
            for n in batch:
                subject, body = site_email(n, site_names[n["site_id"]], threshold)
                emails[f"{n['event_id']}|{n['action']}"] = {"subject": subject, "body": body}
                if write_outbox:
                    write_eml(f"{pd.Timestamp(stamp):%Y%m%dT%H%M}_{n['event_id']}_{n['action']}", subject, body)
            subject, body = coordinator_email(batch, site_names, threshold)
            for n in batch:
                emails[f"{n['event_id']}|{n['action']}|coordinator"] = {"subject": subject, "body": body}
            if write_outbox:
                write_eml(f"{pd.Timestamp(stamp):%Y%m%dT%H%M}_coordinator", subject, body)
    comparison = _read("screening_comparison")
    score = {}
    for s in sources:
        card = comparison[(comparison["min_members"] == level) & (comparison["obs_source"] == s) & (comparison["stage"] == "preparation")].iloc[0]
        spells = _read(f"score_observed_preparation_{s}_m{level}")
        sent = _read(f"score_notices_preparation_{s}_m{level}")
        score[s] = {
            "summary": {k: _num(card[k]) if k == "median_notice_hours" else int(card[k])
                        for k in ("observed_spells", "hits", "late", "misses", "notices", "false_alarms", "median_notice_hours")},
            "spells": [{"site": r.site_id, "start": _ms(r.obs_start), "end": _ms(r.obs_end), "reached": _ms(r.reached_at),
                        "peak": _num(r.obs_peak_mm_24h), "outcome": r.outcome, "event_id": r.event_id,
                        "issued": _ms(r.issued_at), "notice_h": _num(r.notice_hours)} for r in spells.itertuples()],
            "notices": [{"event_id": r.event_id, "site": r.site_id, "issued": _ms(r.issued_at), "obs_max": _num(r.obs_max_mm_24h),
                         "outcome": r.outcome} for r in sent.itertuples()],
        }
    return {"rows": rows, "emails": emails, "score": score,
            "events": [{"id": e.event_id, "site": e.site_id, "span_start": _ms(e.span_start), "span_end": _ms(e.span_end),
                        "outlook_at": _ms(e.first_outlook_at), "prep_at": _ms(e.first_preparation_at),
                        "peak": _num(e.peak_mm_24h)} for e in events.itertuples()]}


def build_observed(sources: list[str], site_ids: list[str], site_names: dict[str, str]) -> tuple[dict, list[dict]]:
    """Observed 24-hour totals per source and site, and where each is measured."""
    obs: dict[str, dict] = {}
    meta = []
    for s in sources:
        label, kind, default = SOURCES[s]
        windows, intervals = _read(f"observed_windows_{s}"), _read(f"observed_intervals_{s}")
        entry: dict = {"kind": kind}
        where = {}
        for site in site_ids:
            w = windows[windows["site_id"] == site].sort_values("window_end")
            entry[site] = [[_ms(t), _num(v)] for t, v in zip(w["window_end"], w["rain_mm_24h"])]
            site_intervals = intervals[intervals["site_id"] == site]
            if site_intervals.empty:
                where[site] = {"place": "Data not yet loaded", "km": None, "available": False}
                continue
            first = site_intervals.iloc[0]
            place = f"{first['station_name']} weather station" if s == "gsod" else "centre of the grid cell used"
            where[site] = {"place": place, "km": round(float(first["grid_dist_km"])), "available": True}
        obs[s] = entry
        meta.append({"key": s, "label": label, "kind": kind, "default": default, "where": where})
    return obs, meta


def build_cases(events: pd.DataFrame, history: pd.DataFrame, spells_by_source: dict[str, pd.DataFrame],
                last_release: pd.Timestamp) -> list[dict]:
    """Group events that overlap in time (across sites) into replay cases.

    Observed heavy-rain spells that no event covers get a case of their own, so
    a missed spell can be opened in the replay.
    """
    groups: list[dict] = []
    for e in events.sort_values("span_start").itertuples():
        first_flag = history.loc[history["event_id"] == e.event_id, "issued_at"].min()
        if groups and e.span_start <= groups[-1]["end"] + 2 * DAY:
            g = groups[-1]
            g["end"], g["first_flag"] = max(g["end"], e.span_end), min(g["first_flag"], first_flag)
            g["events"].append(e)
        else:
            groups.append({"start": e.span_start, "end": e.span_end, "first_flag": first_flag, "events": [e]})
    for source, spells in spells_by_source.items():
        for o in spells.itertuples():
            if any(o.start <= g["end"] + DAY and o.end >= g["start"] - DAY for g in groups):
                continue
            groups.append({"start": o.start, "end": o.end, "first_flag": o.start - 5 * DAY, "events": [], "unflagged": o.site_id})
    cases = []
    for g in sorted(groups, key=lambda x: x["start"]):
        d1, d2 = g["start"].tz_convert(IST), g["end"].tz_convert(IST)
        span = f"{d1.day} {d1:%b}" if d1.date() == d2.date() else (f"{d1.day}–{d2.day} {d2:%b}" if d1.month == d2.month else f"{d1.day} {d1:%b}–{d2.day} {d2:%b}")
        named = next((name for name, lo, hi in CASE_NAMES
                      if g["start"] <= pd.Timestamp(hi, tz="UTC") + DAY and g["end"] >= pd.Timestamp(lo, tz="UTC")), None)
        label = f"{named} ({span})" if named else (f"Unflagged rain, {span}" if not g["events"] else f"Flagged period, {span}")
        month_start = g["first_flag"].tz_convert(IST).normalize().replace(day=1)
        month_end = month_start + pd.offsets.MonthBegin(1)
        end = max(month_end, (g["end"] + DAY).tz_convert(IST).normalize() + DAY)
        site = max(g["events"], key=lambda e: e.peak_mm_24h).site_id if g["events"] else g["unflagged"]
        cases.append({"label": label, "named": bool(named), "start": _ms(month_start), "end": _ms(end) - 60000,
                      "focus_start": _ms(min(g["first_flag"], g["start"]) - DAY), "focus_end": _ms(g["end"] + 2 * DAY),
                      "events": [e.event_id for e in g["events"]], "site": site,
                      "open_at": None if g["events"] else _ms(g["start"] - pd.Timedelta(hours=12)),
                      "archive_ends_inside": bool(last_release.tz_convert(IST) < end)})
    order = [name for name, _, _ in CASE_NAMES]
    cases.sort(key=lambda c: (0, order.index(c["label"].split(" (")[0])) if c["named"] else (1, c["start"]))
    return cases


def _limit_current_rainfall(snapshot: dict, rain_key: str) -> None:
    """Limit displayed rolling totals to window ends in the saved next seven days.

    The snapshot time is fixed, so reopening the page does not make old data
    appear current. Missing/non-finite totals remain null; no daily totals are
    added together because the 24-hour windows overlap. Source files and alert
    decisions are retained unchanged.
    """
    start = pd.Timestamp(snapshot["generated_at"])
    if pd.isna(start) or start.tzinfo is None:
        raise ValueError("A current forecast snapshot needs a timezone-aware generated_at")
    end = start + pd.Timedelta(days=7)
    snapshot["period_start_ms"], snapshot["period_end_ms"] = _ms(start), _ms(end)
    for site in snapshot["sites"]:
        for key in (rain_key, "ens_median", "ens_p90"):
            if key in site:
                site[key] = [[t, v if v is not None and math.isfinite(v) else None]
                             for t, v in site[key] if start < pd.Timestamp(t) <= end]
        finite = [(t, v) for t, v in site.get(rain_key, []) if v is not None]
        peak = max(finite, key=lambda point: point[1]) if finite else None
        site["peak_mm_24h"] = None if peak is None else peak[1]
        site["peak_window_end"] = None if peak is None else peak[0]
        site["peak_window_start"] = None if peak is None else (pd.Timestamp(peak[0]) - DAY).isoformat()


def _current_ensemble_counts(snapshot: dict) -> None:
    """Recount available IFS members over exactly the displayed rainfall period.

    Older saved summaries counted the full archive horizon. Quantiles cannot
    recover member counts, so an absent raw ensemble leaves the count unknown.
    This descriptive count does not change ensemble gating or issue notices.
    """
    for site in snapshot["sites"]:
        site["ens_members_reaching_any"], site["ens_members_assessed"] = None, None
    run = snapshot.get("latest_ensemble_run")
    if run is None:
        return
    path = DATA_DIR / "forecast" / "model=ifs_ens" / f"run={pd.Timestamp(run):%Y%m%d%H}.parquet"
    if not path.exists():
        return
    windows = forecast_rolling_24h(pd.read_parquet(path))
    start = pd.to_datetime(snapshot["period_start_ms"], unit="ms", utc=True)
    end = pd.to_datetime(snapshot["period_end_ms"], unit="ms", utc=True)
    windows = windows[(windows["run_time"] == pd.Timestamp(run))
                      & (windows["window_end"] > start) & (windows["window_end"] <= end)]
    windows = windows[windows["rain_mm_24h"].map(math.isfinite)]
    members = windows.groupby(["site_id", "member"])["rain_mm_24h"].max()
    for site in snapshot["sites"]:
        if site["site_id"] in members.index.get_level_values("site_id"):
            peaks = members.loc[site["site_id"]]
            site["ens_members_assessed"] = int(len(peaks))
            site["ens_members_reaching_any"] = int((peaks >= snapshot["threshold_mm_24h"]).sum())


def build_live() -> dict | None:
    """Live status reshaped for the page, or None if it has not been produced."""
    path = LIVE_DIR / "status.json"
    if not path.exists():
        return None
    live = json.loads(path.read_text(encoding="utf-8"))
    present = {s["site_id"] for s in live["sites"]}
    for site in load_sites():
        if site.site_id not in present:
            live["sites"].append({"site_id": site.site_id, "site_name": site.site_name,
                                  "state_name": site.state, "status": "Forecast data not yet loaded",
                                  "event": None, "peak_mm_24h": None, "peak_window_end": None,
                                  "ifs": [], "ens_median": [], "ens_p90": [], "ens_members_reaching_any": None})
    _limit_current_rainfall(live, "ifs")
    _current_ensemble_counts(live)
    for s in live["sites"]:
        s["short"] = SHORT_NAMES.get(s["site_id"], s["site_name"])
        s["peak_window_end_ms"] = _ms(s["peak_window_end"])
        for key in ("ifs", "ens_median", "ens_p90"):
            s[key] = [[_ms(t), v] for t, v in s[key]]
        if s["event"]:
            s["event"]["window_start_ms"], s["event"]["spell_end_ms"] = _ms(s["event"]["window_start"]), _ms(s["event"]["spell_end"])
    live["latest_run_available_ms"] = _ms(live["latest_run_available"])
    live["generated_ms"] = _ms(live["generated_at"])
    return live


def build_gfs() -> dict | None:
    """Load separately archived GFS guidance without adding it to IFS event scores."""
    path = DATA_DIR / "gfs" / "status.json"
    if not path.exists():
        return None
    snapshot = json.loads(path.read_text(encoding="utf-8"))
    _limit_current_rainfall(snapshot, "rain")
    snapshot["run_ms"] = _ms(snapshot["run_time"])
    snapshot["generated_ms"] = _ms(snapshot["generated_at"])
    for site in snapshot["sites"]:
        site["short"] = SHORT_NAMES.get(site["site_id"], site["site_name"])
        site["peak_window_end_ms"] = _ms(site["peak_window_end"])
        for key in ("rain", "wind", "gust"):
            site[key] = [[_ms(t), value] for t, value in site[key]]
    return snapshot


def _water_distance(feature: dict, lat: float, lon: float) -> float:
    """Squared degree distance from the site to the nearest vertex of a water feature (for ordering only)."""
    return min((c[1] - lat) ** 2 + ((c[0] - lon) * math.cos(math.radians(lat))) ** 2 for c in feature["coords"])


def _units_frame(model: str, run: str) -> pd.DataFrame | None:
    path = FORECAST_UNITS_DIR / f"model={model}" / f"run={run}.parquet"
    return pd.read_parquet(path) if path.exists() else None


def _daily_rain(acc: pd.DataFrame) -> pd.DataFrame:
    """24-hour totals ending at 00 UTC (05:30 IST) per site and member."""
    w = forecast_rolling_24h(acc)
    return w[w["window_end"].dt.hour == 0]


def _daily_gust(frame: pd.DataFrame | None, name: str, member: int | None = 0) -> dict:
    """{(site, day_end): (max m/s, hours covered)} for one wind field; gust periods are explicit."""
    if frame is None:
        return {}
    f = frame[frame["short_name"] == name]
    if member is not None:
        f = f[f["member"] == member]
    f = f.assign(end=f["valid_time"], hours=(f["end_step"] - f["start_step"]).clip(lower=0))
    f = f.assign(day_end=f["end"].dt.ceil("D"))
    agg = f.groupby(["site_id", "day_end"]).agg(v=("value", "max"), h=("hours", "sum"), n=("value", "size"))
    return {k: (round(float(r.v), 1), int(r.h), int(r.n)) for k, r in agg.iterrows()}


def build_today(run: str, threshold: float) -> dict | None:
    """Current forecast for every active unit, ranked, with day-by-day evidence and community maps.

    Uses the run's IFS main forecast and ensemble (rain), IFS main-forecast gust, and the GFS/GEFS
    India extracts when present. Returns None when the IFS run is not on disk.
    """
    oper, ens = _units_frame("ifs_oper", run), _units_frame("ifs_ens", run)
    if oper is None or ens is None:
        return None
    units = load_units()
    published = pd.to_datetime(oper["source_last_modified"].dropna(), utc=True, format="mixed")
    run_time = pd.Timestamp(oper["run_time"].iloc[0])
    available = published.max() if len(published) else run_time + pd.Timedelta(hours=8)
    ranked = assess(oper, ens, available, [u.site_id for u in units], threshold)
    gfs, gefs = _units_frame("gfs", run), _units_frame("gefs", run)
    noaa = {}
    for name, frame in (("gfs", gfs), ("gefs", gefs)):
        if frame is not None:
            tp = frame[frame["short_name"] == "tp"]
            noaa[name] = _daily_rain(accumulation_from_messages(tp))
    # CHG-1015 renamed the IFS surface table; runs fetched before it keep the old name.
    sfc = _units_frame("ifs_oper_sfc", run)
    gust_ifs = _daily_gust(sfc if sfc is not None else _units_frame("ifs_oper_wind", run), "10fg")
    gust_gfs = _daily_gust(gfs, "gust")
    by_id = {u.site_id: u for u in units}
    sites = []
    for p in ranked:
        u = by_id[p.site_id]
        days = []
        for d in p.days:
            end = d["end"]
            row = {"s": _ms(d["start"]), "e": _ms(end), "main": _num(d["main_mm"]), "wet": _num(d["wet_end_mm"]),
                   "m": d["members"], "n": d["assessed"]}
            if "gfs" in noaa:
                g = noaa["gfs"][(noaa["gfs"]["site_id"] == p.site_id) & (noaa["gfs"]["window_end"] == end)]
                row["gfs"] = _num(g["rain_mm_24h"].iloc[0]) if len(g) else None
            if "gefs" in noaa:
                g = noaa["gefs"][(noaa["gefs"]["site_id"] == p.site_id) & (noaa["gefs"]["window_end"] == end)]
                row["gefs_m"], row["gefs_n"] = int((g["rain_mm_24h"] >= threshold).sum()), int(g["member"].nunique())
            gi, gg = gust_ifs.get((p.site_id, end)), gust_gfs.get((p.site_id, end))
            row["gust_ifs"], row["gust_ifs_h"] = (gi[0], gi[1]) if gi else (None, 0)
            row["gust_gfs"] = gg[0] if gg else None
            days.append(row)
        sites.append({"id": p.site_id, "short": u.label, "name": u.site_name, "state": u.state, "type": u.unit_type,
                      "lat": u.latitude, "lon": u.longitude, "tier": p.tier, "reason": p.reason, "rank": p.rank,
                      "mr": p.members_reaching, "ma": p.members_assessed, "sm": p.screen_members,
                      "ws": _ms(p.window_start), "peak": p.peak_main_mm, "days": days,
                      "arcgis": ARCGIS_COMMUNITY_APP if p.site_id in ARCGIS_COMMUNITY_SITES else None})
    community = {}
    for s in sites:  # every site with prepared community data (community.py), whatever its priority today
        path = COMMUNITY_DIR / s["id"] / "community.json"
        if path.exists():
            doc = json.loads(path.read_text(encoding="utf-8"))
            community[s["id"]] = {k: doc[k] for k in ("radii_km", "population", "facilities", "counts", "generated_utc")}
            rank = {"city": 0, "town": 0, "village": 1, "suburb": 2, "hamlet": 2, "neighbourhood": 3, "locality": 3}
            places = sorted(doc.get("settlements", []), key=lambda x: (rank.get(x["place"], 4), x["dist_km"]))
            community[s["id"]]["settlements"] = places[:COMMUNITY_MAX_PLACES]
            community[s["id"]]["shading"] = doc.get("shading")
            community[s["id"]]["water"] = sorted(doc["water"], key=lambda w: _water_distance(w, s["lat"], s["lon"]))[:COMMUNITY_MAX_WATER]
            community[s["id"]]["notes"] = doc["provenance"]["notes"]
    counts = {t: sum(s["tier"] == t for s in sites) for t in ("prepare", "headsup", "watch", "clear")}
    return {"run_ms": _ms(run_time), "available_ms": _ms(available),
            "next_update_ms": _ms(available + pd.Timedelta(hours=UPDATE_INTERVAL_H)),
            "threshold": threshold, "watch_fraction": WATCH_MIN_FRACTION, "counts": counts, "sites": sites,
            "community": community, "outline": json.loads(OUTLINE.read_text()) if OUTLINE.exists() else [],
            "has": {"gfs": gfs is not None, "gefs": gefs is not None, "gust_ifs": bool(gust_ifs)}}


def _latest_units_run() -> str | None:
    runs = sorted(p.stem.split("=")[1] for p in (FORECAST_UNITS_DIR / "model=ifs_oper").glob("run=*.parquet"))
    return runs[-1] if runs else None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--min-members", type=int, default=OPERATING_MIN_MEMBERS, help="screening level the page opens on")
    parser.add_argument("--today-run", default=None, help="current forecast run YYYYMMDDHH (default: latest in forecast_units)")
    args = parser.parse_args(argv)
    today_run = args.today_run or _latest_units_run()
    summary = json.loads((REPLAY_DIR / "summary.json").read_text(encoding="utf-8"))
    threshold, levels, sources = summary["threshold_mm_24h"], summary["min_members_levels"], summary["obs_sources"]
    if args.min_members not in levels:
        parser.error(f"level {args.min_members} was not replayed; available: {levels}")
    sites = load_sites()
    site_ids = [s.site_id for s in sites]
    site_names = {s.site_id: s.site_name for s in sites}
    releases, steps, index = build_releases(site_ids)
    obs, source_meta = build_observed(sources, site_ids, site_names)
    spells = {s: _read(f"observed_spells_{s}") for s in sources}
    cases = build_cases(_read(f"events_m{levels[0]}"), _read(f"history_m{levels[0]}"), spells, index["available_time"].max())
    comparison = _read("screening_comparison")
    comparison = comparison[comparison["stage"] == "preparation"].drop(columns=["stage"])
    data = _clean({
        "generated_ms": _ms(datetime.now(timezone.utc)), "threshold": threshold, "default_level": args.min_members,
        "levels": levels, "ens_total": 51,
        "sites": [{"id": s.site_id, "short": SHORT_NAMES.get(s.site_id, s.site_name), "name": s.site_name, "state": s.state} for s in sites],
        "steps": steps, "releases": releases, "sources": source_meta, "obs": obs, "cases": cases,
        "levels_data": {str(lv): build_level(lv, index, site_names, sources, threshold, write_outbox=lv == args.min_members)
                        for lv in levels},
        "comparison": comparison.to_dict("records"),
        "coverage": {"runs": summary["runs"], "ensemble_runs": summary["ensemble_runs"],
                     "forecast_sites": sorted({s for r in releases for s, v in r["curves"].items()
                                               if any(x is not None for x in v)}),
                     "without_ensemble": summary["forecast_cycles_without_ensemble"],
                     "first_run_ms": _ms(pd.Timestamp(summary["first_run"])), "last_run_ms": _ms(pd.Timestamp(summary["last_run"])),
                     "last_release_ms": _ms(index["available_time"].max())},
        "today": build_today(today_run, threshold) if today_run else None,
    })
    html = TEMPLATE.read_text(encoding="utf-8")
    html = html.replace("/*LEAFLET_CSS*/", (VENDOR / "leaflet.css").read_text(encoding="utf-8"))
    html = html.replace("/*LEAFLET_JS*/", (VENDOR / "leaflet.js").read_text(encoding="utf-8").replace("</", "<\\/"))
    html = html.replace("/*DATA*/", json.dumps(data, separators=(",", ":")).replace("</", "<\\/"))
    SITE_DIR.mkdir(parents=True, exist_ok=True)
    out = SITE_DIR / "index.html"
    out.write_text(html, encoding="utf-8")
    n_mail = len(data["levels_data"][str(args.min_members)]["emails"])
    today = data["today"]
    print(f"Wrote {out} ({len(html) // 1024} KB): {len(releases)} forecast updates, {len(cases)} cases, "
          f"{len(sources)} observed sources, {n_mail} drill emails at level {args.min_members}; "
          + (f"today: run {today_run}, {len(today['sites'])} units {today['counts']}, community maps {sorted(today['community'])}"
             if today else "today: no current forecast on disk"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
