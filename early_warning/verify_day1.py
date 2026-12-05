"""Private day-1 forecast check: rain against IMD real-time rainfall, weather against airport reports (CHG-1036).

For the operator only (``config.OPERATOR_EMAIL``); never sent to site managers. Run daily at about
21:00 IST (a scheduled notebook task, ``MODE = "verify"``). It finds every bulletin whose day 1 has
ended and whose IMD rainfall is published but not yet checked, checks it, and emails one report per
forecast day.

Forecast checked
    The day-1 forecast of the bulletin issued on day D (the 12 UTC run of D-1), recomputed from the
    forecast tables kept in ``<EWS_DATA_DIR>/forecast_units`` with the bulletin's own code, so the
    numbers are those that went out.

Rain: IMD real-time gridded rainfall (gauge-based, 0.25 deg, IMD Pune)
    The file for date F holds the 24 h ending 08:30 IST on F. Day D is checked against the file for
    D+1 (08:30 D to 08:30 D+1 IST), and the forecast is re-totalled over that same window from the
    81 members (03 to 03 UTC), so the two are like for like. The site's own 0.25 deg cell is used
    (nearest grid point); -999 = missing. IMD calls this product real-time and preliminary; values
    can change slightly in its later quality-controlled release.
    Verdicts on a rain day (observed >= 2.5 mm, the IMD rainy-day threshold): forecast "likely"
    (>= 50 %) and rain -> hit; "dry" (< 20 %) and rain -> missed rain; "likely" and no rain -> false
    alarm; "dry" and no rain -> correct dry; "possible" (20-49 %) is reported, not scored.

Weather: airport reports (METAR, aviationweather.gov), nearest airport within 50 km
    Over the forecast day (05:30-05:30 IST = 00-24 UTC): max and min of the reported temperatures
    (whole degrees, sampled every 30-60 min, so the true extremes can be slightly higher/lower), mean
    relative humidity (from temperature and dew point), mean wind and highest gust (knots to km/h),
    and the daytime sky (03-12 UTC reports; cloud amount FEW 1.5, SCT 3.5, BKN 6, OVC 8, clear 0
    oktas, mean as % of the sky; same 30 % / 70 % classes as the bulletin icons). A site with no
    airport within 50 km gets the rain check only.

State: ``<EWS_DATA_DIR>/verify/checked.json`` (days reported) and ``verify/results.csv`` (one row per
site and day, for the 7- and 30-day scorecard). Raw IMD files under ``obs/imd_rt/``.

Examples:
    python -m early_warning.verify_day1                      # what would be checked, nothing sent
    python -m early_warning.verify_day1 --day 2026-11-26     # build one report and print the summary
    python -m early_warning.verify_day1 --apply              # check and email everything due
"""
from __future__ import annotations

import argparse
import html
import json
import math
import time
import sys
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path

import numpy as np
import pandas as pd
import requests

from .config import DATA_DIR, FORECAST_UNITS_DIR, OPERATOR_EMAIL

IST = "Asia/Kolkata"
VERIFY_DIR = DATA_DIR / "verify"
IMD_DIR = DATA_DIR / "obs" / "imd_rt"
IMD_URL = "https://imdpune.gov.in/cmpg/Realtimedata/Rainfall/rain.php"
IMD_SHAPE, IMD_LAT0, IMD_LON0, IMD_STEP = (129, 135), 6.5, 66.5, 0.25
AWC = "https://aviationweather.gov/api/data"
UA = {"User-Agent": "irt-forecast-verification/0.1"}
AIRPORT_MAX_KM = 50.0
RAIN_DAY_MM = 2.5
#: Amount flag (2026-11-28, after Bargur 27 Nov: forecast 2-5 mm, IMD 21.8 mm): observed at least this
#: much AND above the members' 90th percentile -> "more than forecast", whatever the rain-day verdict.
AMOUNT_FLAG_MM = 10.0
OKTAS = {"FEW": 1.5, "SCT": 3.5, "BKN": 6.0, "OVC": 8.0, "OVX": 8.0, "VV": 8.0,
         "SKC": 0.0, "CLR": 0.0, "NSC": 0.0, "NCD": 0.0, "CAVOK": 0.0}
KT_TO_KMH = 1.852
DAYTIME_UTC = range(3, 13)


# ---------------------------------------------------------------- IMD rainfall
#: CHG-1059: attempts and pauses (s) for the IMD request; a DNS or connection failure on 1 Dec 2026
#: (21:01 IST) stopped the whole check. After the last attempt the day stays due for the next evening.
IMD_ATTEMPTS, IMD_PAUSE_S = 3, (30, 120)


def imd_grid(file_date: pd.Timestamp, cache: Path = IMD_DIR, fetch=None, sleep=time.sleep) -> np.ndarray | None:
    """IMD real-time rainfall grid (mm) for the 24 h ending 08:30 IST on ``file_date``; None if not
    published or not reachable (network errors are retried IMD_ATTEMPTS times, then treated as "not yet")."""
    path = cache / f"{file_date:%Y%m%d}.bin"
    if not path.exists():
        fetch = fetch or (lambda d: requests.post(IMD_URL, data={"rain": d}, headers=UA, timeout=120).content)
        blob = None
        for attempt in range(IMD_ATTEMPTS):
            try:
                blob = fetch(f"{file_date:%d%m%Y}")
                break
            except requests.RequestException as exc:
                print(f"IMD request for {file_date:%Y-%m-%d} failed (attempt {attempt + 1}/{IMD_ATTEMPTS}): {exc}")
                if attempt + 1 < IMD_ATTEMPTS:
                    sleep(IMD_PAUSE_S[min(attempt, len(IMD_PAUSE_S) - 1)])
        if blob is None or len(blob) != IMD_SHAPE[0] * IMD_SHAPE[1] * 4:
            return None
        cache.mkdir(parents=True, exist_ok=True)
        path.write_bytes(blob)
    g = np.frombuffer(path.read_bytes(), dtype="<f4").reshape(IMD_SHAPE).astype(float)
    g[g < -1] = np.nan
    return g


def imd_at(grid: np.ndarray, lat: float, lon: float) -> float:
    i, j = round((lat - IMD_LAT0) / IMD_STEP), round((lon - IMD_LON0) / IMD_STEP)
    if not (0 <= i < IMD_SHAPE[0] and 0 <= j < IMD_SHAPE[1]):
        return float("nan")
    return float(grid[i, j])


# ---------------------------------------------------------------- airports
def km(a: float, b: float, c: float, d: float) -> float:
    p = math.pi / 180
    return 6371 * 2 * math.asin(math.sqrt(math.sin((c - a) * p / 2) ** 2
                                          + math.cos(a * p) * math.cos(c * p) * math.sin((d - b) * p / 2) ** 2))


def airports(get=None) -> list[dict]:
    get = get or (lambda: requests.get(f"{AWC}/stationinfo", params={"bbox": "6,68,37,98", "format": "json"},
                                       headers=UA, timeout=60).json())
    try:  # CHG-1059: without the station list the check still runs, rain only
        stations = get() or []
    except Exception as exc:
        print(f"airport list unavailable ({exc}); weather columns left out")
        return []
    return [s for s in stations if s.get("country") == "IN" and str(s.get("icaoId", "")).startswith("V")]


def pair_airports(units, stations: list[dict], reporting: set[str] | None = None) -> dict[str, tuple[str, str, float]]:
    """site_id -> (ICAO, airport name, km) for the nearest (reporting) airport within 50 km."""
    out = {}
    pool = [s for s in stations if reporting is None or s["icaoId"] in reporting]
    for u in units:
        if not pool:
            break
        best = min(pool, key=lambda s: km(u.latitude, u.longitude, s["lat"], s["lon"]))
        d = km(u.latitude, u.longitude, best["lat"], best["lon"])
        if d <= AIRPORT_MAX_KM:
            out[u.site_id] = (best["icaoId"], best["site"], round(d))
    return out


def metars(icao: str, hours: int, get=None) -> list[dict]:
    get = get or (lambda: requests.get(f"{AWC}/metar", params={"ids": icao, "hours": hours, "format": "json"},
                                       headers=UA, timeout=60).json())
    try:
        return get() or []
    except Exception:
        return []


def _rh(t: float, td: float) -> float:
    es = lambda x: 6.112 * math.exp(17.62 * x / (243.12 + x))  # noqa: E731  Magnus, hPa
    return 100 * es(td) / es(t)


def _obs_time(o: dict) -> pd.Timestamp | None:
    """Observation time (UTC) of a METAR JSON record: ``obsTime`` (epoch s) or ``reportTime`` (ISO)."""
    if isinstance(o.get("obsTime"), (int, float)):
        return pd.Timestamp(int(o["obsTime"]), unit="s", tz="UTC")
    if o.get("reportTime"):
        t = pd.Timestamp(o["reportTime"])
        return t.tz_localize("UTC") if t.tzinfo is None else t.tz_convert("UTC")
    return None


def metar_day(reports: list[dict], day_start: pd.Timestamp) -> dict:
    """Observed weather over [day_start, +24 h) UTC from METAR JSON records."""
    day_end = day_start + pd.Timedelta(days=1)
    rows = []
    for o in reports:
        t = _obs_time(o)
        if t is None:
            continue
        if day_start <= t < day_end:
            rows.append((t, o))
    if not rows:
        return {"metar_n": 0}
    temps = [o["temp"] for _t, o in rows if o.get("temp") is not None]
    rhs = [_rh(o["temp"], o["dewp"]) for _t, o in rows if o.get("temp") is not None and o.get("dewp") is not None]
    wind = [o["wspd"] * KT_TO_KMH for _t, o in rows if isinstance(o.get("wspd"), (int, float))]
    gusts = [o["wgst"] * KT_TO_KMH for _t, o in rows if isinstance(o.get("wgst"), (int, float))]
    sky = []
    for t, o in rows:
        if t.hour not in DAYTIME_UTC:
            continue
        covers = [OKTAS.get(c.get("cover"), np.nan) for c in (o.get("clouds") or [])]
        if not covers and str(o.get("cover", "")).upper() in OKTAS:
            covers = [OKTAS[str(o["cover"]).upper()]]
        if covers or "CAVOK" in str(o.get("rawOb", "")):
            sky.append(max([0.0] + [c for c in covers if c == c]) / 8 * 100)
    return {"metar_n": len(rows), "obs_tmax": max(temps) if temps else np.nan, "obs_tmin": min(temps) if temps else np.nan,
            "obs_rh": float(np.mean(rhs)) if rhs else np.nan, "obs_wind": float(np.mean(wind)) if wind else np.nan,
            "obs_gust": max(gusts) if gusts else np.nan, "obs_cloud": float(np.mean(sky)) if sky else np.nan}


# ---------------------------------------------------------------- forecast
def issued_run(day: pd.Timestamp) -> str:
    """The run whose bulletin (issued early on ``day`` IST) has ``day`` as day 1: 12 UTC of the day before."""
    return f"{(day - pd.Timedelta(days=1)):%Y%m%d}12"


def window_rain(tables: dict, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame:
    """Per site: members' rain over [start, end) (24 h) -> chance >= 2.5 mm and 25th-75th percentile."""
    from .bulletin import daily_rain_members  # noqa: F401  (keeps the same member set as the bulletin)
    from .rainfall import accumulation_from_messages, forecast_rolling_24h

    parts = []
    if tables.get("ifs_ens") is not None:
        parts.append(forecast_rolling_24h(tables["ifs_ens"]))
    g = tables.get("gefs")
    if g is not None and len(g):
        tp = g[g["short_name"] == "tp"]
        if len(tp):
            parts.append(forecast_rolling_24h(accumulation_from_messages(tp)))
    if not parts:
        return pd.DataFrame(columns=["site_id", "fc_win_chance", "fc_win_low", "fc_win_high", "fc_win_p90",
                                     "fc_win_max", "fc_win_members"])
    m = pd.concat(parts, ignore_index=True)
    m = m[m["window_end"] == end]
    q = m.groupby("site_id")["rain_mm_24h"]
    return pd.DataFrame({"fc_win_chance": q.agg(lambda x: float((x >= RAIN_DAY_MM).mean())),
                         "fc_win_low": q.quantile(0.25), "fc_win_high": q.quantile(0.75),
                         "fc_win_p90": q.quantile(0.9), "fc_win_max": q.max(),
                         "fc_win_members": q.size()}).reset_index()


def rain_verdict(chance: float, observed: float) -> str:
    if observed != observed:
        return "no observation"
    rained = observed >= RAIN_DAY_MM
    if chance >= 0.5:
        return "hit" if rained else "false alarm"
    if chance < 0.2:
        return "missed rain" if rained else "correct dry"
    return "possible, rained" if rained else "possible, stayed dry"


def amount_flag(observed: float, p90: float, high: float) -> str:
    """ "N× more than forecast" when observed >= 10 mm and above the 90th percentile, else ""."""
    if observed != observed or p90 != p90 or observed < AMOUNT_FLAG_MM or observed <= p90:
        return ""
    ref = high if high == high and high >= 0.5 else max(p90, 0.5)
    return f"{observed / ref:.0f}× more than forecast"


def check_day(day: pd.Timestamp, units, units_dir: Path = FORECAST_UNITS_DIR, imd=None, metar_get=None,
              stations=None) -> pd.DataFrame | None:
    """One row per site for the bulletin whose day 1 is ``day`` (date, IST); None until IMD is published."""
    from .bulletin import bulletin_days, load_run
    from .bulletin_html import sky_class

    day = pd.Timestamp(day).normalize()
    grid = (imd or imd_grid)(day + pd.Timedelta(days=1))
    if grid is None:
        return None
    run = issued_run(day)
    tables = load_run(run, units_dir)
    days = bulletin_days(tables, units)
    if days.empty:
        return pd.DataFrame()
    d1 = days[days["day_no"] == 1].set_index("site_id")
    win_start = pd.Timestamp(f"{day:%Y-%m-%d}T03:00Z")
    win = window_rain(tables, win_start, win_start + pd.Timedelta(days=1)).set_index("site_id")
    from .bulletin import possible_rain  # CHG-1037: NMEP "up to N mm possible" over IMD's window
    pos = possible_rain(tables.get("ifs_ens_nb"), windows_end_hour=3)
    pos = pos[pos["day_end"] == win_start + pd.Timedelta(days=1)].set_index("site_id")["rain_possible_mm"]
    stations = airports() if stations is None else stations
    hours = min(360, int((pd.Timestamp.now(tz="UTC") - win_start).total_seconds() // 3600) + 30)
    cache: dict[str, list] = {}
    day0 = pd.Timestamp(f"{day:%Y-%m-%d}T00:00Z")

    def reports(icao: str) -> list:
        if icao not in cache:
            cache[icao] = metars(icao, hours, get=(lambda i=icao: metar_get(i, hours)) if metar_get else None)
        return cache[icao]

    def nearest_reporting(u) -> tuple[str, str, float] | None:
        """Nearest airport within 50 km with reports during the day (some airports never report)."""
        near = sorted(((km(u.latitude, u.longitude, s["lat"], s["lon"]), s) for s in stations), key=lambda x: x[0])
        for dist, st in near:
            if dist > AIRPORT_MAX_KM:
                return None
            if metar_day(reports(st["icaoId"]), day0).get("metar_n", 0) > 0:
                return st["icaoId"], st["site"], round(dist)
        return None
    rows = []
    for u in units:
        if u.site_id not in d1.index:
            continue
        f = d1.loc[u.site_id]
        r = {"day": f"{day:%Y-%m-%d}", "run": run, "site_id": u.site_id, "site": u.label, "state": u.state,
             "fc_chance": f.rain_chance, "fc_low": f.rain_low_mm, "fc_high": f.rain_high_mm, "fc_tmax": f.tmax_c,
             "fc_tmin": f.tmin_c, "fc_rh": f.rh_mean_pct, "fc_wind": f.wind_kmh, "fc_gust": f.gust_kmh,
             "fc_cloud": f.cloud_pct, "fc_sky": sky_class(f.cloud_pct)}
        if u.site_id in win.index:
            r.update(win.loc[u.site_id].to_dict())
        r["fc_win_possible"] = float(pos.get(u.site_id, np.nan))
        r["obs_rain"] = imd_at(grid, u.latitude, u.longitude)
        r["rain_verdict"] = rain_verdict(r.get("fc_win_chance", f.rain_chance), r["obs_rain"])
        r["amount_flag"] = amount_flag(r["obs_rain"], r.get("fc_win_p90", np.nan), r.get("fc_win_high", np.nan))
        pair = nearest_reporting(u)
        if pair:
            icao, name, dist = pair
            r.update({"airport": f"{name} ({icao}, {dist} km)"}, **metar_day(reports(icao), day0))
            r["obs_sky"] = sky_class(r.get("obs_cloud"))
        rows.append(r)
    return pd.DataFrame(rows)


# ---------------------------------------------------------------- report
def _f(v, fmt="{:.0f}", dash="—") -> str:
    return fmt.format(v) if v is not None and v == v else dash


def _err(fc, ob, unit: str, warn: float) -> str:
    if fc is None or ob is None or fc != fc or ob != ob:
        return "—"
    e = fc - ob
    colour = "#a5281f" if abs(e) > warn else "#30251c"
    return f'<span style="color:{colour}">{e:+.0f}{unit}</span>'


VERDICT_STYLE = {"hit": ("✅ hit", "#1e6b2a"), "correct dry": ("✅ correct dry", "#1e6b2a"),
                 "false alarm": ("⚠️ false alarm", "#7a5000"), "missed rain": ("❌ missed rain", "#a5281f"),
                 "possible, rained": ("◐ possible, rained", "#514136"), "possible, stayed dry": ("◐ possible, dry", "#514136"),
                 "no observation": ("— no IMD value", "#695748")}


def scorecard(history: pd.DataFrame, end_day: pd.Timestamp, days: int) -> dict:
    h = history[(pd.to_datetime(history["day"]) > end_day - pd.Timedelta(days=days)) &
                (pd.to_datetime(history["day"]) <= end_day)]
    v = h["rain_verdict"].value_counts()
    rain_days = int(v.get("hit", 0) + v.get("missed rain", 0) + v.get("possible, rained", 0))
    scored = int(v.get("hit", 0) + v.get("missed rain", 0) + v.get("false alarm", 0) + v.get("correct dry", 0))
    under = int((h["amount_flag"].fillna("").astype(str) != "").sum()) if "amount_flag" in h else 0
    big = h[h["obs_rain"] >= AMOUNT_FLAG_MM] if "obs_rain" in h else h.iloc[0:0]
    poss_ok = (big["fc_win_possible"] >= AMOUNT_FLAG_MM) if "fc_win_possible" in big else pd.Series(dtype=bool)
    return {"site_days": len(h), "rain_days": rain_days, "under": under,
            "big": int(poss_ok.notna().sum() if len(poss_ok) else 0), "big_warned": int(poss_ok.sum()) if len(poss_ok) else 0, "hits": int(v.get("hit", 0)), "missed": int(v.get("missed rain", 0)),
            "false_alarms": int(v.get("false alarm", 0)),
            "correct": int(v.get("hit", 0) + v.get("correct dry", 0)), "scored": scored,
            "tmax_mae": float((h["fc_tmax"] - h["obs_tmax"]).abs().mean()) if "obs_tmax" in h else float("nan"),
            "tmin_mae": float((h["fc_tmin"] - h["obs_tmin"]).abs().mean()) if "obs_tmin" in h else float("nan")}


def report_html(day: pd.Timestamp, res: pd.DataFrame, history: pd.DataFrame) -> tuple[str, str]:
    """(subject, HTML) of the private day-1 check."""
    from .bulletin_html import BLUE, FONT, HEAD, INK, MUTED, RULE, STRIPE

    issued = f"{day:%a %d %b}"
    n_flag = int((res.get("amount_flag", pd.Series(dtype=str)).fillna("").astype(str) != "").sum())
    subject = (f"Forecast check: {issued} (day 1), {int((res['rain_verdict'].isin(['hit', 'correct dry'])).sum())}/"
               f"{int(res['rain_verdict'].isin(['hit', 'correct dry', 'false alarm', 'missed rain']).sum())} rain calls right"
               + (f", ⚠️ {n_flag} much wetter than forecast" if n_flag else ""))
    th = lambda t: f'<th align="left" bgcolor="{HEAD}" style="padding:6px 5px;{FONT};font-size:12px;color:#514136">{t}</th>'  # noqa: E731
    td = f'padding:6px 5px;border-bottom:1px solid {RULE};{FONT};font-size:12.5px;color:{INK};vertical-align:top'
    order = {"missed rain": 0, "false alarm": 1, "hit": 2, "possible, rained": 3, "possible, stayed dry": 4,
             "correct dry": 5, "no observation": 6}
    flagged = res.get("amount_flag", pd.Series("", index=res.index)).fillna("").astype(str) != ""
    res = res.assign(_o=res["rain_verdict"].map(order), _f=~flagged).sort_values(["_f", "_o", "site"])
    rows = []
    for i, r in enumerate(res.itertuples()):
        label, colour = VERDICT_STYLE.get(r.rain_verdict, (r.rain_verdict, INK))
        fc_rain = (f"{_f(getattr(r, 'fc_win_chance', np.nan) * 100)}%, "
                   f"{_f(getattr(r, 'fc_win_low', np.nan))}–{_f(getattr(r, 'fc_win_high', np.nan))} mm"
                   f'<br><span style="color:{MUTED};font-size:11px">up to {_f(getattr(r, "fc_win_possible", np.nan))} mm '
                   f'(NMEP 25 km) · wettest {_f(getattr(r, "fc_win_max", np.nan))} mm</span>')
        flag = getattr(r, "amount_flag", "")
        flag = (f'<br><span style="color:#a5281f;font-weight:bold">⚠️ {html.escape(flag)}</span>'
                if isinstance(flag, str) and flag else "")
        has_air = isinstance(getattr(r, "airport", None), str)
        temp = (f"{_f(r.fc_tmax)}/{_f(r.fc_tmin)} vs {_f(r.obs_tmax)}/{_f(r.obs_tmin)} "
                f"({_err(r.fc_tmax, r.obs_tmax, '°', 3)}, {_err(r.fc_tmin, r.obs_tmin, '°', 3)})") if has_air else "—"
        rh = f"{_f(r.fc_rh)} vs {_f(r.obs_rh)}% ({_err(r.fc_rh, r.obs_rh, '', 15)})" if has_air else "—"
        wind = f"{_f(r.fc_wind)} vs {_f(r.obs_wind)} ({_err(r.fc_wind, r.obs_wind, '', 8)})" if has_air else "—"
        fs = r.fc_sky if isinstance(r.fc_sky, str) else None
        os_ = getattr(r, "obs_sky", None)
        os_ = os_ if isinstance(os_, str) else None
        sky = (f"{fs or '—'} vs {os_ or '—'}" + (" ✅" if fs and fs == os_ else " ✗" if fs and os_ else "")) if has_air else "—"
        bg = "#ffffff" if i % 2 == 0 else STRIPE
        rows.append(f'<tr bgcolor="{bg}"><td style="{td}"><b>{html.escape(r.site)}</b><br>'
                    f'<span style="color:{MUTED};font-size:11px">{html.escape(r.airport if has_air else "no reporting airport within 50 km")}</span></td>'
                    f'<td style="{td}">{fc_rain}</td><td style="{td}"><b>{_f(r.obs_rain, "{:.1f}")} mm</b></td>'
                    f'<td style="{td};color:{colour};white-space:nowrap"><b>{label}</b>{flag}</td>'
                    f'<td style="{td}">{temp}</td><td style="{td}">{rh}</td><td style="{td}">{wind}</td><td style="{td}">{sky}</td></tr>')
    s7, s30 = scorecard(history, day, 7), scorecard(history, day, 30)

    def card(s, n):
        return (f"<b>Last {n} days</b> ({s['site_days']} site-days): rain calls right {s['correct']}/{s['scored']}; "
                f"rain days caught {s['hits']}, missed {s['missed']}; false alarms {s['false_alarms']}; "
                f"much more rain than forecast {s['under']}; "
                f"10 mm+ days with 'up to 10 mm+ possible' {s['big_warned']}/{s['big']}; "
                f"temperature error (mean, absolute) max {_f(s['tmax_mae'], '{:.1f}')}°, min {_f(s['tmin_mae'], '{:.1f}')}°.")
    page = (f'<div style="{FONT};color:{INK};max-width:980px">'
            f'<h1 style="font-size:20px;margin:0 0 4px">Day-1 forecast check: {html.escape(issued)}</h1>'
            f'<p style="margin:0 0 12px;color:{MUTED};font-size:13px">Bulletin issued {html.escape(issued)} ~02:15 IST '
            f'(ECMWF/NOAA run {res["run"].iloc[0]}). Private: for the operator only.</p>'
            f'<p style="margin:0 0 4px;font-size:13px">{card(s7, 7)}</p><p style="margin:0 0 14px;font-size:13px">{card(s30, 30)}</p>'
            f'<table cellpadding="0" cellspacing="0" style="border-collapse:collapse;width:100%"><tr>'
            + th("Site") + th("Forecast rain<br>08:30–08:30") + th("IMD rain") + th("Rain") + th("High/low °C<br>fc vs obs")
            + th("Humidity") + th("Wind km/h") + th("Sky (day)") + "</tr>" + "".join(rows) + "</table>"
            f'<p style="margin:14px 0 4px;font-size:11.5px;color:{MUTED};line-height:1.5">'
            "Rain: forecast re-totalled over IMD's window (08:30 IST on the day to 08:30 the next day) from the 81 ensemble "
            "members; observed = IMD real-time gridded rainfall (gauge-based, 0.25°) at the site's cell, preliminary. "
            "A rain day is 2.5 mm or more. Hit: forecast likely (50%+) and it rained; missed rain: forecast dry (under 20%) "
            "and it rained; false alarm: forecast likely and it stayed dry; possible (20–49%) is shown, not scored. "
            "⚠️ much more than forecast: observed 10 mm or more and above the wettest 10% of forecasts (times the "
            "forecast's likely high end). Flagged rows are listed first. "
            "Weather: nearest airport within 50 km (METAR), 05:30–05:30 IST; temperatures are whole degrees sampled every "
            "30–60 minutes, so true extremes can be slightly beyond them; sky from 08:30–17:30 IST cloud reports. "
            "Errors in red: over 3° (temperature), 15 points (humidity), 8 km/h (wind).</p></div>")
    return subject, page


# ---------------------------------------------------------------- driver
def due_days(today: pd.Timestamp, checked: set[str], back: int = 10) -> list[pd.Timestamp]:
    """Days whose IMD window has closed (08:30 IST the day after) and are not yet checked, oldest first."""
    out = []
    for k in range(back, 0, -1):
        d = (today - pd.Timedelta(days=k)).normalize()
        if f"{d:%Y-%m-%d}" not in checked:
            out.append(d)
    return out


def _state() -> tuple[set[str], pd.DataFrame]:
    VERIFY_DIR.mkdir(parents=True, exist_ok=True)
    p = VERIFY_DIR / "checked.json"
    checked = set(json.loads(p.read_text())) if p.exists() else set()
    r = VERIFY_DIR / "results.csv"
    return checked, (pd.read_csv(r, dtype={"run": str}) if r.exists() else pd.DataFrame())


def _save(checked: set[str], history: pd.DataFrame) -> None:
    (VERIFY_DIR / "checked.json").write_text(json.dumps(sorted(checked)))
    history.to_csv(VERIFY_DIR / "results.csv", index=False)


def _check_and_send(d: pd.Timestamp, units, stations, checked: set, history: pd.DataFrame, args):
    """Check one day and email its report; returns the updated (checked, history), or None when
    nothing changed (IMD not yet published, a local preview, no recipient)."""
    res = check_day(d, units, stations=stations)
    if res is None:
        print(f"{d:%Y-%m-%d}: IMD rainfall not yet published or not reachable; will try again")
        return None
    if res.empty:
        print(f"{d:%Y-%m-%d}: no forecast for this day")
        checked = checked | {f"{d:%Y-%m-%d}"}
        _save(checked, history)
        return checked, history
    hist = pd.concat([history[history.get("day", pd.Series(dtype=str)) != f"{d:%Y-%m-%d}"] if len(history) else history, res],
                     ignore_index=True)
    subject, page = report_html(d, res, hist)
    print(f"{d:%Y-%m-%d}: {subject}")
    if args.day and not args.apply:
        out = VERIFY_DIR / f"report_{d:%Y%m%d}.html"
        out.write_text(page, encoding="utf-8")
        print(f"  written {out}")
        return None
    if not args.to:
        print("  no recipient (EWS_OPERATOR_EMAIL unset); not sent")
        return None
    from .mailer import address, default_sender

    msg = EmailMessage()
    msg["Subject"] = subject
    msg.set_content("This report needs an HTML-capable mail client.")
    msg.add_alternative(page, subtype="html")
    default_sender().send(address(msg, [args.to]))
    checked = checked | {f"{d:%Y-%m-%d}"}
    _save(checked, hist)
    print(f"  sent to {args.to}")
    return checked, hist


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="check and email every day that is due")
    parser.add_argument("--day", help="build the report for one day (YYYY-MM-DD, IST) and print it; nothing sent")
    parser.add_argument("--to", default=OPERATOR_EMAIL, help="recipient (default: the operator)")
    args = parser.parse_args(argv)
    from .sites import load_units

    units = load_units()
    checked, history = _state()
    today = pd.Timestamp.now(tz=IST).tz_localize(None).normalize()
    days = [pd.Timestamp(args.day)] if args.day else due_days(today, checked)
    days = [d for d in days if (FORECAST_UNITS_DIR / "model=ifs_oper_sfc" / f"run={issued_run(d)}.parquet").exists()]
    if not args.apply and not args.day:
        print(f"due (forecast on disk, not yet checked): {[f'{d:%Y-%m-%d}' for d in days] or 'none'}; nothing sent")
        return 0
    stations = airports()
    failed = []
    for d in days:
        try:  # CHG-1059: one day's error is reported and left due; the other days still go out
            sent = _check_and_send(d, units, stations, checked, history, args)
        except Exception as exc:
            print(f"{d:%Y-%m-%d}: check failed ({type(exc).__name__}: {exc}); left due for the next run")
            failed.append(f"{d:%Y-%m-%d}")
            continue
        if sent is not None:
            checked, history = sent
    if failed:
        print(f"days left due after errors: {failed}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
