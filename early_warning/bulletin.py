"""Daily ReEWS forecast bulletin for every site: 14 days of rain chance, weather and drying (CHG-1018a).

One bulletin per site and run, for the site manager's leachate management. It gives the forecast;
it makes no cover or open-to-sky recommendation (user ruling, 2026-11-25).

Content per day (days run 05:30 to 05:30 IST, i.e. 00 to 00 UTC; full days 1-14 only)
    * ``rain_chance``: share of ensemble members with at least ``RAIN_DAY_MM`` (2.5 mm, the IMD
      rainy-day threshold) in the day. Members: ECMWF ensemble (50) and GEFS (31). GEFS is used for
      rain only; its 2 m humidity and temperature were measured too dry / too warm at night over
      the northern plains (CHG-1022).
    * ``rain_low_mm``/``rain_high_mm``: 25th and 75th percentiles of the same members' daily totals.
    * ``rain_timing``: the 6-hour blocks (morning 05:30-11:30, afternoon 11:30-17:30, evening
      17:30-23:30, night 23:30-05:30 IST) in which at least ``TIMING_CHANCE`` of the ECMWF ensemble
      members give at least ``TIMING_MM`` mm. GEFS is not used for timing (its 0.5 degree files
      after 240 h and its 6-hour buckets differ from ECMWF's steps).
    * weather from the ECMWF main run only (:func:`early_warning.met_daily.bulletin_weather`):
      max/min temperature, mean humidity, mean wind and top gust (km/h) with the direction the
      wind comes from, and the drying class (Good / Fair / Poor from FAO-56 ET0, Poor when the
      rain chance is at least 50 %).
    Days 1-7 are shown in full; days 8-14 as an outlook (rain chance, likely rain, temperature).

Missing data
    A day is kept only when the ECMWF main run covers it fully (24 h of radiation) and at least one
    ensemble member has its rain total. ``members`` counts the members used; a missing model
    lowers it rather than failing the bulletin. A field without data shows "-".

Outputs (``--write``): ``<EWS_DATA_DIR>/outbox/<run>/<site_id>.eml``, one multipart email per site
(plain text and HTML), addressed to a placeholder until a private contact list exists; nothing is
sent. Without ``--write`` one site's text is printed.

Examples:
    python -m early_warning.bulletin --run 2026112412 --site GUM
    python -m early_warning.bulletin --run 2026112412 --write
"""
from __future__ import annotations

import argparse
import sys
from email.message import EmailMessage
from email.utils import formatdate
from pathlib import Path

import numpy as np
import pandas as pd

from .bulletin_html import images
from .config import DATA_DIR, FORECAST_UNITS_DIR, MAIL_REPLY_TO
from .categories import beaufort, heavy_rain_tier
from .met_daily import RAIN_DAY_MM, bulletin_weather, daily_weather
from .rainfall import accumulation_from_messages, forecast_rolling_24h
from .sites import Site, load_units

IST = "Asia/Kolkata"
OUTBOX_DIR = DATA_DIR / "outbox"
DAYS, FULL_DAYS = 14, 7
TIMING_MM, TIMING_CHANCE = 1.0, 0.5
LIKELY_CHANCE = 0.5
#: 6-hour block name by the UTC hour at which the block ends.
BLOCKS = {6: "morning", 12: "afternoon", 18: "evening", 0: "night"}
NO_ADDRESS = "manager-not-set@example.invalid"
SENDER = "IRT Forecasts <reews-not-configured@example.invalid>"
DAY_COLUMNS = ["site_id", "day_no", "outlook", "day_start", "day_end", "day_label", "members", "ifs_members",
               "gefs_members", "rain_chance", "rain_low_mm", "rain_high_mm", "rain_timing", "tmax_c", "tmin_c",
               "rh_mean_pct", "wind_kmh", "gust_kmh", "wind_from", "et0_mm", "drying",
               "week_low_mm", "week_high_mm", "wet_days", "cloud_pct", "rain_possible_mm",
               "wbgt_max_c", "wbgt_band", "wbgt_note", "heavy_tier", "heavy_class", "heavy_mm",
               "beaufort_force", "beaufort_name"]


# ---------------------------------------------------------------- rain
def daily_rain_members(ifs_ens: pd.DataFrame | None, gefs: pd.DataFrame | None) -> pd.DataFrame:
    """Daily (00-00 UTC) rain per site and member from the ECMWF ensemble and GEFS."""
    parts = []
    if ifs_ens is not None and len(ifs_ens):
        parts.append(forecast_rolling_24h(ifs_ens))
    if gefs is not None and len(gefs):
        tp = gefs[gefs["short_name"] == "tp"]
        if len(tp):
            parts.append(forecast_rolling_24h(accumulation_from_messages(tp)))
    if not parts:
        return pd.DataFrame(columns=["site_id", "model", "member", "day_end", "rain_mm"])
    d = pd.concat(parts, ignore_index=True)
    d = d[d["window_end"].dt.hour == 0]
    return d.rename(columns={"window_end": "day_end", "rain_mm_24h": "rain_mm"})[
        ["site_id", "model", "member", "day_end", "rain_mm"]]


def rain_summary(members: pd.DataFrame) -> pd.DataFrame:
    """Per site and day: member counts, chance of at least RAIN_DAY_MM, 25th-75th percentile totals."""
    cols = ["site_id", "day_end", "members", "ifs_members", "gefs_members", "rain_chance", "rain_low_mm", "rain_high_mm"]
    if members.empty:
        return pd.DataFrame(columns=cols)
    g = members.groupby(["site_id", "day_end"])
    out = pd.DataFrame({
        "members": g["rain_mm"].size(),
        "ifs_members": g["model"].agg(lambda m: int((m == "ifs_ens").sum())),
        "gefs_members": g["model"].agg(lambda m: int((m == "gefs").sum())),
        "rain_chance": g["rain_mm"].agg(lambda x: float((x >= RAIN_DAY_MM).mean())),
        "rain_low_mm": g["rain_mm"].quantile(0.25),
        "rain_high_mm": g["rain_mm"].quantile(0.75),
    }).reset_index()
    return out[cols]


def rain_timing(ifs_ens: pd.DataFrame | None) -> pd.DataFrame:
    """Per site and 6-hour block (ending 00/06/12/18 UTC): share of ECMWF members with >= TIMING_MM."""
    cols = ["site_id", "block_end", "chance"]
    if ifs_ens is None or ifs_ens.empty:
        return pd.DataFrame(columns=cols)
    keys = ["site_id", "member", "run_time"]
    e = ifs_ens.dropna(subset=["tp_mm_since_run_start"])[keys + ["step_h", "tp_mm_since_run_start"]]
    zero = e[keys].drop_duplicates().assign(step_h=0, tp_mm_since_run_start=0.0)
    e = pd.concat([e[e["step_h"] != 0], zero], ignore_index=True)
    e["valid"] = e["run_time"] + pd.to_timedelta(e["step_h"], unit="h")
    e = e[e["valid"].dt.hour.isin(list(BLOCKS))].sort_values(keys + ["step_h"])
    e["prev_step"] = e.groupby(keys)["step_h"].shift()
    e["inc"] = e.groupby(keys)["tp_mm_since_run_start"].diff()
    e = e[(e["step_h"] - e["prev_step"]) == 6]  # only whole 6-hour blocks
    out = e.groupby(["site_id", "valid"])["inc"].agg(lambda x: float((x >= TIMING_MM).mean())).reset_index()
    return out.rename(columns={"valid": "block_end", "inc": "chance"})[cols]


def _timing_text(blocks: pd.DataFrame, day_start: pd.Timestamp, day_end: pd.Timestamp) -> str:
    b = blocks[(blocks["block_end"] > day_start) & (blocks["block_end"] <= day_end) & (blocks["chance"] >= TIMING_CHANCE)]
    return ", ".join(BLOCKS[t.hour] for t in sorted(b["block_end"]))


# ---------------------------------------------------------------- days
def load_run(run: str, units_dir: Path = FORECAST_UNITS_DIR) -> dict[str, pd.DataFrame | None]:
    """The run's tables the bulletin uses; a missing table is None."""
    out = {}
    for model in ("ifs_ens", "gefs", "ifs_oper_sfc", "ifs_ens_nb"):
        p = units_dir / f"model={model}" / f"run={run}.parquet"
        out[model] = pd.read_parquet(p) if p.exists() else None
    return out


#: "Up to N mm possible" (CHG-1037): the 90th percentile across ECMWF ensemble members of each member's
#: wettest grid point within 25 km of the site (neighbourhood maximum, NMEP; Schwartz and Sobash 2017).
POSSIBLE_PCTL = 0.9


def possible_rain(nb: pd.DataFrame | None, windows_end_hour: int = 0) -> pd.DataFrame:
    """Per site and day (ending 00 UTC, or ``windows_end_hour``): ``rain_possible_mm`` (NMEP 90th percentile).

    ``nb`` is the ``ifs_ens_nb`` table (ensemble tp since run start at every grid point within 25 km).
    Runs fetched before CHG-1037 have no table: the result is empty and the bulletin shows no figure.
    """
    cols = ["site_id", "day_end", "rain_possible_mm"]
    if nb is None or nb.empty:
        return pd.DataFrame(columns=cols)
    from .rainfall import forecast_rolling_24h

    f = nb.assign(model="nb", member=nb["member"] * 1000 + nb["point"])
    w = forecast_rolling_24h(f[["site_id", "model", "member", "run_time", "step_h", "tp_mm_since_run_start"]])
    w = w[w["window_end"].dt.hour == windows_end_hour]
    w = w.assign(true_member=w["member"] // 1000)
    wettest = w.groupby(["site_id", "true_member", "window_end"])["rain_mm_24h"].max().reset_index()
    p = wettest.groupby(["site_id", "window_end"])["rain_mm_24h"].quantile(POSSIBLE_PCTL).reset_index()
    return p.rename(columns={"window_end": "day_end", "rain_mm_24h": "rain_possible_mm"})[cols]


def week_totals(members: pd.DataFrame, days: pd.DataFrame) -> pd.DataFrame:
    """Per site: 25th-75th percentile of the members' rain totals over days 1-7 (CHG-1034).

    Each member's 7 daily totals are summed first, then the percentiles are taken: adding the
    daily ranges would overstate the spread. Only members with all 7 days count; a site with no
    such member gets NaN.
    """
    cols = ["site_id", "week_low_mm", "week_high_mm"]
    first = days[days["day_no"] <= FULL_DAYS][["site_id", "day_end"]]
    if members.empty or first.empty:
        return pd.DataFrame(columns=cols)
    m = members.merge(first, on=["site_id", "day_end"], how="inner")
    g = m.groupby(["site_id", "model", "member"])["rain_mm"].agg(["sum", "count"]).reset_index()
    n_days = first.groupby("site_id").size().rename("n_days").reset_index()
    g = g.merge(n_days, on="site_id")
    g = g[g["count"] == g["n_days"]]
    q = g.groupby("site_id")["sum"].quantile([0.25, 0.75]).unstack()
    return q.rename(columns={0.25: "week_low_mm", 0.75: "week_high_mm"}).reset_index()[cols]


def bulletin_days(tables: dict[str, pd.DataFrame | None], units: list[Site]) -> pd.DataFrame:
    """Full days 1-14 per site with the fields in the module docstring (km/h for wind), plus the
    7-day rain range (``week_low_mm``/``week_high_mm``, :func:`week_totals`) and ``wet_days`` (days
    1-7 with a rain chance of at least 50 %), repeated on each of the site's rows."""
    lat = {u.site_id: u.latitude for u in units}
    member_days = daily_rain_members(tables.get("ifs_ens"), tables.get("gefs"))
    rain = rain_summary(member_days)
    blocks = rain_timing(tables.get("ifs_ens"))
    sfc = tables.get("ifs_oper_sfc")
    if sfc is None or sfc.empty or rain.empty:
        return pd.DataFrame(columns=DAY_COLUMNS)
    wx = bulletin_weather(daily_weather(sfc, lat), rain_chance=rain[["site_id", "day_end", "rain_chance"]])
    wx = wx[wx["rs_hours"] >= 24].drop(columns=["rain_chance"])
    d = wx.merge(rain, on=["site_id", "day_end"], how="inner").sort_values(["site_id", "day_end"])
    d["day_no"] = d.groupby("site_id").cumcount() + 1
    d = d[d["day_no"] <= DAYS].copy()
    d["outlook"] = d["day_no"] > FULL_DAYS
    d["day_label"] = [t.tz_convert(IST).strftime("%a %d %b") for t in d["day_start"]]
    d["rain_timing"] = [_timing_text(blocks[blocks["site_id"] == s], a, b)
                        for s, a, b in zip(d["site_id"], d["day_start"], d["day_end"])]
    d["wind_kmh"], d["gust_kmh"] = d["wind_mean_ms"] * 3.6, d["gust_max_ms"] * 3.6
    d["wind_from"] = d["wind_dir_compass"]
    # CHG-1057: rain no longer forces the drying class (it describes evaporative demand); the
    # bulletin flags "rain likely" beside it instead.
    d = d.merge(week_totals(member_days, d), on="site_id", how="left")
    d = d.merge(possible_rain(tables.get("ifs_ens_nb")), on=["site_id", "day_end"], how="left")
    # CHG-1062: daily peak outdoor WBGT (days 1-7, ECMWF main forecast), heavy-rain tier, Beaufort wind
    d = d.merge(_wbgt_days(sfc, units), on=["site_id", "day_end"], how="left")
    week2 = d["day_no"] > FULL_DAYS
    d.loc[week2, ["wbgt_max_c", "wbgt_band", "wbgt_note"]] = np.nan
    tiers = [heavy_rain_tier(h, p) for h, p in zip(d["rain_high_mm"], d["rain_possible_mm"])]
    d["heavy_tier"], d["heavy_class"], d["heavy_mm"] = (list(x) for x in zip(*tiers)) if tiers else ([], [], [])
    bf = [beaufort(k) for k in d["wind_kmh"]]
    d["beaufort_force"], d["beaufort_name"] = (list(x) for x in zip(*bf)) if bf else ([], [])
    wet = d[(d["day_no"] <= FULL_DAYS) & (d["rain_chance"] >= LIKELY_CHANCE)].groupby("site_id").size()
    d["wet_days"] = d["site_id"].map(wet).fillna(0).astype(int)
    return d.reindex(columns=DAY_COLUMNS).sort_values(["site_id", "day_no"]).reset_index(drop=True)


def _wbgt_days(sfc: pd.DataFrame, units: list[Site]) -> pd.DataFrame:
    """Daily peak outdoor WBGT per site from the ECMWF main forecast (:mod:`early_warning.wbgt`);
    an empty frame (no WBGT columns filled) if it cannot be computed, so the bulletin still goes out."""
    from .wbgt import site_daily_wbgt

    cols = ["site_id", "day_end", "wbgt_max_c", "wbgt_band", "wbgt_note"]
    try:
        w = site_daily_wbgt(sfc[sfc["member"] == 0] if "member" in sfc else sfc,
                            {u.site_id: (u.latitude, u.longitude) for u in units})
    except Exception as exc:  # WBGT is an extra: any failure leaves the column blank, never stops the bulletin
        print(f"WBGT not computed ({type(exc).__name__}): {exc}")
        return pd.DataFrame(columns=cols)
    return w[cols] if len(w) else pd.DataFrame(columns=cols)


def site_headline(days: pd.DataFrame) -> tuple[str, float]:
    """(one-line summary of days 1-3, highest rain chance in days 1-3) for one site's days."""
    first = days[days["day_no"] <= 3]
    if first.empty:
        return "No forecast available", float("nan")
    top = float(first["rain_chance"].max())
    wet = first[first["rain_chance"] >= LIKELY_CHANCE]
    if len(wet):
        return "Rain likely " + ", ".join(t.tz_convert(IST).strftime("%a %d") for t in wet["day_start"]), top
    # "probability" as in the email (CHG-1055)
    return ("Rain possible, probability up to " + _pct(top) if top >= 0.2 else "No rain likely") + " in the next 3 days", top


def subject_line(site: Site, days: pd.DataFrame, run_time: pd.Timestamp) -> str:
    """Email subject, option A (user ruling 2026-11-27): "{site}, {issue day}: {short 3-day headline}".

    The issue date (the first forecast day) makes each day's subject different. Headlines, from days
    1-3: "Rain likely Sat, Sun" (days with a chance of at least 50 %), "Rain possible (up to 35%)"
    (highest chance 20-49 %), "Dry next 3 days" (below 20 %).
    """
    issued = (days["day_start"].min() if len(days) else (run_time + pd.Timedelta(days=1)).normalize())
    when = issued.tz_convert(IST).strftime("%a %d %b")
    first = days[days["day_no"] <= 3]
    if first.empty:
        return f"{site.label}, {when}: No forecast available"
    wet = first[first["rain_chance"] >= LIKELY_CHANCE]
    top = float(first["rain_chance"].max())
    if len(wet):
        headline = "Rain likely " + ", ".join(t.tz_convert(IST).strftime("%a") for t in wet["day_start"])
    elif top >= 0.2:
        headline = f"Rain possible (up to {top * 100:.0f}%)"
    else:
        headline = "Dry next 3 days"
    return f"{heavy_prefix(days)}{site.label}, {when}: {headline}"


def heavy_prefix(days: pd.DataFrame) -> str:
    """Subject prefix for heavy-rain warning days 1-7 (CHG-1062): "Heavy rain warning Thu, Fri: ",
    with the highest IMD class of those days; "" when there is none."""
    from .bulletin_html import heavy_days

    if days.empty:
        return ""
    w = heavy_days(days, "warning").sort_values("day_no")
    if w.empty:
        return ""
    order = ["Heavy", "Very heavy", "Extremely heavy"]
    top = max(w["heavy_class"], key=lambda c: order.index(c) if c in order else 0)
    return f"{top} rain warning {', '.join(t.tz_convert(IST).strftime('%a') for t in w['day_start'])}: "


# ---------------------------------------------------------------- rendering
def _pct(v: float) -> str:
    return "-" if v is None or not np.isfinite(v) else f"{v * 100:.0f} %"


def _num(v: float, fmt: str = "{:.0f}") -> str:
    return "-" if v is None or not np.isfinite(v) else fmt.format(v)


def _rain(r) -> str:
    if not np.isfinite(r.rain_high_mm):
        return "-"
    return "0 mm" if r.rain_high_mm < 0.5 else f"{r.rain_low_mm:.0f}-{r.rain_high_mm:.0f} mm"


def _finite(v) -> bool:
    try:
        return v is not None and bool(np.isfinite(float(v)))
    except (TypeError, ValueError):
        return False


def _drying_text(r) -> str:
    """Plain-text drying cell: "Good (6 mm/day)", "Poor (rain likely)" or a dash (CHG-1054)."""
    from .bulletin_html import DASH, drying_detail

    if not isinstance(r.drying, str) or not r.drying:  # NaN (a day without ET0) is truthy: guard by type
        return DASH
    detail = drying_detail(r.drying, getattr(r, "et0_mm", float("nan")), r.rain_chance)
    return f"{r.drying} ({detail})" if detail else r.drying


def _rows(days: pd.DataFrame) -> tuple[list[list[str]], list[list[str]]]:
    from .bulletin_html import DASH, mm_range, possible_mm, wind_text

    full, outlook = [], []
    for r in days.itertuples():
        d = r.day_start.tz_convert(IST).strftime("%a %d")
        n = possible_mm(r)
        base = [d, _pct(r.rain_chance).replace(" ", ""), mm_range(r.rain_low_mm, r.rain_high_mm, unit=False),
                f"{n:.0f}" if n else DASH]
        temp = f"{_num(r.tmax_c)} / {_num(r.tmin_c)}"
        if r.outlook:
            outlook.append(base + [temp])
        else:
            wbgt = getattr(r, "wbgt_max_c", None)
            wbgt_t = f"{wbgt:.1f} {r.wbgt_band}" if wbgt is not None and np.isfinite(wbgt) else DASH
            # wind option B (2026-12-02): "NNE 7 (27), Gentle breeze", the gust in brackets as in the HTML
            wind = f"{r.wind_from or DASH} {_num(r.wind_kmh)}" + (f" ({_num(r.gust_kmh)})" if _finite(r.gust_kmh) else "")
            name = getattr(r, "beaufort_name", None)
            full.append(base + [temp, wbgt_t, _num(r.rh_mean_pct, "{:.0f}%"),
                                f"{wind}, {name}" if isinstance(name, str) else wind, _drying_text(r)])
    return full, outlook


FULL_HEAD = ["Day", "Probability", "Rain (mm)", "Heavier possible (mm)", "High / low °C", "Outdoor WBGT °C",
             "Humidity", "Wind (gust) km/h", "Potential drying (ET0, mm/day)"]
OUTLOOK_HEAD = ["Day", "Probability", "Rain (mm)", "Heavier possible (mm)", "High / low °C"]
NOTES = [
    "Each day runs from 05:30 to 05:30 IST.",
    f"Probability of rain: share of {{members}} forecasts (ECMWF and NOAA ensembles) giving at least "
    f"{RAIN_DAY_MM:g} mm that day. Likely rain: the middle half of those forecasts.",
    "Heavier possible (mm): the wettest 1 in 10 ECMWF forecasts within 25 km of the site [2]. Shown only when "
    "well above the likely range.",
    "Rain likely: probability of 50% or more; possible: 20-49%; dry: below 20%.",
    "Potential drying condition: how strongly the weather dries wet ground and open surfaces, from the reference "
    "evapotranspiration (ET0, table below). Rain does not change it; rainy days (probability 50% or more) are "
    "marked 'rain likely'. Temperature, humidity, wind and ET0 come from the ECMWF main forecast.",
    "Outdoor WBGT (°C): the day's peak heat stress outdoors in the sun; bands below. Days 1-7 only.",
    "Heavy rain warning: {heavy_about}",
    "Wind {wind_about}",
    "Days 8-14 are an outlook and less certain than days 1-7.",
]


def _table_text(head: list[str], rows: list[list[str]]) -> str:
    widths = [max(len(h), *(len(r[i]) for r in rows)) for i, h in enumerate(head)] if rows else [len(h) for h in head]
    line = lambda cells: "  ".join(c.ljust(w) for c, w in zip(cells, widths)).rstrip()
    return "\n".join([line(head), line(["-" * w for w in widths])] + [line(r) for r in rows])


def render(site: Site, days: pd.DataFrame, run_time: pd.Timestamp,
           issued_at: pd.Timestamp | None = None) -> tuple[str, str, str]:
    """(subject, plain text, HTML) of one site's bulletin; the HTML uses ``cid:`` images
    (:mod:`early_warning.bulletin_html`, CHG-1034). ``issued_at`` defaults to now."""
    from .bulletin_html import (ARCHIVE_URL, BEAUFORT_REF, BEAUFORT_URL, DASHBOARD_URL, DRYING_NOTE, ET0_ABOUT,
                                FAO56_REF, FAO56_URL, HEAVY_ABOUT, ISO7243_REF, ISO7243_URL, LILJEGREN_REF, LILJEGREN_URL,
                                MILITARY_REF, MILITARY_URL, NMEP_REF, NMEP_URL,
                                WBGT_ACCURACY, WBGT_ABOUT, WBGT_NOTE, WIND_ABOUT, drying_band_rows, heavy_days,
                                render_html, wbgt_band_rows)

    issued_at = issued_at or pd.Timestamp.now(tz="UTC")
    subject = subject_line(site, days, run_time)
    top = days["members"].max() if len(days) else 0
    members = int(top) if pd.notna(top) else 0  # missing count: the notes fall back to "81"
    page = render_html(site, days, run_time, members, subject=subject, issued_at=issued_at)
    title = f"{site.label} ({site.unit_type}, {site.state}): 14-day forecast"
    issue = f"Issued {issued_at.tz_convert(IST):%a %d %b, %H:%M} IST"
    reply = f"Questions or feedback? Reply to this email ({MAIL_REPLY_TO or 'info@resilience.org.in'})."
    if days.empty:
        text = (f"{title}\n{issue}\n\nNo forecast could be prepared for this site from this forecast run. "
                f"The next bulletin will follow as usual.\n\n{reply}\n")
        return subject, text, page
    # Same order as the HTML footer (CHG-1056): notes, what ET0 is and the benchmark, links, references.
    # Plain text has no links, so the addresses are written out.
    notes = [n.format(members=members, heavy_about=HEAVY_ABOUT, wind_about=WIND_ABOUT) for n in NOTES]
    warn, near = heavy_days(days, "warning"), heavy_days(days, "nearby")
    alerts = ([f"HEAVY RAIN WARNING: " + "; ".join(f"{t.tz_convert(IST):%a %d}: {str(c).lower()} rain, likely up to {m:.0f} mm"
                                                   for t, c, m in zip(warn["day_start"], warn["heavy_class"], warn["heavy_mm"]))
               + ". IMD classes 64.5 mm or more in a day as heavy rain.", ""] if len(warn) else [])
    alerts += ([f"Heavy rain possible nearby: " + "; ".join(f"{t.tz_convert(IST):%a %d}: up to {m:.0f} mm within 25 km"
                                                           for t, m in zip(near["day_start"], near["heavy_mm"])) + ".", ""]
               if len(near) else [])
    full, outlook = _rows(days.sort_values("day_no"))
    text = "\n".join([title, issue, ""] + alerts + ["DAYS 1-7", _table_text(FULL_HEAD, full), "",
                      "DAYS 8-14 (outlook, less certain)", _table_text(OUTLOOK_HEAD, outlook), "",
                      "How to read this forecast"] + [f"* {n}" for n in notes]
                     + ["", "What is reference evapotranspiration (ET0)?", ET0_ABOUT, "",
                        _table_text(["ET0 (mm/day)", "Potential drying condition", "Meaning"],
                                    [list(r) for r in drying_band_rows()]), DRYING_NOTE, "",
                        "What is outdoor WBGT?", WBGT_ABOUT, "",
                        _table_text(["Outdoor WBGT (°C)", "Heat stress"], [list(r) for r in wbgt_band_rows()]),
                        f"{WBGT_NOTE} {WBGT_ACCURACY}", "",
                        f"All sites and maps: {DASHBOARD_URL}", f"Past forecasts: {ARCHIVE_URL}", "",
                        reply, "This bulletin describes the expected weather; operational decisions remain with the site team.",
                        "", "References", f"[1] {FAO56_REF} {FAO56_URL}", f"[2] {NMEP_REF} {NMEP_URL}",
                        f"[3] {LILJEGREN_REF} {LILJEGREN_URL}", f"[4] {BEAUFORT_REF} {BEAUFORT_URL}",
                        f"[5] {ISO7243_REF} {ISO7243_URL}", f"[6] {MILITARY_REF} {MILITARY_URL}"]) + "\n"
    return subject, text, page


def write_outbox(run: str, days: pd.DataFrame, units: list[Site], outbox: Path = OUTBOX_DIR) -> list[Path]:
    """One .eml per site under ``outbox/<run>/`` (nothing is sent); returns the paths."""
    run_time = pd.to_datetime(run, format="%Y%m%d%H").tz_localize("UTC")
    folder = outbox / run
    folder.mkdir(parents=True, exist_ok=True)
    paths = []
    for u in units:
        subject, text, page = render(u, days[days["site_id"] == u.site_id], run_time)
        msg = EmailMessage()
        # Contacts are not in the repo (personal data); they will come from a private list (to be set up).
        msg["From"], msg["To"], msg["Subject"], msg["Date"] = SENDER, NO_ADDRESS, subject, formatdate()
        msg.set_content(text)
        msg.add_alternative(page, subtype="html")
        html_part = msg.get_payload()[-1]
        # the cid: images this HTML uses (Gmail blocks data: images), inline and unnamed so mail apps
        # do not list them as attachments
        for cid, data in images(page).items():
            html_part.add_related(data, maintype="image", subtype="png", cid=f"<{cid}>", disposition="inline")
        path = folder / f"{u.site_id}.eml"
        tmp = path.with_suffix(".eml.part")
        tmp.write_bytes(bytes(msg))
        tmp.replace(path)
        paths.append(path)
    return paths


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", required=True, help="forecast run YYYYMMDDHH")
    parser.add_argument("--site", help="site_id to print (default: the first site)")
    parser.add_argument("--write", action="store_true", help="write one .eml per site to the outbox")
    args = parser.parse_args(argv)
    units = load_units()
    days = bulletin_days(load_run(args.run), units)
    if days.empty:
        print(f"run {args.run}: no bulletin could be built (missing ECMWF main run or rain tables)", file=sys.stderr)
        return 1
    missing = sorted({u.site_id for u in units} - set(days["site_id"]))
    print(f"run {args.run}: {days['site_id'].nunique()} sites, days per site {days.groupby('site_id').size().min()}-"
          f"{days.groupby('site_id').size().max()}, members {int(days['members'].min())}-{int(days['members'].max())}"
          + (f"; no forecast for {missing}" if missing else ""))
    if args.write:
        paths = write_outbox(args.run, days, units)
        print(f"wrote {len(paths)} emails to {paths[0].parent}")
        return 0
    site = next(u for u in units if u.site_id == (args.site or units[0].site_id))
    run_time = pd.to_datetime(args.run, format="%Y%m%d%H").tz_localize("UTC")
    subject, text, _ = render(site, days[days["site_id"] == site.site_id], run_time)
    print(f"\nSubject: {subject}\n\n{text}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
