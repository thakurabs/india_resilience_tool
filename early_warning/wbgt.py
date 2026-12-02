"""Daily peak outdoor wet-bulb globe temperature (WBGT) per site from the forecast tables (CHG-1060).

Method
    Liljegren et al. (2008) outdoor WBGT, the physically based sun-exposed WBGT used operationally
    by KNMI, via ``thermofeel.calculate_wbgt_liljegren`` (2.3.0): ``0.7*Tnw + 0.2*Tg + 0.1*Ta`` with
    the natural wet-bulb and globe temperatures solved from their energy balances. It is the
    same function IRT used as the full-physics outdoor reference in the CarbonPlan / Route B work
    (``tools/diagnostics/wbgt_outdoor_feasibility.py``). The CarbonPlan shade -> QDM -> sun chain is
    not used: it exists because daily climate-model data has no sub-daily radiation, and the
    forecast has 3-hourly radiation, temperature, dew point, wind and pressure.

Inputs (long table from :mod:`early_warning.fetch_current`; one site and member at a time)
    ``2t`` (K), ``2d`` (K; or NOAA ``2r`` %), ``10u``/``10v`` (m/s at 10 m), ``sp`` (Pa), ``ssrd``
    (J m-2 accumulated from the run start; or NOAA ``sdswrf``, W m-2 bucket means).

Evaluation instants
    Every whole IST hour, i.e. hh:30 UTC. Each instant lies strictly inside one radiation interval,
    so no instant sits on an interval boundary.

    * Temperature, dew point (as vapour pressure), wind speed and pressure: linear in time between
      the two bracketing forecast steps. Linear interpolation between 3-hourly values can shave
      the afternoon peak; the hindcast check (CHG-1061) measures this against ERA5.
    * Radiation: the interval-mean flux of the containing interval (de-accumulated with
      :func:`early_warning.met_daily.deaccumulate`) shaped within the interval by the top-of-
      atmosphere flux, ``ssrd(t) = mean_ssrd * TOA(t) / mean_TOA(interval)``. This keeps each
      interval's energy exactly (the same TOA-shape scaling as the outdoor WBGT pilot's
      ``reconstruct_radiation_w_m2``, applied per 3 h interval instead of per day).
    * Direct-beam fraction: not in ECMWF open data. Estimated from the interval clearness index
      ``kt = mean_ssrd / mean_TOA`` (clipped to 0-1) with Erbs, Klein and Duffie (1982):
      ``fdir = 1 - diffuse_fraction(kt)``. thermofeel then clamps fdir to 0-0.9 and sets it to 0
      with the sun within 0.5 deg of the horizon (KNMI guards).
    * Relative humidity from T and Td with FAO-56 eq. 11 (:func:`early_warning.met_daily.rh_from_dewpoint`),
      the formula the bulletin's humidity already uses.
    * Wind: 10 m speed; thermofeel applies the KNMI 0.62 m/s floor and its own 10 m -> 2 m profile.

Daily value
    A forecast day runs 00-24 UTC (05:30-05:30 IST, labelled by its end), as in
    :mod:`early_warning.met_daily`. ``wbgt_max_c`` is the largest of the day's 24 hourly values and
    ``wbgt_peak_ist`` its IST hour. A day is reported only when every daylight instant (sun above
    the horizon) has inputs AND the forecast steps around the hours that can hold the peak
    (08:00-17:00 IST, ``PEAK_WINDOW_IST``) are at most ``MAX_GAP_H`` (3 h) apart; otherwise NaN
    (``wbgt_reason`` says why). For a 12 UTC ECMWF run that is days 1-6 (3-hourly to 144 h = 17:30
    IST on day 6).

    Days with 6-hourly steps (day 7 onwards; user request 2026-12-02, so day 7 is not left blank):
    straight lines between 11:30 and 17:30 IST miss the afternoon temperature peak, so the forecast's
    6 h maximum temperature for 06-12 UTC (``mx2t6``) is added as a point at 13:30 IST
    (:func:`_pin_six_hour_max`). Such a day is reported when its daytime steps are at most 6 h apart,
    with ``wbgt_note`` = ``PINNED_NOTE``. Measured on ERA5 (36 units, Mar-Jun 2025): mean -0.04 deg C,
    MAE 0.46 against hourly data, versus -0.56 / 0.61 without the pin. This shapes the forecast's own
    values in time; it is not a correction against observations. Callers choose which days to show
    (the bulletin shows days 1-7).

Bands (user decision 2026-12-02, revised the same day on physiological grounds)
    Low < 25, Moderate 25-28, High 28-30, Very high 30-32, Extreme >= 32 deg C. 28, 30 and 32 are the
    thresholds of IRT's climate metrics ``wbgt_outdoor_route_b_days_ge_28/30/32``; 25 is added because
    heat stress starts there for heavy work. They line up with ISO 7243:2017 Annex A reference values for
    acclimatised workers (about 33 resting, 30 light, 28 moderate, 25-26 heavy work) and the US military
    heat categories (flags at 27.8, 29.5, 31.1 and 32.2 deg C). Plain labels, no advice.

Missing and non-finite values
    Missing inputs give NaN, never a fill. thermofeel does not raise on bad input: some wrong units
    give NaN, others (e.g. pressure 100x too small) a finite but wrong WBGT. So :func:`hourly_wbgt`
    raises :class:`WbgtError` when any input is outside ``INPUT_RANGES`` (physically possible
    values), and when more than ``MAX_SOLVER_NAN_FRACTION`` of instants with complete inputs come
    back non-finite.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from .met_daily import deaccumulate, rh_from_dewpoint, sat_vapour_pressure_kpa

KELVIN = 273.15
SOLAR_CONSTANT_W_M2 = 1361.0
#: Largest spacing (h) between forecast steps allowed in PEAK_WINDOW_IST for a day to be reported.
MAX_GAP_H = 3.0
#: IST hours (inclusive) that can hold the daily peak and so must be 3-hourly: 08:00-17:00.
PEAK_WINDOW_IST = (8, 17)
#: Fraction of complete-input instants allowed to come back non-finite before the run is stopped.
MAX_SOLVER_NAN_FRACTION = 0.01
#: Physically possible input ranges at an Indian site; a value outside means a unit or decoding error
#: (thermofeel gives a finite but wrong WBGT for e.g. pressure in the wrong unit, so NaN checks miss it).
INPUT_RANGES = {"t_c": (-40.0, 60.0), "rh_pct": (0.0, 100.0), "pressure_hpa": (450.0, 1100.0),
                "wind_10m_ms": (0.0, 75.0), "ssrd_w_m2": (0.0, 1500.0)}
#: (lower bound deg C, label): Low < 25 <= Moderate < 28 <= High < 30 <= Very high < 32 <= Extreme.
WBGT_BANDS = [(-np.inf, "Low"), (25.0, "Moderate"), (28.0, "High"), (30.0, "Very high"), (32.0, "Extreme")]
TEMP_NAMES, DEW_NAMES, RH_NAMES = {"2t"}, {"2d"}, {"2r"}
U_NAMES, V_NAMES, PRESSURE_NAMES = {"10u"}, {"10v"}, {"sp"}
RADIATION_NAMES = {"ssrd", "sdswrf"}
SIX_HOUR_MAX_NAMES = {"mx2t6", "max_2t"}  # eccodes versions differ: ArcGIS gives mx2t6, the local venv max_2t
#: UTC hour where a 06-12 UTC six-hour maximum temperature is placed (13:30 IST; best of 08/09/10 UTC on ERA5).
PIN_UTC = 8
HOURLY_COLUMNS = ["time", "t_c", "rh_pct", "pressure_hpa", "wind_10m_ms", "ssrd_w_m2", "fdir", "cossza",
                  "gap_h", "pinned", "wbgt_c"]
DAILY_COLUMNS = ["site_id", "member", "day_start", "day_end", "wbgt_max_c", "wbgt_peak_ist", "wbgt_band",
                 "wbgt_reason", "wbgt_note"]
PINNED_NOTE = "6-hourly forecast steps; afternoon peak from the 6-hour maximum temperature"


class WbgtError(RuntimeError):
    """WBGT could not be computed safely (e.g. too many non-finite solver results)."""


# ---------------------------------------------------------------- solar geometry
def cos_solar_zenith(lat_deg: float, lon_deg: float, times: pd.DatetimeIndex) -> np.ndarray:
    """Cosine of the solar zenith angle at UTC ``times``, clipped at 0 (NOAA equations with the
    equation of time; as ``tools/diagnostics/wbgt_method_validation.cos_solar_zenith``)."""
    times = pd.DatetimeIndex(times)
    times = times.tz_convert("UTC") if times.tz is not None else times
    doy = times.day_of_year.to_numpy().astype(float)
    hour = times.hour.to_numpy() + times.minute.to_numpy() / 60.0 + times.second.to_numpy() / 3600.0
    gamma = 2.0 * np.pi / 365.0 * (doy - 1.0 + (hour - 12.0) / 24.0)
    eqtime = 229.18 * (0.000075 + 0.001868 * np.cos(gamma) - 0.032077 * np.sin(gamma)
                       - 0.014615 * np.cos(2 * gamma) - 0.040849 * np.sin(2 * gamma))
    decl = (0.006918 - 0.399912 * np.cos(gamma) + 0.070257 * np.sin(gamma) - 0.006758 * np.cos(2 * gamma)
            + 0.000907 * np.sin(2 * gamma) - 0.002697 * np.cos(3 * gamma) + 0.00148 * np.sin(3 * gamma))
    true_solar_min = hour * 60.0 + eqtime + 4.0 * lon_deg
    ha = np.deg2rad(true_solar_min / 4.0 - 180.0)
    lat = np.deg2rad(lat_deg)
    cz = np.sin(lat) * np.sin(decl) + np.cos(lat) * np.cos(decl) * np.cos(ha)
    return np.clip(cz, 0.0, 1.0)


def toa_w_m2(cossza: np.ndarray, times: pd.DatetimeIndex) -> np.ndarray:
    """Top-of-atmosphere flux on a horizontal surface (W/m2)."""
    doy = pd.DatetimeIndex(times).day_of_year.to_numpy().astype(float)
    return SOLAR_CONSTANT_W_M2 * (1.0 + 0.033 * np.cos(2.0 * np.pi * doy / 365.0)) * np.asarray(cossza, dtype=float)


def toa_interval_mean_w_m2(lat_deg: float, lon_deg: float, start: pd.Timestamp, end: pd.Timestamp,
                           substeps: int = 36) -> float:
    """Mean TOA horizontal flux over ``[start, end]`` (midpoints of ``substeps`` equal parts)."""
    span = (end - start) / substeps
    t = pd.DatetimeIndex([start + span * (i + 0.5) for i in range(substeps)])
    return float(np.mean(toa_w_m2(cos_solar_zenith(lat_deg, lon_deg, t), t)))


def erbs_diffuse_fraction(kt: np.ndarray) -> np.ndarray:
    """Erbs, Klein and Duffie (1982) diffuse fraction from the clearness index (0-1)."""
    k = np.asarray(kt, dtype=float)
    mid = 0.9511 - 0.1604 * k + 4.388 * k**2 - 16.638 * k**3 + 12.336 * k**4
    return np.clip(np.where(k <= 0.22, 1.0 - 0.09 * k, np.where(k <= 0.80, mid, 0.165)), 0.0, 1.0)


# ---------------------------------------------------------------- hourly inputs
def _instant_series(f: pd.DataFrame, names: set[str]) -> pd.Series:
    """Instantaneous values of one field indexed by valid time (UTC), sorted, duplicates dropped."""
    s = f[f["short_name"].isin(names)]
    if s.empty:
        return pd.Series(dtype=float)
    s = s.assign(valid_time=pd.to_datetime(s["valid_time"], utc=True)).sort_values("valid_time")
    return s.drop_duplicates("valid_time").set_index("valid_time")["value"].astype(float)


def _interp(series: pd.Series, times: pd.DatetimeIndex) -> np.ndarray:
    """Linear interpolation in time; NaN outside the series' span or across a missing value."""
    if series.empty:
        return np.full(len(times), np.nan)
    x = series.index.asi8.astype(float)
    y = series.to_numpy(dtype=float)
    ok = np.isfinite(y)
    out = np.interp(times.asi8.astype(float), x[ok], y[ok], left=np.nan, right=np.nan) if ok.any() \
        else np.full(len(times), np.nan)
    return out


def _pin_six_hour_max(frame: pd.DataFrame, t2: pd.Series) -> tuple[pd.Series, list[pd.Timestamp]]:
    """Day-7 peak (2026-12-02): where 2 m temperature is 6-hourly around midday, add the 6 h maximum
    temperature (``mx2t6``, 06-12 UTC) as a point at PIN_UTC (08:00 UTC = 13:30 IST), if above the
    straight-line value there. Returns the augmented series and the pinned intervals' end times.

    Measured on ERA5 at the 36 units, Mar-Jun 2025 (hourly max standing in for mx2t6): plain 6-hourly
    steps put the daily peak WBGT 0.56 deg C low (MAE 0.61); pinning at 08 UTC: -0.04 (MAE 0.46).
    """
    mx = frame[frame["short_name"].isin(SIX_HOUR_MAX_NAMES)]
    if mx.empty or t2.empty:
        return t2, []
    mx = mx.assign(valid_time=pd.to_datetime(mx["valid_time"], utc=True))
    mx = mx[(mx["valid_time"].dt.hour == 12) & (mx["end_step"] - mx["start_step"] == 6)]
    added, ends = {}, []
    for r in mx.itertuples():
        end, start = r.valid_time, r.valid_time - pd.Timedelta(hours=6)
        pin = start + pd.Timedelta(hours=PIN_UTC - 6)
        if start not in t2.index or end not in t2.index or ((t2.index > start) & (t2.index < end)).any():
            continue  # pin only between two instants exactly 6 h apart
        straight = np.interp(pin.value, [start.value, end.value], [t2[start], t2[end]])
        if np.isfinite(r.value) and r.value > straight:
            added[pin] = float(r.value)
        ends.append(end)
    if not added:
        return t2, ends
    return pd.concat([t2, pd.Series(added)]).sort_index(), ends


def hourly_inputs(frame: pd.DataFrame, lat_deg: float, lon_deg: float) -> pd.DataFrame:
    """Inputs at every hh:30 UTC instant covered by the forecast, for one site and member.

    Returns ``HOURLY_COLUMNS`` without ``wbgt_c``. ``gap_h`` is the spacing of the two instantaneous
    steps bracketing the instant (and of the radiation interval containing it, whichever is larger).
    """
    f = frame
    t2 = _instant_series(f, TEMP_NAMES)
    if t2.empty:
        return pd.DataFrame(columns=HOURLY_COLUMNS[:-1])
    first, last = t2.index.min(), t2.index.max()
    times = pd.date_range(first.floor("h") + pd.Timedelta(minutes=30), last, freq="h")
    times = times[(times > first) & (times < last)]
    if len(times) == 0:
        return pd.DataFrame(columns=HOURLY_COLUMNS[:-1])

    t2, pinned_ends = _pin_six_hour_max(f, t2)
    t_c = _interp(t2, times) - KELVIN
    pinned = np.zeros(len(times), dtype=bool)
    for end in pinned_ends:
        pinned |= (times > end - pd.Timedelta(hours=6)) & (times < end)
    td = _instant_series(f, DEW_NAMES)
    if not td.empty:  # interpolate vapour pressure, not dew point, then convert
        e_kpa = _interp(pd.Series(sat_vapour_pressure_kpa(td.to_numpy() - KELVIN), index=td.index), times)
        rh = np.minimum(100.0, 100.0 * e_kpa / sat_vapour_pressure_kpa(t_c))
    else:
        rh = np.clip(_interp(_instant_series(f, RH_NAMES), times), 0.0, 100.0)
    u, v = _instant_series(f, U_NAMES), _instant_series(f, V_NAMES)
    speed = pd.Series(np.hypot(u.to_numpy(), v.reindex(u.index).to_numpy()), index=u.index) if not u.empty else u
    wind = _interp(speed, times)
    pressure_hpa = _interp(_instant_series(f, PRESSURE_NAMES), times) / 100.0

    # spacing of the bracketing instantaneous steps
    steps = t2.index.asi8
    idx = np.searchsorted(steps, times.asi8)
    gap_h = (steps[np.clip(idx, 1, len(steps) - 1)] - steps[np.clip(idx - 1, 0, len(steps) - 2)]) / 3.6e12

    # radiation: interval means shaped by the TOA flux inside each interval
    cz = cos_solar_zenith(lat_deg, lon_deg, times)
    toa = toa_w_m2(cz, times)
    ssrd = np.full(len(times), np.nan)
    fdir = np.full(len(times), np.nan)
    rad = f[f["short_name"].isin(RADIATION_NAMES)]
    if not rad.empty:
        run_time = pd.to_datetime(rad["valid_time"], utc=True).iloc[0] - pd.Timedelta(hours=int(rad["end_step"].iloc[0]))
        intervals = deaccumulate(rad)
        for iv in intervals.itertuples():
            start = run_time + pd.Timedelta(hours=int(iv.start_step))
            end = run_time + pd.Timedelta(hours=int(iv.end_step))
            inside = (times > start) & (times < end)
            if not inside.any():
                continue
            hours = (iv.end_step - iv.start_step)
            mean_flux = max(0.0, float(iv.total) / (hours * 3600.0))
            mean_toa = toa_interval_mean_w_m2(lat_deg, lon_deg, start, end)
            gap_h[inside] = np.maximum(gap_h[inside], hours)
            if mean_toa <= 0.0:
                ssrd[inside], fdir[inside] = 0.0, 0.0
                continue
            kt = min(1.0, mean_flux / mean_toa)
            ssrd[inside] = mean_flux * toa[inside] / mean_toa
            fdir[inside] = np.where(toa[inside] > 0.0, 1.0 - erbs_diffuse_fraction(kt), 0.0)
    return pd.DataFrame({"time": times, "t_c": t_c, "rh_pct": rh, "pressure_hpa": pressure_hpa,
                         "wind_10m_ms": wind, "ssrd_w_m2": ssrd, "fdir": fdir, "cossza": cz, "gap_h": gap_h,
                         "pinned": pinned})


def liljegren_wbgt_c(t_c, rh_pct, pressure_hpa, wind_10m_ms, ssrd_w_m2, fdir, cossza) -> np.ndarray:
    """Outdoor WBGT (deg C) via ``thermofeel.calculate_wbgt_liljegren`` (K, %, hPa, m/s at 10 m,
    instantaneous W/m2, 0-1 fraction, 0-1; returns K)."""
    from thermofeel import calculate_wbgt_liljegren

    a = [np.asarray(x, dtype=float) for x in (t_c, rh_pct, pressure_hpa, wind_10m_ms, ssrd_w_m2, fdir, cossza)]
    return np.asarray(calculate_wbgt_liljegren(a[0] + KELVIN, *a[1:]), dtype=float) - KELVIN


def hourly_wbgt(frame: pd.DataFrame, lat_deg: float, lon_deg: float) -> pd.DataFrame:
    """:func:`hourly_inputs` plus ``wbgt_c``; raises :class:`WbgtError` on a high non-finite rate."""
    h = hourly_inputs(frame, lat_deg, lon_deg)
    if h.empty:
        return pd.DataFrame(columns=HOURLY_COLUMNS)
    inputs = ["t_c", "rh_pct", "pressure_hpa", "wind_10m_ms", "ssrd_w_m2", "fdir", "cossza"]
    for col, (lo, hi) in INPUT_RANGES.items():  # a wrong unit gives a plausible-looking WBGT, so check inputs
        v = h[col].to_numpy(dtype=float)
        bad = np.isfinite(v) & ((v < lo) | (v > hi))
        if bad.any():
            raise WbgtError(f"{col} outside {lo}-{hi} at {int(bad.sum())} instants (e.g. {v[bad][0]:.4g}); "
                            "check units: K, Pa, m/s, J m-2")
    complete = np.isfinite(h[inputs].to_numpy(dtype=float)).all(axis=1)
    w = np.full(len(h), np.nan)
    if complete.any():
        with np.errstate(invalid="ignore", divide="ignore", over="ignore"):
            w[complete] = liljegren_wbgt_c(*(h.loc[complete, c].to_numpy() for c in inputs))
        bad = int((~np.isfinite(w[complete])).sum())
        if bad > MAX_SOLVER_NAN_FRACTION * complete.sum():
            raise WbgtError(f"{bad} of {int(complete.sum())} complete instants gave non-finite WBGT "
                            "(check units: K, %, hPa, m/s, W/m2, fraction)")
    return h.assign(wbgt_c=w)


# ---------------------------------------------------------------- daily
def wbgt_band(value: float | None) -> str | None:
    """Plain band for a daily peak WBGT in deg C; None for missing."""
    if value is None or not np.isfinite(value):
        return None
    label = WBGT_BANDS[0][1]
    for lower, name in WBGT_BANDS:
        if value >= lower:
            label = name
    return label


def daily_wbgt(hourly: pd.DataFrame, max_gap_h: float = MAX_GAP_H) -> pd.DataFrame:
    """One row per 00-24 UTC day: peak WBGT, its IST hour and band, or NaN with ``wbgt_reason``."""
    cols = [c for c in DAILY_COLUMNS if c not in ("site_id", "member")]
    if hourly is None or hourly.empty:
        return pd.DataFrame(columns=cols)
    h = hourly.assign(day_end=pd.to_datetime(hourly["time"], utc=True).dt.ceil("D"))
    rows = []
    for day_end, g in h.groupby("day_end"):
        reason = None
        if len(g) < 24:
            reason = "partial day"
        else:
            daylight = g[g["cossza"] > 0.0]
            ist_hour = pd.to_datetime(g["time"], utc=True).dt.tz_convert("Asia/Kolkata").dt.hour
            peak_hours = g[(ist_hour >= PEAK_WINDOW_IST[0]) & (ist_hour <= PEAK_WINDOW_IST[1])]
            day_pinned = bool(g["pinned"].any()) if "pinned" in g else False
            coarse = (peak_hours["gap_h"] > max_gap_h).any()
            if coarse and not (day_pinned and (peak_hours["gap_h"] <= 6.0).all()):
                reason = f"forecast steps more than {max_gap_h:g} h apart in daytime"
            elif not np.isfinite(daylight["wbgt_c"].to_numpy(dtype=float)).all():
                reason = "missing inputs in daylight"
        if reason:
            rows.append((day_end - pd.Timedelta(days=1), day_end, np.nan, None, None, reason, None))
            continue
        i = g["wbgt_c"].astype(float).idxmax()
        peak = float(g.at[i, "wbgt_c"])
        ist = pd.Timestamp(g.at[i, "time"]).tz_convert("Asia/Kolkata").strftime("%H:%M")
        note = PINNED_NOTE if coarse else None
        rows.append((day_end - pd.Timedelta(days=1), day_end, peak, ist, wbgt_band(peak), None, note))
    return pd.DataFrame(rows, columns=cols)


def site_daily_wbgt(frame: pd.DataFrame, sites: dict[str, tuple[float, float]]) -> pd.DataFrame:
    """Daily peak WBGT for every site and member in a long forecast table.

    ``sites`` maps site_id -> (latitude, longitude). Sites missing from it are skipped.
    """
    out = []
    if frame is None or frame.empty:
        return pd.DataFrame(columns=DAILY_COLUMNS)
    for (sid, member), f in frame.groupby(["site_id", "member"]):
        if sid not in sites:
            continue
        lat, lon = sites[sid]
        d = daily_wbgt(hourly_wbgt(f, lat, lon))
        if not d.empty:
            out.append(d.assign(site_id=sid, member=member))
    return pd.concat(out, ignore_index=True)[DAILY_COLUMNS] if out else pd.DataFrame(columns=DAILY_COLUMNS)
