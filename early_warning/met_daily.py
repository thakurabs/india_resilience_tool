"""Daily weather per site for the forecast bulletin: temperature, humidity, wind, radiation, ET0 (CHG-1016).

Input is a long table as written by :mod:`early_warning.fetch_current` (``ifs_oper_sfc``, ``gfs``,
``gefs``): one row per GRIB message and site with ``short_name, type_of_level, step_type,
start_step, end_step, valid_time, value`` in the source units.

Day definition
    A forecast day runs 00 to 00 UTC (05:30 to 05:30 IST) and is labelled by its end. A value
    belongs to the day containing its valid time (an instant at exactly 00 UTC ends the earlier
    day); a period field (max/min temperature, radiation) belongs to the day containing its whole
    period. Both supported runs (00 and 12 UTC) have a step at every 00 UTC, so no period crosses a
    day boundary.

Fields and units
    * ``tmax_c``/``tmin_c`` (deg C): the largest/smallest of the period max/min messages
      (ECMWF ``mx2t3``/``mx2t6``, ``mn2t3``/``mn2t6``; NOAA ``tmax``/``tmin``) and the instantaneous
      2 m temperatures of the day.
    * ``rh_mean_pct``/``rh_min_pct``/``rh_max_pct`` (%): over the day's instants (8 a day to 144 h,
      4 a day after). NOAA publish 2 m RH (``2r``); for ECMWF it is computed from 2 m temperature
      and dew point. Sampled extremes understate the true daily range, more so after 144 h.
    * ``ea_kpa``: daily mean actual vapour pressure, the mean of the instants' vapour pressure
      (ECMWF: e0(Tdew); NOAA: RH/100 * e0(T)).
    * ``wind_mean_ms``/``wind_max_ms``: 10 m speed over the day's instants; ``wind_dir_deg`` is the
      direction the wind blows FROM (meteorological, 0 = north, 90 = east) of the day's vector-mean
      wind, with ``wind_dir_compass`` its 16-point name.
    * ``gust_max_ms``: largest gust message of the day (ECMWF ``10fg`` is missing 93-144 h).
    * ``rs_mj_m2``: incoming solar radiation over the day, de-accumulated from ECMWF ``ssrd``
      (J m-2 since the run start) or NOAA ``sdswrf`` (W m-2 averaged over buckets).
    * ``pressure_kpa``: mean surface pressure.
    * ``cloud_pct`` (%): daytime cloud cover, the mean of the instantaneous total cloud cover
      (ECMWF ``tcc``, 0-1) at 03, 06, 09 and 12 UTC (08:30-17:30 IST; 06 and 12 UTC only after
      144 h). NaN when the run has no ``tcc`` (runs fetched before CHG-1035).
    * ``et0_mm``: FAO-56 Penman-Monteith reference evapotranspiration (Allen et al. 1998, eq. 6)
      for a grass reference surface, used here as the "drying conditions" index. The 2 m wind
      comes from the 10 m mean speed with eq. 47; net radiation from Rs with albedo 0.23 and
      eqs. 21, 37 and 39 (elevation from the surface pressure, eq. 7 inverted); soil heat flux 0
      for daily steps.

Missing data
    A field with no messages in a day is NaN. ET0 is computed only for complete days: 24 h of
    radiation and both temperature extremes and the humidity, wind and pressure means present.
    The first day of a 12 UTC run and any day with a gap therefore has NaN ET0.

Drying classes
    :func:`drying_class` maps ET0 to the atmospheric drying potential: Low (< 2 mm/day), Moderate
    (2-4), High (4-6) or Very high (>= 6), proposed operational thresholds (CHG-1057, replacing the
    Good/Fair/Poor classes of CHG-1017). Rain does not change the class.
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

DAY = pd.Timedelta(days=1)
KELVIN = 273.15
COMPASS16 = ["N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE", "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW"]
TMAX_NAMES = {"mx2t3", "mx2t6", "tmax"}
TMIN_NAMES = {"mn2t3", "mn2t6", "tmin"}
GUST_NAMES = {"10fg", "gust"}
RADIATION_NAMES = {"ssrd", "sdswrf"}
CLOUD_NAMES = {"tcc"}
DAYTIME_UTC_HOURS = (3, 6, 9, 12)  # 08:30-17:30 IST
SOLAR_CONSTANT = 0.0820  # MJ m-2 min-1
STEFAN_BOLTZMANN = 4.903e-9  # MJ K-4 m-2 day-1
DAILY_COLUMNS = ["model", "site_id", "member", "run_time", "day_start", "day_end", "tmax_c", "tmin_c",
                 "rh_mean_pct", "rh_min_pct", "rh_max_pct", "ea_kpa", "wind_mean_ms", "wind_max_ms",
                 "wind_dir_deg", "wind_dir_compass", "gust_max_ms", "rs_mj_m2", "rs_hours", "pressure_kpa",
                 "et0_mm", "cloud_pct"]


# ---------------------------------------------------------------- physics
def sat_vapour_pressure_kpa(t_c):
    """Saturation vapour pressure e0(T) in kPa for air temperature in deg C (FAO-56 eq. 11)."""
    return 0.6108 * np.exp(17.27 * np.asarray(t_c, dtype=float) / (np.asarray(t_c, dtype=float) + 237.3))


def rh_from_dewpoint(t_c, td_c):
    """Relative humidity (%) from air and dew-point temperature in deg C, capped at 100."""
    return np.minimum(100.0, 100.0 * sat_vapour_pressure_kpa(td_c) / sat_vapour_pressure_kpa(t_c))


def wind_from_components(u, v) -> tuple[np.ndarray, np.ndarray]:
    """(speed, direction the wind blows FROM in degrees, 0 = north, 90 = east) from u (east) and v (north)."""
    u, v = np.asarray(u, dtype=float), np.asarray(v, dtype=float)
    return np.hypot(u, v), np.mod(270.0 - np.degrees(np.arctan2(v, u)), 360.0)


def compass16(deg: float) -> str | None:
    """16-point compass name of a direction in degrees; None for NaN."""
    if deg is None or not np.isfinite(deg):
        return None
    return COMPASS16[int((deg % 360.0) / 22.5 + 0.5) % 16]


def wind_2m(u_z, z_m: float = 10.0):
    """Wind speed at 2 m from speed at height z (FAO-56 eq. 47)."""
    return np.asarray(u_z, dtype=float) * 4.87 / math.log(67.8 * z_m - 5.42)


def elevation_from_pressure(p_kpa: float) -> float:
    """Elevation (m) from mean surface pressure (FAO-56 eq. 7 inverted)."""
    return 293.0 / 0.0065 * (1.0 - (p_kpa / 101.3) ** (1.0 / 5.26))


def extraterrestrial_radiation(lat_deg: float, doy: int) -> float:
    """Daily extraterrestrial radiation Ra in MJ m-2 day-1 (FAO-56 eqs. 21-25)."""
    phi = math.radians(lat_deg)
    dr = 1 + 0.033 * math.cos(2 * math.pi * doy / 365)
    delta = 0.409 * math.sin(2 * math.pi * doy / 365 - 1.39)
    ws = math.acos(max(-1.0, min(1.0, -math.tan(phi) * math.tan(delta))))
    return 24 * 60 / math.pi * SOLAR_CONSTANT * dr * (ws * math.sin(phi) * math.sin(delta)
                                                      + math.cos(phi) * math.cos(delta) * math.sin(ws))


def et0_fao56(tmax_c: float, tmin_c: float, ea_kpa: float, u2_ms: float, rs_mj: float,
              lat_deg: float, doy: int, pressure_kpa: float, elevation_m: float | None = None) -> float:
    """Daily FAO-56 Penman-Monteith reference evapotranspiration (mm/day), eq. 6 with G = 0.

    ``elevation_m`` feeds the clear-sky radiation (eq. 37); when None it is derived from the
    pressure. Returns NaN if any input is NaN.
    """
    vals = (tmax_c, tmin_c, ea_kpa, u2_ms, rs_mj, pressure_kpa)
    if any(v is None or not np.isfinite(v) for v in vals):
        return float("nan")
    tmean = (tmax_c + tmin_c) / 2
    es = float((sat_vapour_pressure_kpa(tmax_c) + sat_vapour_pressure_kpa(tmin_c)) / 2)
    delta = float(4098 * sat_vapour_pressure_kpa(tmean) / (tmean + 237.3) ** 2)
    gamma = 0.665e-3 * pressure_kpa
    z = elevation_from_pressure(pressure_kpa) if elevation_m is None else elevation_m
    ra = extraterrestrial_radiation(lat_deg, doy)
    rso = (0.75 + 2e-5 * z) * ra
    rns = (1 - 0.23) * rs_mj
    ratio = min(1.0, rs_mj / rso) if rso > 0 else 1.0
    rnl = (STEFAN_BOLTZMANN * ((tmax_c + KELVIN) ** 4 + (tmin_c + KELVIN) ** 4) / 2
           * (0.34 - 0.14 * math.sqrt(max(ea_kpa, 0.0))) * (1.35 * ratio - 0.35))
    rn = rns - rnl
    et0 = (0.408 * delta * rn + gamma * 900 / (tmean + 273) * u2_ms * (es - ea_kpa)) / (delta + gamma * (1 + 0.34 * u2_ms))
    return max(0.0, float(et0))


# ---------------------------------------------------------------- de-accumulation
def deaccumulate(msgs: pd.DataFrame) -> pd.DataFrame:
    """Non-overlapping interval totals from accumulated or bucket-averaged messages of one series.

    ``msgs`` holds one site/member/field with ``start_step, end_step, step_type, value``. An
    ``accum`` value is a total over its period; an ``avg`` value is a mean rate (per second) and is
    turned into a total. Messages sharing a period start form a bucket (ECMWF ssrd: one bucket from
    step 0; NOAA: 3 or 6 h buckets), and successive members of a bucket are differenced. Returns
    ``start_step, end_step, total`` sorted by end; a gap between periods is left as a gap.
    """
    rows, bucket_start, bucket_total, prev_end = [], None, 0.0, None
    for m in msgs.sort_values(["end_step", "start_step"]).itertuples():
        start, end = int(m.start_step), int(m.end_step)
        if end <= start or m.value is None or not np.isfinite(m.value):
            continue
        total = float(m.value) * (end - start) * 3600 if m.step_type == "avg" else float(m.value)
        if bucket_start is not None and start == bucket_start and prev_end is not None and prev_end < end:
            rows.append((prev_end, end, total - bucket_total))
        else:
            rows.append((start, end, total))
        bucket_start, bucket_total, prev_end = start, total, end
    return pd.DataFrame(rows, columns=["start_step", "end_step", "total"])


# ---------------------------------------------------------------- daily table
def _day_end(t: pd.Series) -> pd.Series:
    return t.dt.ceil("D")


def daily_weather(frame: pd.DataFrame, lat_by_site: dict[str, float]) -> pd.DataFrame:
    """One row per model, site, member and forecast day with the fields in the module docstring.

    ``lat_by_site`` gives each site's latitude (needed for ET0). Sites missing from it get NaN ET0.
    """
    if frame is None or frame.empty:
        return pd.DataFrame(columns=DAILY_COLUMNS)
    f = frame.copy()
    f["valid_time"] = pd.to_datetime(f["valid_time"], utc=True)
    f["run_time"] = pd.to_datetime(f["run_time"], utc=True)
    f["day_end"] = _day_end(f["valid_time"])
    instant = f["step_type"] == "instant"
    keys = ["model", "site_id", "member", "run_time", "day_end"]

    def pick(mask: pd.Series, column: str) -> pd.DataFrame:
        return f.loc[mask, keys + ["valid_time", "value"]].rename(columns={"value": column})

    t2 = pick((f["short_name"] == "2t") & instant, "t_k")  # NOAA skin temperature is "t", not "2t"
    td = pick((f["short_name"] == "2d") & instant, "td_k")
    rh = pick((f["short_name"] == "2r") & instant, "rh")
    inst = t2.merge(td, on=keys + ["valid_time"], how="left").merge(rh, on=keys + ["valid_time"], how="left")
    inst["t_c"] = inst["t_k"] - KELVIN
    from_dew = rh_from_dewpoint(inst["t_c"], inst["td_k"] - KELVIN)
    inst["rh"] = inst["rh"].where(inst["rh"].notna(), from_dew).clip(upper=100.0)
    ea_dew = sat_vapour_pressure_kpa(inst["td_k"] - KELVIN)
    inst["ea"] = np.where(inst["td_k"].notna(), ea_dew, inst["rh"] / 100.0 * sat_vapour_pressure_kpa(inst["t_c"]))

    u = pick((f["short_name"] == "10u") & instant, "u")
    v = pick((f["short_name"] == "10v") & instant, "v")
    wind = u.merge(v, on=keys + ["valid_time"], how="inner")
    wind["speed"], _ = wind_from_components(wind["u"], wind["v"])

    out = inst.groupby(keys).agg(t_inst_max=("t_c", "max"), t_inst_min=("t_c", "min"), rh_mean_pct=("rh", "mean"),
                                 rh_min_pct=("rh", "min"), rh_max_pct=("rh", "max"), ea_kpa=("ea", "mean"))
    period = f["step_type"].isin(["max", "min"])
    tx = f[f["short_name"].isin(TMAX_NAMES) & period].groupby(keys)["value"].max() - KELVIN
    tn = f[f["short_name"].isin(TMIN_NAMES) & period].groupby(keys)["value"].min() - KELVIN
    out = out.join(tx.rename("t_per_max"), how="outer").join(tn.rename("t_per_min"), how="outer")
    out["tmax_c"] = out[["t_inst_max", "t_per_max"]].max(axis=1)
    out["tmin_c"] = out[["t_inst_min", "t_per_min"]].min(axis=1)

    w = wind.groupby(keys).agg(wind_mean_ms=("speed", "mean"), wind_max_ms=("speed", "max"), u=("u", "mean"), v=("v", "mean"))
    w["wind_dir_deg"] = wind_from_components(w["u"], w["v"])[1]
    out = out.join(w[["wind_mean_ms", "wind_max_ms", "wind_dir_deg"]], how="outer")
    gust = f[f["short_name"].isin(GUST_NAMES)].groupby(keys)["value"].max().rename("gust_max_ms")
    sp = f[(f["short_name"] == "sp") & instant].groupby(keys)["value"].mean().div(1000).rename("pressure_kpa")
    out = out.join(gust, how="outer").join(sp, how="outer")
    day_cloud = f["short_name"].isin(CLOUD_NAMES) & instant & f["valid_time"].dt.hour.isin(DAYTIME_UTC_HOURS)
    if day_cloud.any():
        cl = f[day_cloud]
        pct = np.where(cl["units"].astype(str).str.contains("%"), cl["value"], cl["value"] * 100.0) \
            if "units" in cl else cl["value"] * 100.0
        out = out.join(cl.assign(pct=pct).groupby(keys)["pct"].mean().clip(0, 100).rename("cloud_pct"), how="outer")
    else:
        out["cloud_pct"] = np.nan

    rad_rows = []
    rad = f[f["short_name"].isin(RADIATION_NAMES)]
    for (model, site, member, run), g in rad.groupby(["model", "site_id", "member", "run_time"]):
        parts = deaccumulate(g)
        if parts.empty:
            continue
        parts["day_end"] = _day_end(run + pd.to_timedelta(parts["end_step"], unit="h"))
        day = parts.assign(hours=parts["end_step"] - parts["start_step"]).groupby("day_end").agg(
            rs=("total", "sum"), hours=("hours", "sum"))
        for day_end, r in day.iterrows():
            rad_rows.append({"model": model, "site_id": site, "member": member, "run_time": run, "day_end": day_end,
                             "rs_mj_m2": max(0.0, r.rs / 1e6), "rs_hours": int(r.hours)})
    if rad_rows:
        out = out.join(pd.DataFrame(rad_rows).set_index(keys), how="outer")
    else:
        out["rs_mj_m2"], out["rs_hours"] = np.nan, 0

    out = out.reset_index()
    out["day_start"] = out["day_end"] - DAY
    out["wind_dir_compass"] = [compass16(d) for d in out["wind_dir_deg"]]
    complete = (out["rs_hours"].fillna(0) >= 24)
    et0 = []
    for r, ok in zip(out.itertuples(), complete):
        lat = lat_by_site.get(r.site_id)
        if not ok or lat is None:
            et0.append(float("nan"))
            continue
        et0.append(et0_fao56(r.tmax_c, r.tmin_c, r.ea_kpa, float(wind_2m(r.wind_mean_ms)) if np.isfinite(r.wind_mean_ms) else float("nan"),
                             r.rs_mj_m2, lat, int(r.day_start.day_of_year), r.pressure_kpa))
    out["et0_mm"] = et0
    return out.reindex(columns=DAILY_COLUMNS).sort_values(["model", "site_id", "member", "day_end"]).reset_index(drop=True)


#: Atmospheric drying potential from daily ET0 (mm/day), CHG-1057 (user feedback 2026-12-01): proposed
#: operational thresholds, not published universal drying-condition thresholds. Classes describe the
#: weather's evaporative demand only; rain does not change them (a rainy day is flagged separately).
#: (lower bound mm/day, class, interpretation); a value on a boundary takes the upper class.
DRYING_BANDS = [(0.0, "Low", "Relatively low evaporative demand"), (2.0, "Moderate", "Moderate evaporative demand"),
                (4.0, "High", "High evaporative demand"), (6.0, "Very high", "Very high evaporative demand")]
#: A day is "wet" when the probability of at least RAIN_DAY_MM is at least WET_CHANCE (flag only).
#: 2.5 mm/day is the IMD rainy-day threshold.
RAIN_DAY_MM = 2.5
WET_CHANCE = 0.5


def drying_class(et0_mm: float, rain_chance: float | None = None) -> str | None:
    """'Low' (ET0 < 2 mm/day), 'Moderate' (2-4), 'High' (4-6) or 'Very high' (>= 6); None if ET0 is NaN.

    ``rain_chance`` is accepted for compatibility and not used: since CHG-1057 rain no longer forces
    a class, because evaporative demand does not depend on it; the bulletin flags rainy days instead.
    """
    if et0_mm is None or not np.isfinite(et0_mm):
        return None
    return [name for low, name, _ in DRYING_BANDS if et0_mm >= low][-1] if et0_mm >= 0 else DRYING_BANDS[0][1]


#: CHG-1022: the bulletin's humidity, ET0 and drying class come from the ECMWF main run only. GFS
#: 2 m humidity was 23-52 points too dry over the northern plains against 13 airports' METARs (day-1
#: forecasts, 15-24 Nov 2026; evidence in <EWS_DATA_DIR>/experiments/rh_check_20261125/), so GFS
#: and GEFS (same model) give ranges for temperature and wind only.
HEADLINE_MODEL = "ifs_oper_sfc"
GEFS_RANGE_FIELDS = ("tmax_c", "tmin_c", "wind_mean_ms", "gust_max_ms")


def bulletin_weather(headline: pd.DataFrame, gefs_daily: pd.DataFrame | None = None,
                     rain_chance: pd.DataFrame | None = None) -> pd.DataFrame:
    """Per site and day: ECMWF main-run weather, GEFS 10-90 % ranges for temperature and wind, drying class.

    ``headline`` is :func:`daily_weather` of the ECMWF main run (model ``ifs_oper_sfc``);
    ``gefs_daily`` is :func:`daily_weather` of GEFS (its humidity and ET0 are never used);
    ``rain_chance`` has ``site_id, day_end, rain_chance`` (0-1) for the drying override.
    """
    models = set(headline["model"].unique()) if len(headline) else {HEADLINE_MODEL}
    if models != {HEADLINE_MODEL}:
        raise ValueError(f"headline weather must come from {HEADLINE_MODEL}, got {sorted(models)}")
    out = headline.drop(columns=["model", "member"]).copy()
    if gefs_daily is not None and len(gefs_daily):
        rng = member_summary(gefs_daily, list(GEFS_RANGE_FIELDS))
        keep = ["site_id", "day_end", "members"] + [f"{c}_p{q}" for c in GEFS_RANGE_FIELDS for q in (10, 90)]
        rng = rng[keep].rename(columns={"members": "gefs_members", **{f"{c}_p{q}": f"gefs_{c}_p{q}"
                                                                      for c in GEFS_RANGE_FIELDS for q in (10, 90)}})
        out = out.merge(rng, on=["site_id", "day_end"], how="left")
    if rain_chance is not None and len(rain_chance):
        out = out.merge(rain_chance[["site_id", "day_end", "rain_chance"]], on=["site_id", "day_end"], how="left")
    else:
        out["rain_chance"] = np.nan
    out["drying"] = [drying_class(e, c) for e, c in zip(out["et0_mm"], out["rain_chance"])]
    return out


def member_summary(daily: pd.DataFrame, columns: list[str] | None = None,
                   quantiles: tuple[float, float] = (0.1, 0.9)) -> pd.DataFrame:
    """Median and the 10th/90th percentiles across members per model, site and day.

    Columns are named ``<field>_p50``, ``<field>_p10``, ``<field>_p90``; ``members`` counts the
    members with a value for the first field. NaN members are skipped.
    """
    columns = columns or list(GEFS_RANGE_FIELDS)
    g = daily.groupby(["model", "site_id", "run_time", "day_start", "day_end"])
    parts = [g[columns[0]].count().rename("members")]
    for c in columns:
        parts += [g[c].median().rename(f"{c}_p50"), g[c].quantile(quantiles[0]).rename(f"{c}_p{int(quantiles[0] * 100)}"),
                  g[c].quantile(quantiles[1]).rename(f"{c}_p{int(quantiles[1] * 100)}")]
    return pd.concat(parts, axis=1).reset_index()
