"""Hot-season hindcast check of the forecast WBGT (CHG-1061, study; not part of the daily job).

Question: is daily peak outdoor WBGT from the ECMWF main forecast (:mod:`early_warning.wbgt`)
accurate enough on days 1-6 to publish, and does it need a bias correction?

Data
    * Forecast: past ECMWF open-data 12 UTC runs (0.25 deg, from the Google/AWS mirrors), only the
      six WBGT inputs (``2t, 2d, 10u, 10v, sp, ssrd``), steps 3-144 h every 3 h plus 150 and 156 h,
      sampled at the 36 units' nearest grid points with the job's own decoder. About 241 MB of
      download and 100 s per run (measured 2026-12-02 on 2025-04-15 12 UTC); the GRIB files are
      deleted after decoding, only the sampled table is kept.
    * Reference: ERA5 hourly (Copernicus CDS, ``reanalysis-era5-single-levels``) at the same 0.25 deg
      grid points: ``2t, 2d, 10u, 10v, sp, ssrd`` and ``fdir`` (direct solar radiation, so the
      Erbs direct-fraction estimate can be tested too). GRIB, one calendar month per request
      (CDS expands year x month x day as a cross product), decoded with eccodes. ERA5 is a
      reanalysis, not observed WBGT: it is the reference the IRT outdoor WBGT work used, and the
      inputs it shares with stations (T, Td, wind) are checked separately.

Outputs under ``<EWS_DATA_DIR>/experiments/wbgt_hindcast/``:
    ``forecast_units/model=ifs_oper_sfc/run=<R>.parquet`` (long format, as the daily job),
    ``fetch_log.csv`` (run, seconds, MB, status) and ``era5/sites_<YYYYMM>.parquet``.

Examples:
    python -m early_warning.wbgt_hindcast fetch --start 2025-03-01 --end 2025-06-30      # plan only
    python -m early_warning.wbgt_hindcast fetch --start 2025-03-01 --end 2025-06-30 --apply
    python -m early_warning.wbgt_hindcast era5 --start 2025-03-01 --end 2025-07-07 --apply
"""
from __future__ import annotations

import argparse
import csv
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from .config import DATA_DIR, UNITS_CSV

ROOT = DATA_DIR / "experiments" / "wbgt_hindcast"
PARAMS = {"2t", "2d", "10u", "10v", "sp", "ssrd"}
STEPS = list(range(3, 145, 3)) + [150, 156]


def runs_between(start: str, end: str) -> list[datetime]:
    """12 UTC runs from ``start`` to ``end`` inclusive (YYYY-MM-DD)."""
    return [d.to_pydatetime().replace(tzinfo=timezone.utc) + pd.Timedelta(hours=12).to_pytimedelta()
            for d in pd.date_range(start, end, freq="D")]


def _unit_path(root: Path, run: datetime) -> Path:
    return root / "forecast_units" / "model=ifs_oper_sfc" / f"run={run:%Y%m%d%H}.parquet"


def fetch_run(run: datetime, root: Path = ROOT) -> dict:
    """Fetch, decode and save one run's WBGT inputs; deletes the run's raw GRIB afterwards."""
    from . import fetch_current as fc
    from .sites import load_sites

    out = _unit_path(root, run)
    if out.exists():
        return {"run": f"{run:%Y%m%d%H}", "status": "exists", "seconds": 0, "mb": 0}
    raw = root / "raw"
    fc.RAW_ECMWF = raw / "ecmwf"  # keep hindcast GRIB away from the daily job's raw folder
    sites = load_sites(UNITS_CSV)
    t0 = time.time()
    try:
        with ThreadPoolExecutor(max_workers=3) as pool:
            infos = list(pool.map(lambda h: fc._ecmwf_step(run, "oper", h, PARAMS, ".sfc")[1], STEPS))
        rows = []
        for h in STEPS:
            rows += fc.decode_long(fc.RAW_ECMWF / f"run={run:%Y%m%d%H}" / "oper" / f"{h}h.sfc.grib2",
                                   "ifs_oper_sfc", run, sites)
        frame = pd.DataFrame(rows)
        missing = PARAMS - set(frame["short_name"])
        if missing:
            raise RuntimeError(f"run has no {sorted(missing)}")
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_suffix(".parquet.part")
        frame.to_parquet(tmp, index=False)
        tmp.replace(out)
        status, mb = "ok", sum(i["bytes"] for i in infos) / 1e6
    except Exception as exc:  # recorded and skipped; a rerun retries it
        status, mb = f"failed: {exc}"[:300], 0
    finally:
        shutil.rmtree(fc.RAW_ECMWF / f"run={run:%Y%m%d%H}", ignore_errors=True)
    return {"run": f"{run:%Y%m%d%H}", "status": status, "seconds": round(time.time() - t0), "mb": round(mb)}


#: Day 7 extension (2026-12-02): the 6-hourly steps of day 7 of a 12 UTC run and the 6 h max temperature.
DAY7_STEPS = [162, 168, 174, 180]
DAY7_PARAMS = PARAMS | {"mx2t6"}


def fetch_day7(run: datetime, root: Path = ROOT) -> dict:
    """Add day 7's steps (and mx2t6 at 150-180 h) to an existing hindcast run table, once."""
    from . import fetch_current as fc
    from .sites import load_sites

    out = _unit_path(root, run)
    if not out.exists():
        return {"run": f"{run:%Y%m%d%H}", "status": "no base run", "seconds": 0, "mb": 0}
    base = pd.read_parquet(out)
    if (base["short_name"] == "mx2t6").any():
        return {"run": f"{run:%Y%m%d%H}", "status": "exists", "seconds": 0, "mb": 0}
    fc.RAW_ECMWF = root / "raw" / "ecmwf"
    sites = load_sites(UNITS_CSV)
    t0 = time.time()
    jobs = [(h, DAY7_PARAMS) for h in DAY7_STEPS] + [(h, {"mx2t6"}) for h in (150, 156)]
    try:
        with ThreadPoolExecutor(max_workers=3) as pool:
            infos = list(pool.map(lambda j: fc._ecmwf_step(run, "oper", j[0], j[1], ".sfc")[1], jobs))
        rows = []
        for h, _ in jobs:
            rows += fc.decode_long(fc.RAW_ECMWF / f"run={run:%Y%m%d%H}" / "oper" / f"{h}h.sfc.grib2",
                                   "ifs_oper_sfc", run, sites)
        new = pd.DataFrame(rows)
        new = new[~((new["short_name"] != "mx2t6") & new["end_step"].isin([150, 156]))]  # already in base
        merged = pd.concat([base, new], ignore_index=True)
        tmp = out.with_suffix(".parquet.part")
        merged.to_parquet(tmp, index=False)
        tmp.replace(out)
        status, mb = "ok", sum(i["bytes"] for i in infos) / 1e6
    except Exception as exc:
        status, mb = f"failed: {exc}"[:300], 0
    finally:
        shutil.rmtree(fc.RAW_ECMWF / f"run={run:%Y%m%d%H}", ignore_errors=True)
    return {"run": f"{run:%Y%m%d%H}", "status": status, "seconds": round(time.time() - t0), "mb": round(mb)}


# ---------------------------------------------------------------- ERA5 reference
ERA5_DATASET = "reanalysis-era5-single-levels"
ERA5_VARIABLES = ["2m_temperature", "2m_dewpoint_temperature", "10m_u_component_of_wind",
                  "10m_v_component_of_wind", "surface_pressure", "surface_solar_radiation_downwards",
                  "total_sky_direct_solar_radiation_at_surface"]


def era5_area(sites, margin: float = 0.5) -> list[float]:
    """CDS ``area`` [N, W, S, E] covering the sites with a margin, snapped outward to 0.25 deg."""
    import math

    lats, lons = [s.latitude for s in sites], [s.longitude for s in sites]
    up = lambda x: math.ceil(x * 4) / 4
    down = lambda x: math.floor(x * 4) / 4
    return [up(max(lats) + margin), down(min(lons) - margin), down(min(lats) - margin), up(max(lons) + margin)]


def era5_request(month: pd.Timestamp, area: list[float], last_day: int | None = None) -> dict:
    """One calendar month (or its first ``last_day`` days), all hours, GRIB. A single month per
    request: CDS expands year x month x day as a cross product."""
    days = range(1, (last_day or month.days_in_month) + 1)
    return {"product_type": ["reanalysis"], "variable": ERA5_VARIABLES, "year": [f"{month.year}"],
            "month": [f"{month.month:02d}"], "day": [f"{d:02d}" for d in days],
            "time": [f"{h:02d}:00" for h in range(24)], "data_format": "grib", "download_format": "unarchived",
            "area": area}


def decode_era5(path: Path, sites) -> pd.DataFrame:
    """Nearest-grid-point values of an ERA5 GRIB file: ``site_id, short_name, valid_time, value``
    (instant fields at their time; ssrd/fdir in J m-2 over the hour ENDING at ``valid_time``)."""
    import eccodes

    rows, near = [], {}
    with open(path, "rb") as fh:
        while (gid := eccodes.codes_grib_new_from_file(fh)) is not None:
            try:
                key = tuple(eccodes.codes_get(gid, k) for k in ("Ni", "Nj", "latitudeOfFirstGridPointInDegrees",
                                                                "longitudeOfFirstGridPointInDegrees"))
                if key not in near:
                    near[key] = [eccodes.codes_grib_find_nearest(gid, s.latitude, s.longitude)[0] for s in sites]
                vals = eccodes.codes_get_double_elements(gid, "values", [int(n.index) for n in near[key]])
                name = eccodes.codes_get(gid, "shortName")
                vd, vt = eccodes.codes_get(gid, "validityDate"), eccodes.codes_get(gid, "validityTime")
            finally:
                eccodes.codes_release(gid)
            valid = pd.Timestamp(f"{vd} {vt:04d}", tz="UTC")
            for s, n, v in zip(sites, near[key], vals):
                rows.append((s.site_id, name, valid, float(v), float(n.lat), float(n.lon)))
    return pd.DataFrame(rows, columns=["site_id", "short_name", "valid_time", "value", "grid_lat", "grid_lon"])


def era5_as_forecast(era5: pd.DataFrame) -> pd.DataFrame:
    """ERA5 rows in the forecast long format :mod:`early_warning.wbgt` reads: one pseudo-run from
    the first hour, instants as steps, and each hour's ssrd as its own 1 h accumulation."""
    e = era5.copy()
    t0 = e["valid_time"].min().floor("D")
    e["end_step"] = ((e["valid_time"] - t0) / pd.Timedelta(hours=1)).round().astype(int)
    acc = e["short_name"].isin(["ssrd", "fdir"])
    e["step_type"] = ["accum" if a else "instant" for a in acc]
    e["start_step"] = e["end_step"].where(~acc, e["end_step"] - 1)
    e["member"] = 0
    return e


def fetch_era5(start: str, end: str, root: Path = ROOT, apply: bool = False) -> list[Path]:
    """Download ERA5 month by month for the units' box and decode to ``era5/sites_<YYYYMM>.parquet``."""
    from .sites import load_sites

    sites = load_sites(UNITS_CSV)
    area = era5_area(sites)
    first, last = pd.Timestamp(start), pd.Timestamp(end)
    out = []
    for month in pd.date_range(first.replace(day=1), last, freq="MS"):
        last_day = last.day if (month.year, month.month) == (last.year, last.month) else None
        target = root / "era5" / f"sites_{month:%Y%m}.parquet"
        req = era5_request(month, area, last_day)
        print(f"{month:%Y-%m}: days 1-{len(req['day'])}, area {area}, {'on disk' if target.exists() else 'to fetch'}")
        if target.exists() or not apply:
            out.append(target)
            continue
        import cdsapi

        grib = root / "era5" / f"{month:%Y%m}.grib"
        grib.parent.mkdir(parents=True, exist_ok=True)
        t0 = time.time()
        cdsapi.Client(quiet=True).retrieve(ERA5_DATASET, req).download(str(grib))
        frame = decode_era5(grib, sites)
        if set(frame["short_name"]) != {"2t", "2d", "10u", "10v", "sp", "ssrd", "fdir"}:
            raise RuntimeError(f"{grib.name}: unexpected fields {sorted(set(frame['short_name']))}")
        frame.to_parquet(target, index=False)
        grib.unlink()
        print(f"  {len(frame)} rows in {time.time() - t0:.0f} s -> {target}")
        out.append(target)
    return out


# ---------------------------------------------------------------- scoring
LEADS = range(1, 8)  # day 7 added 2026-12-02 (6-hourly, mx2t6 pin)
QUANTILES = (0.10, 0.50, 0.90, 0.99)


def reference_daily(era5: pd.DataFrame, sites: dict[str, tuple[float, float]]) -> pd.DataFrame:
    """Daily peak WBGT from ERA5 per site, three ways:

    * ``ref_erbs``: hourly ERA5 inputs, direct fraction from Erbs (the forecast's method), so
      forecast minus this is the forecast's own error;
    * ``ref_fdir``: hourly ERA5 inputs, direct fraction from ERA5's ``fdir``/``ssrd`` (tests Erbs);
    * ``ref_3h``: ERA5 thinned to the forecast's 3-hourly instants and 3 h radiation intervals,
      Erbs (``ref_3h - ref_erbs`` is the cost of 3-hourly steps alone).
    """
    from . import wbgt

    out = []
    for sid, e in era5.groupby("site_id"):
        if sid not in sites:
            continue
        lat, lon = sites[sid]
        f = era5_as_forecast(e)
        inputs = ["t_c", "rh_pct", "pressure_hpa", "wind_10m_ms", "ssrd_w_m2", "fdir", "cossza"]

        h = wbgt.hourly_wbgt(f, lat, lon)
        d_erbs = wbgt.daily_wbgt(h, max_gap_h=1.0)

        fd = e[e["short_name"] == "fdir"].set_index("valid_time")["value"]
        ss = e[e["short_name"] == "ssrd"].set_index("valid_time")["value"]
        hour_end = pd.to_datetime(h["time"], utc=True).dt.ceil("h")
        frac = (fd / ss.where(ss > 0)).clip(0, 1).reindex(hour_end).to_numpy()
        h2 = h.copy()
        h2["fdir"] = pd.Series(frac).fillna(0.0).where(h2["ssrd_w_m2"] > 0, 0.0).to_numpy()
        h2["wbgt_c"] = wbgt.liljegren_wbgt_c(*(h2[c].to_numpy() for c in inputs))
        d_fdir = wbgt.daily_wbgt(h2, max_gap_h=1.0)

        # 3-hourly thinning: instants at 00, 03, ... UTC; ssrd re-accumulated over 3 h from 00 UTC
        e3 = e[e["valid_time"].dt.hour % 3 == 0].copy()
        e3 = e3[~e3["short_name"].isin(["ssrd", "fdir"])]
        grp = ss.groupby(ss.index.ceil("3h"))
        s3 = grp.sum()[grp.count() == 3]  # complete 3 h intervals only
        s3 = s3[s3.index.isin(e3["valid_time"])]
        e3 = pd.concat([e3, pd.DataFrame({"site_id": sid, "short_name": "ssrd", "valid_time": s3.index,
                                          "value": s3.to_numpy()})], ignore_index=True)
        f3 = era5_as_forecast(e3)
        acc = f3["short_name"] == "ssrd"
        f3.loc[acc, "start_step"] = f3.loc[acc, "end_step"] - 3
        d_3h = wbgt.daily_wbgt(wbgt.hourly_wbgt(f3, lat, lon), max_gap_h=3.0)

        d = d_erbs[["day_start", "day_end", "wbgt_max_c"]].rename(columns={"wbgt_max_c": "ref_erbs"})
        d = d.merge(d_fdir[["day_end", "wbgt_max_c"]].rename(columns={"wbgt_max_c": "ref_fdir"}), on="day_end", how="left")
        d = d.merge(d_3h[["day_end", "wbgt_max_c"]].rename(columns={"wbgt_max_c": "ref_3h"}), on="day_end", how="left")
        out.append(d.assign(site_id=sid))
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def forecast_daily(units_dir: Path, sites: dict[str, tuple[float, float]]) -> pd.DataFrame:
    """Daily peak WBGT of every hindcast run with its lead in days (day 1 = the day after the run)."""
    from . import wbgt

    out = []
    for p in sorted((units_dir / "model=ifs_oper_sfc").glob("run=*.parquet")):
        run = pd.Timestamp(p.stem.split("=")[1][:8], tz="UTC")
        d = wbgt.site_daily_wbgt(pd.read_parquet(p), sites)
        d["lead"] = ((d["day_start"] - run) / pd.Timedelta(days=1)).round().astype(int)
        out.append(d[d["lead"].isin(LEADS)].assign(run=run))
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def score(paired: pd.DataFrame, ref: str = "ref_erbs") -> pd.DataFrame:
    """Per lead: n, bias, MAE, RMSE, band agreement, and detection of >= 30 and >= 32 deg C days."""
    from .wbgt import wbgt_band

    rows = []
    for lead, g in paired.dropna(subset=["wbgt_max_c", ref]).groupby("lead"):
        err = g["wbgt_max_c"] - g[ref]
        fb, rb = g["wbgt_max_c"].map(wbgt_band), g[ref].map(wbgt_band)
        row = {"lead": lead, "n": len(g), "bias": err.mean(), "mae": err.abs().mean(),
               "rmse": float((err ** 2).mean() ** 0.5), "band_agree": (fb == rb).mean(),
               "band_within_one": (abs(fb.map(BAND_RANK) - rb.map(BAND_RANK)) <= 1).mean()}
        for thr in (30.0, 32.0):
            obs, fc = g[ref] >= thr, g["wbgt_max_c"] >= thr
            hits = int((obs & fc).sum())
            row[f"n_obs_ge{thr:.0f}"] = int(obs.sum())
            row[f"pod_ge{thr:.0f}"] = hits / obs.sum() if obs.sum() else float("nan")
            row[f"far_ge{thr:.0f}"] = (fc & ~obs).sum() / fc.sum() if fc.sum() else float("nan")
        for q in QUANTILES:
            row[f"q{int(q * 100)}_diff"] = g["wbgt_max_c"].quantile(q) - g[ref].quantile(q)
        rows.append(row)
    return pd.DataFrame(rows)


def _md(df: pd.DataFrame) -> str:
    """A plain markdown table (no tabulate dependency)."""
    head = "| " + " | ".join(map(str, df.columns)) + " |\n|" + "---|" * len(df.columns) + "\n"
    return head + "".join("| " + " | ".join(map(str, r)) + " |\n" for r in df.itertuples(index=False))


BAND_RANK = {"Low": 0, "Moderate": 1, "High": 2, "Very high": 3, "Extreme": 4}


def run_score(root: Path = ROOT) -> Path:
    """Pair forecast and ERA5 daily peaks, write CSVs and a short markdown summary; returns its path."""
    from .config import UNITS_CSV as _U
    from .sites import load_sites

    sites = {s.site_id: (s.latitude, s.longitude) for s in load_sites(_U)}
    era5 = pd.concat([pd.read_parquet(p) for p in sorted((root / "era5").glob("sites_*.parquet"))], ignore_index=True)
    era5["valid_time"] = pd.to_datetime(era5["valid_time"], utc=True)
    rep = root / "report"
    rep.mkdir(parents=True, exist_ok=True)
    ref = reference_daily(era5, sites)
    ref.to_csv(rep / "reference_daily.csv", index=False)
    fc = forecast_daily(root / "forecast_units", sites)
    paired = fc.merge(ref, on=["site_id", "day_start", "day_end"], how="inner")
    paired.to_csv(rep / "paired_daily.csv", index=False)
    s = score(paired)
    s.to_csv(rep / "score_by_lead.csv", index=False)
    by_site = (paired[paired["lead"] <= 3].assign(err=lambda x: x["wbgt_max_c"] - x["ref_erbs"])
               .groupby("site_id")["err"].agg(["count", "mean", lambda e: e.abs().mean()]))
    by_site.columns = ["n", "bias", "mae"]
    by_site.sort_values("bias").to_csv(rep / "bias_by_site_lead1to3.csv")
    r = ref.dropna(subset=["ref_erbs", "ref_fdir", "ref_3h"])
    method = {"erbs_minus_true_fdir": (r["ref_erbs"] - r["ref_fdir"]).describe().to_dict(),
              "three_hourly_minus_hourly": (r["ref_3h"] - r["ref_erbs"]).describe().to_dict()}
    pd.DataFrame(method).to_csv(rep / "method_effects.csv")
    md = rep / "summary.md"
    md.write_text("# Forecast WBGT hindcast (CHG-1061)\n\n"
                  f"Runs: {fc['run'].nunique() if len(fc) else 0}; paired site-days: {len(paired)}.\n\n"
                  "## Forecast minus ERA5 (same method), by lead day\n\n" + _md(s.round(3))
                  + "\n\n## Method effects in ERA5 (deg C)\n\n" + _md(pd.DataFrame(method).round(3).reset_index())
                  + "\n\n## Site bias, lead days 1-3\n\n" + _md(by_site.round(2).reset_index()) + "\n")
    return md


# ---------------------------------------------------------------- station input check (ISD-Lite)
ISD_HISTORY = "https://noaa-isd-pds.s3.amazonaws.com/isd-history.csv"  # NCEI pub/ redirects to this bucket
ISD_LITE = "https://noaa-isd-pds.s3.amazonaws.com/isd-lite/data/{year}/{usaf}-{wban}-{year}.gz"
STATION_MAX_KM = 50.0
#: UTC hours compared: 06 and 09 UTC = 11:30 and 14:30 IST, around the daily WBGT peak.
CHECK_HOURS_UTC = (6, 9)


def parse_isd_lite(text: str) -> pd.DataFrame:
    """ISD-Lite rows -> ``valid_time, t_c, td_c, wind_ms`` (missing -9999 -> NaN; values x10 in the file)."""
    rows = []
    for line in text.splitlines():
        p = line.split()
        if len(p) < 9:
            continue
        y, m, d, h = map(int, p[:4])
        vals = [None if int(x) == -9999 else int(x) / 10.0 for x in (p[4], p[5], p[8])]
        rows.append((pd.Timestamp(year=y, month=m, day=d, hour=h, tz="UTC"), *vals))
    return pd.DataFrame(rows, columns=["valid_time", "t_c", "td_c", "wind_ms"]).astype(
        {"t_c": float, "td_c": float, "wind_ms": float})


def pair_stations(sites, history: pd.DataFrame, year: int) -> dict[str, dict]:
    """site_id -> nearest airport station (ICAO starting 'V') within 50 km reporting through ``year``."""
    from .verify_day1 import km

    h = history[history["ICAO"].astype(str).str.startswith("V") & (history["CTRY"] == "IN")
                & (history["END"] >= int(f"{year}0701")) & history["LAT"].notna()]
    out = {}
    for s in sites:
        d = h.apply(lambda r: km(s.latitude, s.longitude, r["LAT"], r["LON"]), axis=1)
        if len(d) and d.min() <= STATION_MAX_KM:
            r = h.loc[d.idxmin()]
            out[s.site_id] = {"icao": r["ICAO"], "name": r["STATION NAME"], "km": round(float(d.min())),
                              "usaf": str(r["USAF"]), "wban": f"{int(r['WBAN']):05d}"}
    return out


def fetch_stations(root: Path = ROOT, year: int = 2025) -> pd.DataFrame:
    """Download ISD-Lite for each site's nearest airport; ``stations/obs_<year>.parquet``."""
    import gzip
    import io

    import requests

    from .sites import load_sites

    target = root / "stations" / f"obs_{year}.parquet"
    if target.exists():
        return pd.read_parquet(target)
    sites = load_sites(UNITS_CSV)
    hist = pd.read_csv(io.StringIO(requests.get(ISD_HISTORY, timeout=120).text), dtype={"USAF": str})
    pairs = pair_stations(sites, hist, year)
    frames = []
    for sid, st in pairs.items():
        r = requests.get(ISD_LITE.format(year=year, usaf=st["usaf"], wban=st["wban"]), timeout=120)
        if r.status_code != 200:
            print(f"{sid}: {st['icao']} no ISD-Lite {year} (HTTP {r.status_code})")
            continue
        obs = parse_isd_lite(gzip.decompress(r.content).decode())
        frames.append(obs.assign(site_id=sid, icao=st["icao"], station_km=st["km"]))
        print(f"{sid}: {st['icao']} {st['name']} ({st['km']} km), {len(obs)} reports")
    out = pd.concat(frames, ignore_index=True)
    target.parent.mkdir(parents=True, exist_ok=True)
    out.to_parquet(target, index=False)
    return out


def station_check(root: Path = ROOT) -> pd.DataFrame:
    """Forecast (by lead) and ERA5 minus station for T, Td and wind at CHECK_HOURS_UTC."""
    obs = pd.read_parquet(root / "stations" / "obs_2025.parquet")
    obs = obs[obs["valid_time"].dt.hour.isin(CHECK_HOURS_UTC)]
    era5 = pd.concat([pd.read_parquet(p) for p in sorted((root / "era5").glob("sites_*.parquet"))], ignore_index=True)
    era5["valid_time"] = pd.to_datetime(era5["valid_time"], utc=True)

    def wide(frame: pd.DataFrame) -> pd.DataFrame:
        w = frame[frame["short_name"].isin(["2t", "2d", "10u", "10v"])].pivot_table(
            index=["site_id", "valid_time"], columns="short_name", values="value").reset_index()
        return w.assign(t_c=w["2t"] - 273.15, td_c=w["2d"] - 273.15, wind_ms=np.hypot(w["10u"], w["10v"]))

    e = wide(era5)[["site_id", "valid_time", "t_c", "td_c", "wind_ms"]]
    rows = []
    for p in sorted((root / "forecast_units" / "model=ifs_oper_sfc").glob("run=*.parquet")):
        run = pd.Timestamp(p.stem.split("=")[1][:8], tz="UTC")
        f = wide(pd.read_parquet(p).assign(valid_time=lambda x: pd.to_datetime(x["valid_time"], utc=True)))
        f = f[f["valid_time"].dt.hour.isin(CHECK_HOURS_UTC)]
        f["lead"] = ((f["valid_time"].dt.floor("D") - run) / pd.Timedelta(days=1)).round().astype(int)
        rows.append(f[f["lead"].isin(LEADS)][["site_id", "valid_time", "lead", "t_c", "td_c", "wind_ms"]])
    fc = pd.concat(rows, ignore_index=True)
    m = obs.merge(fc, on=["site_id", "valid_time"], suffixes=("_obs", "_fc")).merge(
        e.rename(columns={"t_c": "t_c_era5", "td_c": "td_c_era5", "wind_ms": "wind_ms_era5"}), on=["site_id", "valid_time"])
    out = []
    for lead, g in m.groupby("lead"):
        row = {"lead": lead, "n": len(g)}
        for v in ("t_c", "td_c", "wind_ms"):
            row[f"{v}_fc_bias"] = (g[f"{v}_fc"] - g[f"{v}_obs"]).mean()
            row[f"{v}_fc_mae"] = (g[f"{v}_fc"] - g[f"{v}_obs"]).abs().mean()
            row[f"{v}_era5_bias"] = (g[f"{v}_era5"] - g[f"{v}_obs"]).mean()
        out.append(row)
    res = pd.DataFrame(out)
    (root / "report").mkdir(parents=True, exist_ok=True)
    res.to_csv(root / "report" / "station_input_check.csv", index=False)
    m.to_csv(root / "report" / "station_pairs.csv", index=False)
    return res


#: Station-anchored comparison window: instants 05:30-09:30 UTC = 11:00-15:00 IST (whole IST hours).
WINDOW_UTC = ("05:30", "09:30")


def _window_peak(hourly: pd.DataFrame, col: str = "wbgt_c") -> pd.DataFrame:
    """Daily max of ``col`` over WINDOW_UTC instants; only days with all five instants finite."""
    h = hourly.assign(time=pd.to_datetime(hourly["time"], utc=True))
    hhmm = h["time"].dt.strftime("%H:%M")
    w = h[(hhmm >= WINDOW_UTC[0]) & (hhmm <= WINDOW_UTC[1])].assign(day_start=lambda x: x["time"].dt.floor("D"))
    g = w.groupby("day_start")[col].agg(["max", "count"])
    return g[g["count"] == 5]["max"].rename(col).reset_index()


def station_wbgt_check(root: Path = ROOT) -> pd.DataFrame:
    """Peak-window WBGT (11:00-15:00 IST) of the forecast, by lead, against a station-anchored value:
    Liljegren with the airport's T, Td and wind (hourly reports interpolated to hh:30; both
    neighbouring hours required) and ERA5's radiation (true direct fraction) and pressure. ERA5's
    own peak-window WBGT is scored against the same station value for comparison."""
    from . import wbgt
    from .sites import load_sites

    sites = {s.site_id: (s.latitude, s.longitude) for s in load_sites(UNITS_CSV)}
    obs = pd.read_parquet(root / "stations" / "obs_2025.parquet")
    era5 = pd.concat([pd.read_parquet(p) for p in sorted((root / "era5").glob("sites_*.parquet"))], ignore_index=True)
    era5["valid_time"] = pd.to_datetime(era5["valid_time"], utc=True)
    inputs = ["t_c", "rh_pct", "pressure_hpa", "wind_10m_ms", "ssrd_w_m2", "fdir", "cossza"]
    st_peaks, e_peaks = [], []
    for sid, o in obs.groupby("site_id"):
        lat, lon = sites[sid]
        e = era5[era5["site_id"] == sid]
        h = wbgt.hourly_inputs(era5_as_forecast(e), lat, lon)
        fd = e[e["short_name"] == "fdir"].set_index("valid_time")["value"]
        ss = e[e["short_name"] == "ssrd"].set_index("valid_time")["value"]
        hour_end = pd.to_datetime(h["time"], utc=True).dt.ceil("h")
        h["fdir"] = pd.Series((fd / ss.where(ss > 0)).clip(0, 1).reindex(hour_end).to_numpy()).fillna(0.0).where(
            h["ssrd_w_m2"] > 0, 0.0).to_numpy()
        h["wbgt_c"] = wbgt.liljegren_wbgt_c(*(h[c].to_numpy() for c in inputs))
        e_peaks.append(_window_peak(h).assign(site_id=sid).rename(columns={"wbgt_c": "era5"}))
        # station values at hh:30 from the two neighbouring whole-hour reports
        s = o.drop_duplicates("valid_time").set_index("valid_time")[["t_c", "td_c", "wind_ms"]].sort_index()
        t = pd.to_datetime(h["time"], utc=True)
        a, b = s.reindex(t.dt.floor("h")).to_numpy(), s.reindex(t.dt.ceil("h")).to_numpy()
        mid = (a + b) / 2.0  # NaN unless both reports exist
        hs = h.copy()
        hs["t_c"], hs["wind_10m_ms"] = mid[:, 0], mid[:, 2]
        hs["rh_pct"] = wbgt.rh_from_dewpoint(mid[:, 0], mid[:, 1])
        ok = np.isfinite(hs[inputs].to_numpy(dtype=float)).all(axis=1)
        hs["wbgt_c"] = np.nan
        hs.loc[ok, "wbgt_c"] = wbgt.liljegren_wbgt_c(*(hs.loc[ok, c].to_numpy() for c in inputs))
        st_peaks.append(_window_peak(hs).assign(site_id=sid).rename(columns={"wbgt_c": "station"}))
    st = pd.concat(st_peaks, ignore_index=True).merge(pd.concat(e_peaks, ignore_index=True), on=["site_id", "day_start"])

    fc_rows = []
    for p in sorted((root / "forecast_units" / "model=ifs_oper_sfc").glob("run=*.parquet")):
        run = pd.Timestamp(p.stem.split("=")[1][:8], tz="UTC")
        f = pd.read_parquet(p)
        for sid, g in f[f["site_id"].isin(st["site_id"].unique())].groupby("site_id"):
            pk = _window_peak(wbgt.hourly_wbgt(g, *sites[sid])).rename(columns={"wbgt_c": "forecast"})
            pk["lead"] = ((pk["day_start"] - run) / pd.Timedelta(days=1)).round().astype(int)
            fc_rows.append(pk[pk["lead"].isin(LEADS)].assign(site_id=sid))
    m = pd.concat(fc_rows, ignore_index=True).merge(st, on=["site_id", "day_start"])
    out = []
    for lead, g in m.groupby("lead"):
        row = {"lead": lead, "n": len(g), "sites": g["site_id"].nunique()}
        for name in ("forecast", "era5"):
            err = g[name] - g["station"]
            row[f"{name}_bias"], row[f"{name}_mae"] = err.mean(), err.abs().mean()
            row[f"{name}_band_agree"] = (g[name].map(wbgt.wbgt_band) == g["station"].map(wbgt.wbgt_band)).mean()
            row[f"{name}_q90_diff"] = g[name].quantile(0.9) - g["station"].quantile(0.9)
        obs30, fc30 = g["station"] >= 30, g["forecast"] >= 30
        row["n_station_ge30"], row["forecast_pod_ge30"] = int(obs30.sum()), (obs30 & fc30).sum() / max(1, obs30.sum())
        row["forecast_far_ge30"] = (fc30 & ~obs30).sum() / max(1, fc30.sum())
        out.append(row)
    res = pd.DataFrame(out)
    (root / "report").mkdir(parents=True, exist_ok=True)
    res.to_csv(root / "report" / "station_wbgt_check.csv", index=False)
    m.to_csv(root / "report" / "station_wbgt_pairs.csv", index=False)
    return res


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("fetch", help="past ECMWF runs' WBGT inputs at the 36 units")
    f.add_argument("--start", required=True)
    f.add_argument("--end", required=True)
    f.add_argument("--apply", action="store_true", help="download (default: list what would be fetched)")
    e = sub.add_parser("era5", help="ERA5 hourly reference at the units' grid points (CDS)")
    e.add_argument("--start", required=True)
    e.add_argument("--end", required=True)
    e.add_argument("--apply", action="store_true", help="download (default: list the requests)")
    d7 = sub.add_parser("fetch-day7", help="add day 7 steps and mx2t6 to the fetched runs")
    d7.add_argument("--start", required=True)
    d7.add_argument("--end", required=True)
    sub.add_parser("score", help="pair forecast and ERA5 daily peaks; write report/")
    sub.add_parser("stations", help="ISD-Lite airport reports: forecast and ERA5 T, Td, wind vs stations")
    args = parser.parse_args(argv)

    if args.cmd == "stations":
        fetch_stations()
        print(station_check().round(2).to_string(index=False))
        print(station_wbgt_check().round(2).to_string(index=False))
        return 0

    if args.cmd == "fetch-day7":
        runs = runs_between(args.start, args.end)
        for i, r in enumerate(runs, 1):
            print(f"[{i}/{len(runs)}] {fetch_day7(r)}", flush=True)
        return 0
    if args.cmd == "score":
        print(f"written {run_score()}")
        return 0
    if args.cmd == "era5":
        fetch_era5(args.start, args.end, apply=args.apply)
        return 0

    if args.cmd == "fetch":
        runs = runs_between(args.start, args.end)
        todo = [r for r in runs if not _unit_path(ROOT, r).exists()]
        print(f"{len(runs)} runs, {len(runs) - len(todo)} on disk, {len(todo)} to fetch "
              f"(about {len(todo) * 241 / 1000:.0f} GB download, {len(todo) * 100 / 3600:.1f} h)")
        if not args.apply:
            print("nothing fetched (add --apply)")
            return 0
        log = ROOT / "fetch_log.csv"
        ROOT.mkdir(parents=True, exist_ok=True)
        new = not log.exists()
        with open(log, "a", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=["run", "status", "seconds", "mb"])
            if new:
                w.writeheader()
            for i, r in enumerate(todo, 1):
                res = fetch_run(r)
                w.writerow(res)
                fh.flush()
                print(f"[{i}/{len(todo)}] {res}", flush=True)
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
