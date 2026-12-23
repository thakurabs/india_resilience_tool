"""Build the observed-rainfall archive from gridded estimates (no site gauges).

Two public sources, both sampled at the grid point nearest each site:

* ``cmorph`` - NOAA CMORPH CDR, satellite estimate, 0.25 degree, hourly. The file
  value is a rain rate in mm/hr for the hour starting at the file time, so it is
  numerically the mm that fell in that hour. Used for rolling 24-hour totals.
* ``imerg`` - NASA GPM IMERG Final V07, satellite estimate adjusted to monthly gauge
  totals, 0.1 degree, half-hourly rate in mm/hr. The two half-hours of each hour
  are combined into one hourly total. Needs an Earthdata login in ``~/.netrc``
  with the "NASA GESDISC DATA ARCHIVE" application approved.
* ``imd`` - IMD gridded rainfall, gauge-based, 0.25 degree, daily. Each value is
  taken as the 24 hours ending 08:30 IST (03:00 UTC) on the file date. Used as a
  daily cross-check only.

* ``gsod`` - the nearest official weather station to each site, from NOAA's Global
  Summary of the Day (source unit inches). Each daily total is taken as the 24
  hours ending 08:30 IST on the file date, which is how IMD stations report and
  which matches the IMD gridded values on the main 2024 events. A real gauge, but
  11 to 90 km from the site; the report type is kept in ``quality_flag``.

Output: ``<EWS_DATA_DIR>/obs/source=<source>/<key>.parquet`` with one row per
site and interval (``interval_start``/``interval_end`` in UTC, ``rain_mm``).

Examples:
    python -m early_warning.fetch_observations --source cmorph --start 2024-10-01 --end 2024-12-24
    python -m early_warning.fetch_observations --source imerg --start 2024-10-01 --end 2024-12-24
    python -m early_warning.fetch_observations --source imd --year 2024
    python -m early_warning.fetch_observations --source gsod --year 2024
"""
from __future__ import annotations

import argparse
import io
import sys
import time
import warnings
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import requests
import xarray as xr

from .config import DATA_DIR, GSOD_STATIONS
from .sites import Site, load_sites

OBS_DIR = DATA_DIR / "obs"
CMORPH_URL = ("https://www.ncei.noaa.gov/data/cmorph-high-resolution-global-precipitation-estimates/access/"
              "hourly/0.25deg/{t:%Y/%m/%d}/CMORPH_V1.0_ADJ_0.25deg-HLY_{t:%Y%m%d%H}.nc")
IMERG_URL = ("https://gpm1.gesdisc.eosdis.nasa.gov/opendap/GPM_L3/GPM_3IMERGHH.07/{t:%Y}/{doy:03d}/"
             "3B-HHR.MS.MRG.3IMERG.{t:%Y%m%d}-S{t:%H%M%S}-E{e:%H%M%S}.{minute:04d}.V07B.HDF5")
GSOD_URL = "https://www.ncei.noaa.gov/data/global-summary-of-the-day/access/{year}/{station}.csv"
IMD_URL = "https://imdpune.gov.in/cmpg/Griddata/RF25.php"
IMD_DAY_END_UTC_HOUR = 3  # 08:30 IST, rounded to the hour


def _distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in km."""
    p1, p2 = np.radians(lat1), np.radians(lat2)
    a = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(np.radians(lon2 - lon1) / 2) ** 2
    return float(6371.0 * 2 * np.arcsin(np.sqrt(a)))


def _download(url: str, tries: int = 6, **kwargs) -> bytes:
    """GET (or POST when ``data`` is given) with retries; returns the body."""
    last = "no attempt"
    for attempt in range(tries):
        try:
            resp = requests.request("POST" if "data" in kwargs else "GET", url, timeout=(20, 300), **kwargs)
            if resp.status_code == 200 and resp.content:
                return resp.content
            last = f"HTTP {resp.status_code}"
            if resp.status_code == 404:
                break
        except requests.RequestException as exc:
            last = repr(exc)
        time.sleep(min(30.0, 2.0 ** attempt))
    raise RuntimeError(f"{last} for {url}")


def _sample(field: xr.DataArray, lat_name: str, lon_name: str, site: Site) -> tuple[xr.DataArray, dict]:
    """Nearest grid point to a site, handling 0-360 longitude grids."""
    lon = site.longitude % 360 if float(field[lon_name].max()) > 180 else site.longitude
    point = field.sel({lat_name: site.latitude, lon_name: lon}, method="nearest")
    glat, glon = float(point[lat_name]), float(point[lon_name])
    glon = glon - 360 if glon > 180 else glon
    return point, {"grid_lat": glat, "grid_lon": glon,
                   "grid_dist_km": _distance_km(site.latitude, site.longitude, glat, glon)}


def cmorph_hour(when: datetime, sites: list[Site], provider: str = "noaa") -> list[dict]:
    """Sample one hour from NOAA's original field or NCAR's qualified point route."""
    if provider == "ncar":
        from .cmorph_subset import fetch_point
        return [fetch_point(when, site) for site in sites]
    if provider != "noaa":
        raise ValueError(f"Unknown CMORPH provider: {provider}")
    with xr.open_dataset(io.BytesIO(_download(CMORPH_URL.format(t=when))), engine="h5netcdf") as ds:
        if ds["cmorph"].attrs.get("units") != "mm/hr":
            raise RuntimeError(f"Unexpected CMORPH units {ds['cmorph'].attrs.get('units')!r}")
        field = ds["cmorph"].isel(time=0).load()
    rows = []
    for site in sites:
        point, grid = _sample(field, "lat", "lon", site)
        rows.append({"site_id": site.site_id, "source": "cmorph", "interval_start": when,
                     "interval_end": when + timedelta(hours=1), "rain_mm": float(point),
                     "source_provider": "ncei_full_file", "source_url": CMORPH_URL.format(t=when), **grid})
    return rows


def fetch_cmorph(start: str, end: str, threads: int = 2, provider: str = "ncar") -> int:
    """Archive complete site-days, extending old three-site files atomically.

    NCAR requests only missing sites' cells. Existing complete site-days, even
    those containing NaNs, are retained. A failed day leaves its old file intact.
    """
    sites = load_sites()
    if threads < 1 or provider not in ("ncar", "noaa"):
        raise ValueError("CMORPH requires positive worker count and provider ncar or noaa")
    day = datetime.strptime(start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    last = datetime.strptime(end, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    if last < day:
        raise ValueError("CMORPH end date precedes start date")
    out_dir = OBS_DIR / "source=cmorph"
    out_dir.mkdir(parents=True, exist_ok=True)
    failed = 0
    while day <= last:
        out = out_dir / f"day={day:%Y%m%d}.parquet"
        hours = [day + timedelta(hours=h) for h in range(24)]
        existing = pd.read_parquet(out) if out.exists() else pd.DataFrame()
        covered = set()
        if not existing.empty:
            for site_id, group in existing.groupby("site_id"):
                if (len(group) == 24 and group["interval_start"].nunique() == 24 and
                        set(group["interval_start"]) == set(hours) and
                        (group["interval_end"] - group["interval_start"]).eq(pd.Timedelta(hours=1)).all()):
                    covered.add(site_id)
        needed = [site for site in sites if site.site_id not in covered]
        if needed:
            try:
                with ThreadPoolExecutor(max_workers=min(threads, 2) if provider == "ncar" else threads) as pool:
                    rows = [r for chunk in pool.map(lambda t: cmorph_hour(t, needed, provider), hours) for r in chunk]
                added = pd.DataFrame(rows)
                kept = existing[~existing["site_id"].isin({s.site_id for s in needed})] if not existing.empty else pd.DataFrame()
                if not kept.empty and "source_provider" not in kept:
                    kept = kept.assign(source_provider="ncei_full_file")
                combined = pd.concat([kept, added], ignore_index=True).sort_values(["site_id", "interval_start"])
                tmp = out.with_suffix(".tmp")
                combined.to_parquet(tmp, index=False)
                tmp.replace(out)
                print(f"{day:%Y-%m-%d} ok: {len(needed)} sites added via {provider}", flush=True)
            except Exception as exc:  # the day stays un-archived and is retried next time
                failed += 1
                print(f"{day:%Y-%m-%d} FAILED {exc!r}", flush=True)
        day += timedelta(days=1)
    print(f"DONE cmorph: {failed} days failed")
    return failed


_imerg_session = requests.Session()


def imerg_half_hour(when: datetime, sites: list[Site]) -> list[dict]:
    """Sample one IMERG half-hour: rain rate (mm/hr) in the 0.1 degree cell containing each site."""
    cells = [(int((s.longitude + 180) / 0.1), int((s.latitude + 90) / 0.1)) for s in sites]
    i0, i1 = min(c[0] for c in cells), max(c[0] for c in cells)
    j0, j1 = min(c[1] for c in cells), max(c[1] for c in cells)
    base = IMERG_URL.format(t=when, e=when + timedelta(minutes=29, seconds=59), doy=when.timetuple().tm_yday,
                            minute=when.hour * 60 + when.minute)
    url = f"{base}.ascii?precipitation[0:0][{i0}:{i1}][{j0}:{j1}],lon[{i0}:{i1}],lat[{j0}:{j1}]"
    text = None
    for attempt in range(6):
        try:
            resp = _imerg_session.get(url, timeout=(20, 180))
            if resp.status_code == 200 and resp.text.startswith("Dataset"):
                text = resp.text
                break
            last = f"HTTP {resp.status_code}" if resp.status_code != 200 else "login page returned instead of data"
        except requests.RequestException as exc:
            last = repr(exc)
        time.sleep(min(30.0, 2.0 ** attempt))
    if text is None:
        raise RuntimeError(f"{last} for {base}")
    grid: dict[int, list[float]] = {}
    lon = lat = None
    for line in text.splitlines():
        head, _, rest = line.partition(", ")
        if head.startswith("precipitation") and "[" in head and rest:
            grid[int(head.split("[")[2].rstrip("]"))] = [float(v) for v in rest.split(", ")]
        elif head == "lon":
            lon = [float(v) for v in rest.split(", ")]
        elif head == "lat":
            lat = [float(v) for v in rest.split(", ")]
    if lon is None or lat is None or len(grid) != i1 - i0 + 1:
        raise RuntimeError(f"Unexpected IMERG response layout for {base}")
    rows = []
    for site, (i, j) in zip(sites, cells):
        rate = grid[i - i0][j - j0]
        glat, glon = lat[j - j0], lon[i - i0]
        rows.append({"site_id": site.site_id, "start": when, "rate_mm_hr": float("nan") if rate < 0 else rate,
                     "grid_lat": glat, "grid_lon": glon,
                     "grid_dist_km": _distance_km(site.latitude, site.longitude, glat, glon)})
    return rows


def fetch_imerg(start: str, end: str, threads: int = 3) -> int:
    """Archive IMERG as hourly totals, one Parquet file per UTC day. Returns days that failed."""
    sites = load_sites()
    day = datetime.strptime(start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    last = datetime.strptime(end, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    out_dir = OBS_DIR / "source=imerg"
    out_dir.mkdir(parents=True, exist_ok=True)
    imerg_half_hour(day, sites)  # one serial request first, so the login cookie exists before threads start
    failed = 0
    while day <= last:
        out = out_dir / f"day={day:%Y%m%d}.parquet"
        if not out.exists():
            halves = [day + timedelta(minutes=30 * k) for k in range(48)]
            try:
                with ThreadPoolExecutor(max_workers=threads) as pool:
                    half = pd.DataFrame([r for chunk in pool.map(lambda t: imerg_half_hour(t, sites), halves) for r in chunk])
                half["interval_start"] = half["start"].dt.floor("h")
                # each half-hour rate (mm/hr) contributes rate * 0.5 mm; a missing half makes the hour missing
                hourly = (half.groupby(["site_id", "interval_start", "grid_lat", "grid_lon", "grid_dist_km"])["rate_mm_hr"]
                          .agg(lambda v: v.sum(skipna=False) * 0.5 if len(v) == 2 else float("nan")).rename("rain_mm").reset_index())
                hourly["interval_end"] = hourly["interval_start"] + pd.Timedelta(hours=1)
                hourly["source"] = "imerg"
                tmp = out.with_suffix(".tmp")
                hourly[["site_id", "source", "interval_start", "interval_end", "rain_mm", "grid_lat", "grid_lon",
                        "grid_dist_km"]].to_parquet(tmp, index=False)
                tmp.replace(out)
                print(f"{day:%Y-%m-%d} ok", flush=True)
            except Exception as exc:  # the day stays un-archived and is retried next time
                failed += 1
                print(f"{day:%Y-%m-%d} FAILED {exc!r}", flush=True)
        day += timedelta(days=1)
    print(f"DONE imerg: {failed} days failed")
    return failed


def fetch_imd(year: int) -> int:
    """Archive IMD gridded daily rainfall for one calendar year at the sites."""
    raw = OBS_DIR / "raw" / f"imd_rf25_{year}.nc"
    raw.parent.mkdir(parents=True, exist_ok=True)
    if not raw.exists():
        raw.write_bytes(_download(IMD_URL, data={"RF25": str(year)}))
    rows = []
    with xr.open_dataset(raw) as ds:
        for site in load_sites():
            point, grid = _sample(ds["RAINFALL"], "LATITUDE", "LONGITUDE", site)
            for stamp, value in zip(pd.to_datetime(point["TIME"].values), point.values):
                end = stamp.tz_localize("UTC") + timedelta(hours=IMD_DAY_END_UTC_HOUR)
                rows.append({"site_id": site.site_id, "source": "imd", "interval_start": end - timedelta(hours=24),
                             "interval_end": end, "rain_mm": float(value), **grid})
    out = OBS_DIR / "source=imd" / f"year={year}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(out, index=False)
    print(f"DONE imd {year}: {len(rows)} rows")
    return 0


def fetch_gsod(year: int) -> int:
    """Archive daily station rainfall for one year from the station assigned to each site."""
    rows = []
    for site in load_sites():
        if site.site_id not in GSOD_STATIONS:
            warnings.warn(f"{site.site_id}: no reviewed GSOD station mapping; station observations remain unavailable",
                          stacklevel=2)
            continue
        station, name = GSOD_STATIONS[site.site_id]
        table = pd.read_csv(io.BytesIO(_download(GSOD_URL.format(year=year, station=station))))
        dist = _distance_km(site.latitude, site.longitude, float(table["LATITUDE"].iloc[0]), float(table["LONGITUDE"].iloc[0]))
        for r in table.itertuples():
            end = pd.Timestamp(r.DATE, tz="UTC") + pd.Timedelta(hours=IMD_DAY_END_UTC_HOUR)
            rows.append({"site_id": site.site_id, "source": "gsod", "interval_start": end - pd.Timedelta(hours=24),
                         "interval_end": end,
                         "rain_mm": float("nan") if r.PRCP > 99 else float(r.PRCP) * 25.4,  # 99.99 = missing; inches to mm
                         "grid_lat": float(r.LATITUDE), "grid_lon": float(r.LONGITUDE), "grid_dist_km": dist,
                         "station_name": name, "quality_flag": str(r.PRCP_ATTRIBUTES).strip()})
    if not rows:
        raise ValueError("No GSOD observations available: no reviewed station mappings for the active sites")
    out = OBS_DIR / "source=gsod" / f"year={year}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(out, index=False)
    print(f"DONE gsod {year}: {len(rows)} rows")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", choices=["cmorph", "imerg", "imd", "gsod"], required=True)
    parser.add_argument("--start", help="first UTC day, YYYY-MM-DD (cmorph, imerg)")
    parser.add_argument("--end", help="last UTC day, YYYY-MM-DD (cmorph, imerg)")
    parser.add_argument("--year", type=int, help="calendar year (imd, gsod)")
    parser.add_argument("--threads", type=int, default=None, help="parallel requests (cmorph, imerg); keep imerg low")
    parser.add_argument("--cmorph-provider", choices=["ncar", "noaa"], default="ncar",
                        help="NCAR point subsetting (default), or original NOAA full-field download")
    args = parser.parse_args(argv)
    if args.source in ("cmorph", "imerg"):
        if not (args.start and args.end):
            parser.error(f"--start and --end are required for {args.source}")
        fetch = fetch_cmorph if args.source == "cmorph" else fetch_imerg
        extra = {} if args.threads is None else {"threads": args.threads}
        if args.source == "cmorph":
            extra["provider"] = args.cmorph_provider
        return 1 if fetch(args.start, args.end, **extra) else 0
    if not args.year:
        parser.error(f"--year is required for {args.source}")
    return fetch_gsod(args.year) if args.source == "gsod" else fetch_imd(args.year)


if __name__ == "__main__":
    sys.exit(main())
