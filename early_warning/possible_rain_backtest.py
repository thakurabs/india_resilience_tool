"""Local experiment: an area-based "up to N mm possible" for the bulletin, tested against IMD (2026-11-28).

Question: Bargur, 27 Nov 2026 - the forecast's likely range was 2-5 mm (wettest member 10.4 mm) and
IMD recorded 21.8 mm under a narrow band. Would looking around the site instead of at its single
grid point have warned of such amounts, without inflating the figure on days that stay dry?

Methods (day 1, IMD's window 08:30-08:30 IST = 03-03 UTC, ECMWF ensemble 50 members, 0.25 deg):
    point    90th percentile of the members at the site's nearest grid point (today's bulletin basis)
    nep_R    90th percentile of all members' values at all grid points within R km, pooled
             ("neighbourhood ensemble probability", a smoothing scale; Theis et al. 2005)
    nmep_R   90th percentile across members of each member's wettest grid point within R km
             ("neighbourhood maximum", a searching scale; Schwartz and Sobash 2017)
    R = 25 and 50 km. Observed: IMD real-time gridded rainfall at the site's cell.

Scores per method over all site-days:
    * rain events >= 10 mm and >= 20 mm: share with "possible" at or above the observed amount
      (covered) and share with "possible" >= 10 mm (a warning was given);
    * exceedance: share of all site-days where the observed amount is above "possible";
    * cost: share of site-days that stayed dry (< 2.5 mm) with "possible" >= 10 mm (needless
      warnings) and the median "possible" on dry days.

GEFS is left out (NOMADS keeps only about 10 days); the comparison between methods is like for like.
Nothing here is used by the daily job. Downloads only the tp messages of steps 15 and 39 per run
(about 50 MB a run); site extracts are cached under ``<EWS_DATA_DIR>/experiments/possible_rain/``.

Example:
    python -m early_warning.possible_rain_backtest --start 2026-10-27 --end 2026-11-26
"""
from __future__ import annotations

import argparse
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import eccodes
import numpy as np
import pandas as pd
import requests

from .config import DATA_DIR
from .ecmwf_open import step_url
from .sites import load_units
from .verify_day1 import imd_at, imd_grid, km

OUT = DATA_DIR / "experiments" / "possible_rain"
RADII = (25, 50)
STEP_A, STEP_B = 15, 39  # 03 UTC on day D and on day D+1 from the 12 UTC run of D-1


def _tp_fields(run: pd.Timestamp, step: int) -> dict[int, np.ndarray]:
    """member -> global tp field (mm) at ``step`` of the ensemble."""
    base = step_url(run.to_pydatetime(), "enfo", step, mirror="google")
    idx = [json.loads(l) for l in requests.get(base + ".index", timeout=120).text.splitlines() if l]
    entries = [e for e in idx if e.get("param") == "tp"]

    def one(e):
        blob = requests.get(base + ".grib2", headers={"Range": f"bytes={e['_offset']}-{e['_offset'] + e['_length'] - 1}"},
                            timeout=300).content
        g = eccodes.codes_new_from_message(blob)
        try:
            ni, nj = eccodes.codes_get(g, "Ni"), eccodes.codes_get(g, "Nj")
            vals = eccodes.codes_get_values(g).reshape(nj, ni) * 1000.0
            return int(eccodes.codes_get(g, "number")), vals
        finally:
            eccodes.codes_release(g)
    with ThreadPoolExecutor(6) as pool:
        return dict(pool.map(one, entries))


def _col(lon: float) -> int:
    """Column on the ECMWF open-data 0.25 deg grid, whose first longitude is 180 (then eastward)."""
    return round(((lon - 180.0) % 360.0) / 0.25) % 1440


def _neighbours(lat: float, lon: float, radius_km: float) -> tuple[np.ndarray, np.ndarray]:
    """Row/column indices on the 0.25 deg global grid (rows 90N->90S, columns from 180E) within ``radius_km``."""
    rows, cols = [], []
    span = int(np.ceil(radius_km / 27.0)) + 1
    r0, c0 = round((90 - lat) / 0.25), _col(lon)
    for dr in range(-span, span + 1):
        for dc in range(-span, span + 1):
            r, c = r0 + dr, (c0 + dc) % 1440
            if km(lat, lon, 90 - r * 0.25, 180.0 + c * 0.25) <= radius_km + 1e-6:
                rows.append(r)
                cols.append(c)
    return np.array(rows), np.array(cols)


def extract(run: pd.Timestamp, units) -> pd.DataFrame:
    """Per site and member: window rain at the nearest point, and pooled / max values within each radius."""
    cache = OUT / f"run={run:%Y%m%d%H}.parquet"
    if cache.exists():
        return pd.read_parquet(cache)
    a, b = _tp_fields(run, STEP_A), _tp_fields(run, STEP_B)
    rows = []
    nb = {(u.site_id, r): _neighbours(u.latitude, u.longitude, r) for u in units for r in RADII}
    for m in sorted(set(a) & set(b)):
        win = np.clip(b[m] - a[m], 0, None)
        for u in units:
            r0, c0 = round((90 - u.latitude) / 0.25), _col(u.longitude)
            row = {"run": f"{run:%Y%m%d%H}", "site_id": u.site_id, "member": m, "point": float(win[r0, c0])}
            for r in RADII:
                rr, cc = nb[(u.site_id, r)]
                vals = win[rr, cc]
                row[f"max_{r}"] = float(vals.max())
                row[f"vals_{r}"] = vals.astype("float32").tolist()
            rows.append(row)
    df = pd.DataFrame(rows)
    OUT.mkdir(parents=True, exist_ok=True)
    df.to_parquet(cache)
    return df


def possible(df: pd.DataFrame) -> pd.DataFrame:
    """Per site: the "possible" (90th percentile) amount by each method."""
    out = []
    for sid, g in df.groupby("site_id"):
        row = {"site_id": sid, "point": float(np.percentile(g["point"], 90))}
        for r in RADII:
            row[f"nmep_{r}"] = float(np.percentile(g[f"max_{r}"], 90))
            row[f"nep_{r}"] = float(np.percentile(np.concatenate(g[f"vals_{r}"].to_list()), 90))
        out.append(row)
    return pd.DataFrame(out)


def score(t: pd.DataFrame, methods: list[str]) -> pd.DataFrame:
    rows = []
    dry = t["obs"] < 2.5
    for m in methods:
        r = {"method": m}
        for thr in (10, 20):
            ev = t["obs"] >= thr
            r[f"events_{thr}"] = int(ev.sum())
            r[f"covered_{thr}"] = float((t.loc[ev, m] >= t.loc[ev, "obs"]).mean()) if ev.any() else np.nan
            r[f"warned_{thr}"] = float((t.loc[ev, m] >= 10).mean()) if ev.any() else np.nan
        r["exceed_all"] = float((t["obs"] > t[m]).mean())
        r["needless_10"] = float((t.loc[dry, m] >= 10).mean())
        r["median_dry"] = float(t.loc[dry, m].median())
        rows.append(r)
    return pd.DataFrame(rows)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--start", required=True, help="first forecast day D (YYYY-MM-DD)")
    p.add_argument("--end", required=True, help="last forecast day D (its IMD file D+1 must be out)")
    a = p.parse_args(argv)
    units = load_units()
    rows = []
    for day in pd.date_range(a.start, a.end, freq="D"):
        run = (day - pd.Timedelta(days=1)).tz_localize("UTC") + pd.Timedelta(hours=12)
        grid = imd_grid(day + pd.Timedelta(days=1))
        if grid is None:
            print(f"{day:%Y-%m-%d}: no IMD file; skipped")
            continue
        try:
            poss = possible(extract(run, units))
        except Exception as exc:  # a missing run on the mirror: skip the day, say so
            print(f"{day:%Y-%m-%d}: forecast not available ({exc!r}); skipped")
            continue
        obs = {u.site_id: imd_at(grid, u.latitude, u.longitude) for u in units}
        poss["obs"] = poss["site_id"].map(obs)
        poss["day"] = f"{day:%Y-%m-%d}"
        rows.append(poss)
        print(f"{day:%Y-%m-%d}: {len(poss)} sites, max observed {np.nanmax(poss['obs']):.1f} mm")
    t = pd.concat(rows, ignore_index=True).dropna(subset=["obs"])
    methods = ["point"] + [f"{k}_{r}" for r in RADII for k in ("nep", "nmep")]
    s = score(t, methods)
    OUT.mkdir(parents=True, exist_ok=True)
    t.to_csv(OUT / "site_days.csv", index=False)
    s.to_csv(OUT / "scores.csv", index=False)
    pd.set_option("display.width", 200)
    print(f"\n{len(t)} site-days, {t['day'].nunique()} days")
    print(s.round(3).to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
