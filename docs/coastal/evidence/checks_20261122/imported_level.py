"""How much v4 flooding is reached only by water from a higher-level stretch of coast?

For each flooded land cell: local level = level of the nearest COAST-RP point (EGM2008),
the Climate Central-style assignment; v4 surface = DeltaDTM + depth (max reachable
surface, priority flood). A cell is 'imported' if its ground is at or above its local
level, i.e. it floods only because higher water from elsewhere spread to it.
Read-only. Usage: imported_level.py [tile ...]  (default: every tile in the run)
"""
from __future__ import annotations
import sys
from pathlib import Path
import numpy as np, pandas as pd, rasterio
from scipy.spatial import cKDTree

ROOT = Path(__file__).resolve().parents[3]
RUN = ROOT / "scratch/coastal/national_india_20261110_v4"
SRC = ROOT / "scratch/coastal/national_sources/deltadtm"
LV = pd.read_csv(RUN / "levels.csv")
RUNS = {"yearly_high_water__rp1": "level_egm2008_m__yearly_high_water__rp1",
        "baseline__lower": "level_egm2008_m__baseline__lower",
        "baseline__upper": "level_egm2008_m__baseline__upper"}


def xyz(lon, lat):
    lo, la = np.radians(lon), np.radians(lat)
    return np.c_[np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo), np.sin(la)]


TREE = cKDTree(xyz(LV.lon.to_numpy(), LV.lat.to_numpy()))


def one(t: str) -> list[dict]:
    with rasterio.open(SRC / t / f"terrain_{t}.tif") as s:
        dtm = s.read(1, masked=True).astype("float32").filled(np.nan); tr = s.transform
    out = []
    for run, col in RUNS.items():
        with rasterio.open(RUN / "depth" / run / f"{t}.tif") as s:
            d = s.read(1).astype("float32"); d[d == s.nodata] = np.nan
        wet = np.isfinite(dtm) & (d >= 0.10)
        if not wet.any():
            continue
        r, c = np.nonzero(wet)
        lon, lat = rasterio.transform.xy(tr, r, c); lon, lat = np.asarray(lon), np.asarray(lat)
        _, idx = TREE.query(xyz(lon, lat))
        local = LV[col].to_numpy()[idx]
        g = dtm[r, c]; surf = g + d[r, c]
        a = 30.87 ** 2 * np.cos(np.radians(lat)) / 1e6
        imp = g >= local
        st = LV.state.to_numpy()[idx]
        for name in np.unique(st):
            m = st == name
            out.append({"tile": t, "run": run, "state": name, "km2": a[m].sum(),
                        "imported_km2": a[m & imp].sum(),
                        "median_surface_minus_local_m": float(np.median((surf - local)[m]))})
    return out


def main(tiles: list[str]) -> None:
    rows = []
    for t in tiles:
        rows += one(t)
        print(t, flush=True)
    df = pd.DataFrame(rows)
    df.to_csv(Path(__file__).with_name("imported_level_by_tile.csv"), index=False)
    s = df.groupby("run")[["km2", "imported_km2"]].sum()
    s["imported_share"] = s.imported_km2 / s.km2
    print(s.round(3).to_string())
    st = df.groupby(["run", "state"])[["km2", "imported_km2"]].sum().reset_index()
    st["share"] = st.imported_km2 / st.km2
    st.to_csv(Path(__file__).with_name("imported_level_by_state.csv"), index=False)
    print(st[st.run == "baseline__lower"].sort_values("km2", ascending=False).round(2).to_string(index=False))
    print(st[st.run == "yearly_high_water__rp1"].sort_values("km2", ascending=False).round(2).to_string(index=False))


if __name__ == "__main__":
    tl = sys.argv[1:] or sorted(p.stem for p in (RUN / "depth" / "baseline__lower").glob("*.tif"))
    main(tl)
