"""Which local-level method agrees best with Climate Central? Read-only; scratch CSV.

Methods: nearest (v5), A (4-point IDW), Aprime (modified Shepard R=1 deg, k=48),
Aprime2 (Aprime + weak 2-deg taper, nearest only beyond 2 deg). Single-tile floods with the
mosaic halo (no cross-tile exchange), local_level_flood, DeltaDTM, v5 levels.csv.
Per tile x run x method: people and km2 on India land (blocks raster, tile core, Rann
INCLUDED as Climate Central does not separate it), and km2 inside named comparison boxes.
Runs: annual (RL1) today / 2050 SSP2-4.5 / 2050 SSP5-8.5 (Kulp & Strauss statistic) and
the CC map setting (100-yr + AR6 median, 2050 SSP5-8.5, lower). Resumable.
"""
import os, sys, time
sys.path.insert(0, os.getcwd())
from pathlib import Path
import numpy as np, pandas as pd, geopandas as gpd
from scipy.spatial import cKDTree
from tools.coastal import bathtub, national_run as nr

OUT = Path("scratch/coastal/checks_20261122/cc_compare_methods.csv")
spec = nr.read_spec(Path("examples/coastal/national_india.yml"))
lv = pd.read_csv("scratch/coastal/national_india_20261122_v5/levels.csv")
RUNS = {"annual_today": "annual_nodrop_baseline__comparison",
        "annual_2050_ssp245": "annual_nodrop_ssp245_2050__comparison",
        "annual_2050_ssp585": "annual_nodrop_ssp585_2050__comparison",
        "cc_map_100yr_2050_ssp585": "ssp585_2050__lower"}
P = {k: lv[f"level_egm2008_m__{v}"].to_numpy(float) for k, v in RUNS.items()}
BOXES = {  # (west, south, east, north); expectation from the screenshot comparison
    "kolkata_upper_hooghly (CC more)": (88.25, 22.45, 88.50, 23.20),
    "kerala_thrissur_kollam (ours more)": (75.9, 8.85, 76.6, 10.6),
    "cauvery_n_of_vedaranyam (ours more)": (79.6, 10.4, 79.9, 11.4),
    "puri_chilika (ours more)": (85.0, 19.4, 86.0, 20.0),
    "little_rann (ours more)": (70.8, 23.0, 71.6, 23.8),
    "mahanadi_paradip_balasore (agree)": (86.3, 20.0, 87.1, 21.6),
    "sundarbans (agree)": (88.0, 21.5, 89.0, 22.3),
}
k = np.cos(np.radians(np.nanmean(lv.lat)))
tree = cKDTree(np.c_[lv.lon * k, lv.lat])
CH = 1_500_000
blocks = gpd.read_file(spec["admin_dir"] / "blocks_4326.geojson")
reg = nr.region_bounds(spec)
blocks = blocks.cx[reg[0]:reg[2], reg[1]:reg[3]].reset_index(drop=True)


def taper(d, R):
    return (np.clip(R - d, 0, None) / (R * np.maximum(d, 1e-9))) ** 2


def level_fields(lon, lat):
    """Per-cell weights for each method, applied to every run's point levels."""
    n = len(lon)
    out = {(m_, r_): np.empty(n) for m_ in ("nearest", "A", "Aprime", "Aprime2") for r_ in RUNS}
    for s in range(0, n, CH):
        e = min(s + CH, n)
        xy = np.c_[lon[s:e] * k, lat[s:e]]
        d, i = tree.query(xy, k=48, workers=-1)
        wA = 1.0 / np.maximum(d[:, :4], 1e-9) ** 2; wA /= wA.sum(1, keepdims=True)
        w1 = taper(d, 1.0); w2 = w1 + 0.01 * taper(d, 2.0)
        for w in (w1, w2):
            z = w.sum(1) == 0; w[z, 0] = 1.0; w /= w.sum(1, keepdims=True)
        for r_, pp in P.items():
            out[("nearest", r_)][s:e] = pp[i[:, 0]]
            out[("A", r_)][s:e] = (wA * pp[i[:, :4]]).sum(1)
            out[("Aprime", r_)][s:e] = (w1 * pp[i]).sum(1)
            out[("Aprime2", r_)][s:e] = (w2 * pp[i]).sum(1)
    return out


done = set(pd.read_csv(OUT).tile) if OUT.exists() else set()
for tile in spec["tiles"]:
    if tile in done:
        continue
    t0 = time.monotonic()
    m = nr.load_mosaic(spec, tile)
    idx, area = nr.admin_raster(spec, m, blocks)
    pop = nr.people_grid(spec, m, area)
    india = idx >= 0
    near = nr.nearest_point_index(m, lv)
    passable = m["conduit"] | np.isfinite(m["ground"])
    r, c = np.nonzero(passable)
    lon = m["transform"].c + (c + 0.5) * m["transform"].a; lat = m["lat"][r]
    F = level_fields(lon, lat)
    cr = m["core"]; rs = slice(int(cr.row_off), int(cr.row_off + cr.height)); cs = slice(int(cr.col_off), int(cr.col_off + cr.width))
    ylat = m["lat"][rs][:, None]
    xlon = (m["transform"].c + (np.arange(m["ground"].shape[1]) + 0.5) * m["transform"].a)[cs][None, :]
    boxmask = {b: (xlon >= w_) & (xlon <= e_) & (ylat >= s_) & (ylat <= n_) for b, (w_, s_, e_, n_) in BOXES.items()}
    rows = []
    for r_ in RUNS:
        seed = np.where(near >= 0, P[r_][np.clip(near, 0, None)], np.nan)
        for m_ in ("nearest", "A", "Aprime", "Aprime2"):
            L = np.full(m["ground"].shape, np.nan); L[r, c] = F[(m_, r_)]
            d = bathtub.land_depth(bathtub.local_level_flood(m["ground"], L, m["conduit"], seed), m["ground"], m["conduit"])[rs, cs]
            wet = (d >= 0.10) & india
            row = dict(tile=tile, run=r_, method=m_, people=float(pop[wet].sum()), km2=float(area[wet].sum() / 1e6))
            for b, bm in boxmask.items():
                row[b] = float(area[wet & bm].sum() / 1e6)
            rows.append(row)
    pd.DataFrame(rows).to_csv(OUT, mode="a", header=not OUT.exists(), index=False)
    print(f"{tile} {time.monotonic() - t0:.0f}s", flush=True)
print("DONE", flush=True)
