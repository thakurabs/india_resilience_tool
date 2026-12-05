"""Broad check: nearest-point vs A (4-point IDW) vs A' (modified Shepard, R=1 deg) local levels.

Every tile, single-tile floods (no cross-tile exchange) with local_level_flood. Per tile x run x method:
area, largest level step, cells with step > 5 / 10 cm, VISIBLE steps (adjacent land pairs with a
level jump > 5 cm whose wet/dry status differs), and for A' how often the k=24 query is truncated
inside R (would break continuity). Read-only; writes CSV here. Resumable (skips tiles done).
"""
import os, sys, time
sys.path.insert(0, os.getcwd())
from pathlib import Path
import numpy as np, pandas as pd
from scipy.spatial import cKDTree
from tools.coastal import bathtub, national_run as nr

OUT = Path("scratch/coastal/checks_20261122/smooth_compare_all.csv")
spec = nr.read_spec(Path("examples/coastal/national_india.yml"))
lv = pd.read_csv("scratch/coastal/national_india_20261122_v5/levels.csv")
k = np.cos(np.radians(np.nanmean(lv.lat)))
tree = cKDTree(np.c_[lv.lon * k, lv.lat])
RUNS = ["yearly_high_water__rp1", "baseline__lower", "baseline__upper"]
R, KMAX, CH = 1.0, 24, 2_000_000
P = {run: lv[f"level_egm2008_m__{run}"].to_numpy(float) for run in RUNS}


def weights(lon, lat):
    """Return (idx_near, idxA, wA, idxS, wS, truncated) for a chunk of cells."""
    xy = np.c_[lon * k, lat]
    dA, iA = tree.query(xy, k=4, workers=-1)
    wA = 1.0 / np.maximum(dA, 1e-9) ** 2; wA /= wA.sum(1, keepdims=True)
    dS, iS = tree.query(xy, k=KMAX, workers=-1)
    trunc = dS[:, -1] < R
    wS = (np.clip(R - dS, 0, None) / (R * np.maximum(dS, 1e-9))) ** 2
    none = wS.sum(1) == 0
    wS[none, 0] = 1.0
    wS /= wS.sum(1, keepdims=True)
    return iA[:, 0], iA, wA, iS, wS, trunc, none


def steps(L, wet, land):
    """Largest jump, cells with jump > 5/10 cm, visible jumps (> 5 cm where wet status differs)."""
    out = {}
    jv = np.abs(np.diff(L, axis=0)); jh = np.abs(np.diff(L, axis=1))
    out["max_step_m"] = float(np.nanmax([np.nanmax(jv), np.nanmax(jh)]))
    out["step_gt5cm"] = int(np.nansum(jv > 0.05) + np.nansum(jh > 0.05))
    out["step_gt10cm"] = int(np.nansum(jv > 0.10) + np.nansum(jh > 0.10))
    lv_ = land[1:, :] & land[:-1, :]; lh = land[:, 1:] & land[:, :-1]
    vis = ((jv > 0.05) & lv_ & (wet[1:, :] != wet[:-1, :])).sum() + ((jh > 0.05) & lh & (wet[:, 1:] != wet[:, :-1])).sum()
    out["visible_steps"] = int(vis)
    return out


done = set(pd.read_csv(OUT).tile) if OUT.exists() else set()
for tile in spec["tiles"]:
    if tile in done:
        continue
    t0 = time.monotonic()
    m = nr.load_mosaic(spec, tile)
    near = nr.nearest_point_index(m, lv)
    passable = m["conduit"] | np.isfinite(m["ground"])
    r, c = np.nonzero(passable)
    lon = m["transform"].c + (c + 0.5) * m["transform"].a; lat = m["lat"][r]
    n = len(r)
    i0 = np.empty(n, np.int32); trunc = np.zeros(n, bool); none = np.zeros(n, bool)
    vals = {(run, meth): np.empty(n) for run in RUNS for meth in ("A", "S")}
    for s in range(0, n, CH):
        e = min(s + CH, n)
        a0, iA, wA, iS, wS, tr, nn = weights(lon[s:e], lat[s:e])
        i0[s:e] = a0; trunc[s:e] = tr; none[s:e] = nn
        for run in RUNS:
            vals[(run, "A")][s:e] = (wA * P[run][iA]).sum(1)
            vals[(run, "S")][s:e] = (wS * P[run][iS]).sum(1)
    cr = m["core"]; rs = slice(int(cr.row_off), int(cr.row_off + cr.height)); cs = slice(int(cr.col_off), int(cr.col_off + cr.width))
    land = np.isfinite(m["ground"][rs, cs])
    area = np.broadcast_to((m["dx"][:, None] * m["dy"] / 1e6)[rs][:, :1], land.shape)
    st = lv.state.to_numpy()[np.bincount(i0).argmax()]
    rows = []
    for run in RUNS:
        seed = np.where(near >= 0, P[run][np.clip(near, 0, None)], np.nan)
        fields = {"nearest": P[run][i0], "A": vals[(run, "A")], "Aprime": vals[(run, "S")]}
        wets = {}
        for meth, v in fields.items():
            L = np.full(m["ground"].shape, np.nan); L[r, c] = v
            d = bathtub.land_depth(bathtub.local_level_flood(m["ground"], L, m["conduit"], seed), m["ground"], m["conduit"])[rs, cs]
            wet = d >= 0.10
            wets[meth] = wet
            row = dict(tile=tile, state=st, run=run, method=meth, km2=float(area[wet].sum()))
            row.update(steps(L[rs, cs], wet, land))
            if meth == "Aprime":
                row["truncated_share"] = float(trunc.mean()); row["no_point_in_R_share"] = float(none.mean())
            rows.append(row)
        for meth in ("A", "Aprime"):
            rows.append(dict(tile=tile, state=st, run=run, method=f"{meth}_vs_nearest",
                             km2=float(area[wets[meth] & ~wets["nearest"]].sum() - area[wets["nearest"] & ~wets[meth]].sum()),
                             gained_km2=float(area[wets[meth] & ~wets["nearest"]].sum()),
                             lost_km2=float(area[wets["nearest"] & ~wets[meth]].sum())))
    df = pd.DataFrame(rows)
    df.to_csv(OUT, mode="a", header=not OUT.exists(), index=False)
    print(f"{tile} {st} {time.monotonic() - t0:.0f}s", flush=True)
print("DONE", flush=True)
