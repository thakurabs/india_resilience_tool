"""Per-state review maps of a national static coastal run (CHG-0813b).

For each requested state, one PNG with a row per scenario and three panels:
the whole state, and two automatically chosen "hotspot" zooms (the windows with
the most upper-estimate flooding, non-overlapping). Each cell is classed as

    already wet at a yearly high water  >  flooded in the lower estimate
    >  added by the upper estimate  >  dry land

(depth >= the run's threshold), clipped to the state. The whole-state panel is
drawn at ``--factor`` x the native grid (block maximum, so small floods stay
visible); zooms use the native grid. Areas in titles come from ``districts.csv``.
Zoom windows shrink for small states (atolls) so islands stay visible. Separate
areas of the run (e.g. the Rann of Kutch) are outlined, and their flooded area is
quoted separately because the main areas exclude it (CHG-0813c).

Read-only on the run; writes ``<work_dir>/review_maps/<state>.png``.

Usage:
    python -m tools.coastal.review_maps --spec examples/coastal/national_india.yml [--states Kerala Odisha]
        [--scenarios baseline ssp585_2050] [--factor 4] [--zoom-deg 0.5] [--dry-run]
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from tools.coastal import national_run

CLASSES = ("No data / outside state", "Dry land", "Added by the UPPER estimate (100-year)",
           "Flooded in the LOWER estimate (100-year)", "Already wet at a yearly high water")
COLOURS = ("#ffffff", "#ecebe7", "#86b6ef", "#2a78d6", "#0b3570")
LABELS = {"baseline": "Today", "ssp245_2030": "2030, intermediate emissions (SSP2-4.5)",
          "ssp245_2050": "2050, intermediate emissions (SSP2-4.5)",
          "ssp245_2070": "2070, intermediate emissions (SSP2-4.5)",
          "ssp585_2030": "2030, high emissions (SSP5-8.5)", "ssp585_2050": "2050, high emissions (SSP5-8.5)",
          "ssp585_2070": "2070, high emissions (SSP5-8.5)"}


def classify(yearly: np.ndarray, lower: np.ndarray, upper: np.ndarray, thr: float) -> np.ndarray:
    """Priority class per cell: 0 no data, 1 dry, 2 upper only, 3 lower, 4 yearly high water.

    Depth rasters use NaN for open water/unknown and 0 for dry land.
    """
    out = np.where(np.isfinite(upper), 1, 0).astype(np.uint8)
    out[np.nan_to_num(upper) >= thr] = 2
    out[np.nan_to_num(lower) >= thr] = 3
    out[np.nan_to_num(yearly) >= thr] = 4
    return out


def block_max(a: np.ndarray, f: int) -> np.ndarray:
    """Downsample by an integer factor with the block maximum (pads with 0)."""
    if f == 1:
        return a
    h, w = -(-a.shape[0] // f) * f, -(-a.shape[1] // f) * f
    p = np.zeros((h, w), dtype=a.dtype)
    p[: a.shape[0], : a.shape[1]] = a
    return p.reshape(h // f, f, w // f, f).max(axis=(1, 3))


def class_mosaic(work: Path, scenario: str, bounds: list[float], factor: int, thr: float):
    """Class raster over ``bounds`` (W, S, E, N) from all depth tiles of a run.

    Returns:
        (classes, transform) on a grid of native resolution x ``factor``.
    """
    import rasterio
    from rasterio.transform import from_origin

    from tools.coastal.national_sources import tile_bounds

    dirs = {k: work / "depth" / k for k in ("yearly_high_water__rp1", f"{scenario}__lower", f"{scenario}__upper")}
    tiles = sorted(p.stem for p in dirs[f"{scenario}__upper"].glob("*.tif"))
    if not tiles:
        raise FileNotFoundError(f"No depth tiles for {scenario} in {work}")
    with rasterio.open(dirs[f"{scenario}__upper"] / f"{tiles[0]}.tif") as r:
        native = r.res[0]
    res = native * factor
    west, south, east, north = bounds
    width, height = int(np.ceil((east - west) / res)), int(np.ceil((north - south) / res))
    out = np.zeros((height, width), dtype=np.uint8)
    for t in tiles:
        tb = tile_bounds(t)
        if tb[2] <= west or tb[0] >= east or tb[3] <= south or tb[1] >= north:
            continue
        arrays = []
        for d in dirs.values():
            with rasterio.open(d / f"{t}.tif") as r:
                arrays.append(r.read(1, masked=True).astype(float).filled(np.nan))
                tt = r.transform
        c = block_max(classify(*arrays, thr), factor)
        r0 = int(round((north - tt.f) / res))
        c0 = int(round((tt.c - west) / res))
        rs0, cs0 = max(r0, 0), max(c0, 0)
        rs1, cs1 = min(r0 + c.shape[0], height), min(c0 + c.shape[1], width)
        if rs1 <= rs0 or cs1 <= cs0:
            continue
        sub = c[rs0 - r0: rs1 - r0, cs0 - c0: cs1 - c0]
        out[rs0:rs1, cs0:cs1] = np.maximum(out[rs0:rs1, cs0:cs1], sub)
    return out, from_origin(west, north, res, res)


def clip_to(classes: np.ndarray, transform, geom) -> np.ndarray:
    """Set cells outside ``geom`` to 0 (no data)."""
    from rasterio.features import geometry_mask

    inside = ~geometry_mask([geom], out_shape=classes.shape, transform=transform, all_touched=True)
    return np.where(inside, classes, 0).astype(np.uint8)


def hotspots(classes: np.ndarray, transform, zoom_deg: float, n: int = 2) -> list[list[float]]:
    """Up to ``n`` non-overlapping square windows with the most upper-estimate flooding."""
    from scipy.ndimage import uniform_filter

    k = max(int(round(zoom_deg / transform.a)), 3)
    score = uniform_filter((classes >= 2).astype(float), size=k, mode="constant")
    out = []
    for _ in range(n):
        if score.max() <= 0:
            break
        r, c = np.unravel_index(np.argmax(score), score.shape)
        x = transform.c + (c + 0.5) * transform.a
        y = transform.f + (r + 0.5) * transform.e
        out.append([x - zoom_deg / 2, y - zoom_deg / 2, x + zoom_deg / 2, y + zoom_deg / 2])
        score[max(r - k, 0): r + k, max(c - k, 0): c + k] = 0
    return out


def state_areas(work: Path, state: str, scenario: str) -> dict[str, float]:
    """Flooded km2 for the state from districts.csv (lower, upper, yearly high water).

    Keys ``sep_lower``/``sep_upper`` hold flooding inside separate areas (0 if none).
    """
    d = pd.read_csv(work / "districts.csv")
    d = d[d.state_name == state]
    out = {"lower": d[f"flooded_km2__{scenario}__lower"].sum(), "upper": d[f"flooded_km2__{scenario}__upper"].sum(),
           "yearly": d["flooded_km2__yearly_high_water__rp1"].sum()}
    for b in ("lower", "upper"):
        cols = [c for c in d.columns if c.startswith("separate_flooded_km2__") and c.endswith(f"__{scenario}__{b}")]
        out[f"sep_{b}"] = float(d[cols].to_numpy().sum()) if cols else 0.0
    return out


def draw_state(spec: dict, state: str, scenarios: list[str], factor: int, zoom_deg: float) -> Path:
    """Render one state's review figure; return the PNG path."""
    import geopandas as gpd
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.colors import ListedColormap
    from matplotlib.patches import Patch, Rectangle

    work, thr = spec["work_dir"], spec["depth_threshold_m"]
    states = gpd.read_file(spec["admin_dir"] / "states_4326.geojson")
    districts = gpd.read_file(spec["admin_dir"] / "districts_4326.geojson")
    geom = states[states.state_name == state].geometry.union_all()
    dist = districts[districts.state_name == state]
    w, s, e, n = geom.bounds
    pad = 0.05
    bounds = [w - pad, s - pad, e + pad, n + pad]
    cmap = ListedColormap(COLOURS)

    # Small states (atolls): shrink the zoom so an island fills the panel.
    land_deg2 = states[states.state_name == state].to_crs("EPSG:7755").area.sum() / 1e6 / 12_000.0
    zoom_deg = float(min(zoom_deg, max(0.08, 2 * np.sqrt(land_deg2))))
    seps = [gpd.read_file(p).to_crs("EPSG:4326") for p in spec.get("separate_areas", {}).values()]
    seps = [g[g.intersects(geom)] for g in seps]
    first, ft = class_mosaic(work, scenarios[0], bounds, factor, thr)
    first = clip_to(first, ft, geom)
    zooms = hotspots(first, ft, zoom_deg) if (first >= 2).any() else []
    ncol = 1 + len(zooms)
    fig, axes = plt.subplots(len(scenarios), ncol, figsize=(6.2 * ncol, 6.6 * len(scenarios)), squeeze=False)
    for i, sc in enumerate(scenarios):
        cls, t = (first, ft) if i == 0 else class_mosaic(work, sc, bounds, factor, thr)
        cls = cls if i == 0 else clip_to(cls, t, geom)
        a = state_areas(work, state, sc)
        panels = [("Whole state", bounds, cls, t)]
        for j, zb in enumerate(zooms):
            zc, zt = class_mosaic(work, sc, zb, 1, thr)
            panels.append((f"Hotspot {j + 1} ({(zb[1] + zb[3]) / 2:.2f}N, {(zb[0] + zb[2]) / 2:.2f}E)",
                           zb, clip_to(zc, zt, geom), zt))
        for j, (title, b, c, tr) in enumerate(panels):
            ax = axes[i, j]
            ext = [tr.c, tr.c + c.shape[1] * tr.a, tr.f + c.shape[0] * tr.e, tr.f]
            ax.imshow(c, cmap=cmap, vmin=0, vmax=4, extent=ext, interpolation="nearest")
            dist.boundary.plot(ax=ax, color="#555555", linewidth=0.5)
            for g in seps:
                if len(g):
                    g.boundary.plot(ax=ax, color="#b5179e", linewidth=0.9, linestyle=":")
            ax.set_xlim(b[0], b[2])
            ax.set_ylim(b[1], b[3])
            ax.set_aspect(1 / np.cos(np.radians((b[1] + b[3]) / 2)))
            ax.tick_params(labelsize=7)
            if i == 0:
                ax.set_title(title, fontsize=10)
            if j == 0:
                sep_txt = (f"\nplus separately reported area: lower {a['sep_lower']:,.0f} · upper {a['sep_upper']:,.0f} km²"
                           if a["sep_upper"] > 0 else "")
                ax.set_ylabel(f"{LABELS.get(sc, sc)}\nlower {a['lower']:,.0f} km² · upper {a['upper']:,.0f} km²{sep_txt}",
                              fontsize=10)
                for zb in zooms:
                    ax.add_patch(Rectangle((zb[0], zb[1]), zb[2] - zb[0], zb[3] - zb[1],
                                           fill=False, ls="--", lw=0.8, color="#333333"))
            else:
                for _, row in dist.iterrows():
                    p = row.geometry.representative_point()
                    if b[0] < p.x < b[2] and b[1] < p.y < b[3]:
                        ax.text(p.x, p.y, row.district_name, fontsize=7, ha="center", color="#333333")
    yearly = state_areas(work, state, scenarios[0])["yearly"]
    handles = [Patch(color=COLOURS[k], label=CLASSES[k] + (f" ({yearly:,.0f} km²)" if k == 4 else ""))
               for k in (4, 3, 2, 1)]
    if any(len(g) for g in seps):
        from matplotlib.lines import Line2D
        handles.append(Line2D([], [], color="#b5179e", ls=":", label="Reported separately (" + ", ".join(spec["separate_areas"]) + ")"))
    fig.legend(handles=handles, loc="lower center", ncol=len(handles), frameon=False, fontsize=9)
    fig.suptitle(f"{state}: 100-year coastal flood extent, lower and upper estimates (depth ≥ {thr} m)\n"
                 + ("Screening estimate, connected flooding (Climate Central method, no inland drop) on DeltaDTM. "
                    if spec["rate_m_per_km"] == 0 else
                    f"Screening estimate, connected flooding with {spec['rate_m_per_km']} m/km inland drop on DeltaDTM. ")
                 + 
                 "Not checked against observed floods. Flood defences not represented.", fontsize=11)
    fig.tight_layout(rect=[0, 0.04, 1, 0.95])
    out = work / "review_maps" / f"{state.replace(' ', '_').replace('&', 'and').replace(',', '')}.png"
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=110)
    plt.close(fig)
    return out


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--spec", type=Path, required=True)
    parser.add_argument("--states", nargs="*", help="Default: every state in the spec")
    parser.add_argument("--scenarios", nargs="*", default=["baseline", "ssp585_2050"])
    parser.add_argument("--factor", type=int, default=4, help="Whole-state panel coarsening (block max)")
    parser.add_argument("--zoom-deg", type=float, default=0.5, help="Hotspot window size, degrees")
    parser.add_argument("--dry-run", action="store_true", help="List what would be drawn; draw nothing")
    args = parser.parse_args()
    spec = national_run.read_spec(args.spec)
    states = args.states or spec["states"]
    print(f"{len(states)} states x {args.scenarios} -> {spec['work_dir'] / 'review_maps'}")
    if args.dry_run:
        return
    for st in states:
        print(st, draw_state(spec, st, args.scenarios, args.factor, args.zoom_deg), flush=True)


if __name__ == "__main__":
    main()
