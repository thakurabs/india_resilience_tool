"""Side-by-side maps for comparison with Climate Central's Coastal Risk Screening Tool — CHG-0813d.

For each region, two panels at Climate Central's settings (100-year flood + AR6
median sea-level rise, COAST-RP levels, connected areas only):

* left:  our run with Climate Central's method (no inland drop), so the only
         remaining difference from their map is terrain (DeltaDTM vs CoastalDEM);
* right: our lower estimate with the 0.2 m/km inland drop (our method).

Also prints, per region, the Climate Central URL with the same settings and
centre, so their map can be opened and screenshotted for the side-by-side.

Usage (repo root, irt env):
    python docs/coastal/evidence/climate_central_comparison_20261107/compare_regions.py \
        scratch/coastal/national_india_20261108_v3 [--ssp ssp245] [--year 2050]
"""

from __future__ import annotations

import argparse
from pathlib import Path

import geopandas as gpd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import rasterio  # noqa: E402

HERE = Path(__file__).resolve().parent
# name: (west, south, east, north, Climate Central zoom, places to label)
REGIONS = {
    "Odisha": (84.8, 19.2, 88.2, 21.9, 8, {"Paradip": (86.61, 20.26), "Puri": (85.83, 19.81),
                                            "Balasore": (86.93, 21.49), "Bhubaneswar": (85.82, 20.30)}),
    "Sundarbans_Kolkata": (87.6, 21.4, 89.2, 22.9, 9, {"Kolkata": (88.36, 22.57), "Haldia": (88.06, 22.03),
                                                        "Digha": (87.51, 21.63)}),
    "Mumbai": (72.6, 18.8, 73.2, 19.5, 10, {"Mumbai": (72.83, 18.96), "Thane": (72.98, 19.20),
                                             "Navi Mumbai": (73.03, 19.03)}),
    "Kochi_Alappuzha": (76.1, 9.2, 76.6, 10.2, 10, {"Kochi": (76.27, 9.97), "Alappuzha": (76.34, 9.50)}),
    "Kutch": (68.2, 22.2, 71.0, 24.0, 8, {"Bhuj": (69.67, 23.25), "Kandla": (70.22, 23.03),
                                          "Mandvi": (69.35, 22.83)}),
}
FACTOR = {8: 6, 9: 3, 10: 2}  # coarsening of the 30 m grid per zoom (block maximum)


def cc_url(west: float, south: float, east: float, north: float, zoom: int, ssp: str, year: int) -> str:
    """Climate Central map URL with the settings that match our no-drop run."""
    pathway = {"ssp245": "ssp2rcp45", "ssp585": "ssp5rcp85"}[ssp]
    lon, lat = (west + east) / 2, (south + north) / 2
    return (f"https://coastal.climatecentral.org/map/{zoom}/{lon:.4f}/{lat:.4f}/?theme=sea_level_rise&map_type=year"
            f"&basemap=roadmap&contiguous=true&elevation_model=best_available&forecast_year={year}"
            f"&pathway={pathway}&percentile=p50&return_level=return_level_100&rl_model=coast_rp"
            f"&slr_model=ipcc_2021_med")


def wet_mosaic(run_dir: Path, window: tuple[float, float, float, float], factor: int, rule: str = "any"):
    """Wet (depth >= 0.1 m) and land masks over ``window`` from all depth tiles.

    ``rule``: "any" = a coarse cell is wet if any fine cell is (shows small floods);
    "majority" = wet if at least half its land cells are (closer to a resampled web map).
    """
    w, s, e, n = window
    res = out = land = None
    for f in sorted(run_dir.glob("*.tif")):
        lat, lon = int(f.stem[1:3]), int(f.stem[4:7])
        if lon + 1 <= w or lon >= e or lat + 1 <= s or lat >= n:
            continue
        with rasterio.open(f) as r:
            d = r.read(1, masked=True).astype(float).filled(np.nan)
            t = r.transform
        if res is None:
            res = t.a * factor
            out = np.zeros((int(np.ceil((n - s) / res)), int(np.ceil((e - w) / res))), dtype=bool)
            land = out.copy()
        h, wd = -(-d.shape[0] // factor) * factor, -(-d.shape[1] // factor) * factor
        pad = np.full((h, wd), np.nan)
        pad[: d.shape[0], : d.shape[1]] = d
        blk = pad.reshape(h // factor, factor, wd // factor, factor)
        lnd = np.isfinite(blk).any(axis=(1, 3))
        if rule == "majority":
            nland = np.isfinite(blk).sum(axis=(1, 3))
            wet = (np.nan_to_num(blk) >= 0.1).sum(axis=(1, 3)) >= np.maximum(nland, 1) / 2
        else:
            wet = (np.nan_to_num(blk) >= 0.1).any(axis=(1, 3))
        r0, c0 = int(round((n - t.f) / res)), int(round((t.c - w) / res))
        rs0, cs0 = max(r0, 0), max(c0, 0)
        rs1, cs1 = min(r0 + wet.shape[0], out.shape[0]), min(c0 + wet.shape[1], out.shape[1])
        if rs1 > rs0 and cs1 > cs0:
            out[rs0:rs1, cs0:cs1] |= wet[rs0 - r0: rs1 - r0, cs0 - c0: cs1 - c0]
            land[rs0:rs1, cs0:cs1] |= lnd[rs0 - r0: rs1 - r0, cs0 - c0: cs1 - c0]
    return out, land, res


def main() -> None:
    """Render one PNG per region and print the matching Climate Central links."""
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("work_dir", type=Path)
    ap.add_argument("--ssp", default="ssp245", choices=["ssp245", "ssp585"])
    ap.add_argument("--year", type=int, default=2050, choices=[2050])
    args = ap.parse_args()
    states = gpd.read_file(Path("../irt_data/states_4326.geojson"))
    out_dir = HERE / "regions"
    out_dir.mkdir(exist_ok=True)
    links = []
    for name, (w, s, e, n, zoom, places) in REGIONS.items():
        window = (w, s, e, n)
        panels = [(f"rp100_nodrop_{args.ssp}_{args.year}__comparison",
                   "Ours with Climate Central's settings\n(100-year + SLR, connected, no inland drop)"),
                  (f"{args.ssp}_{args.year}__lower", "Ours, lower estimate\n(same water level, 0.2 m/km inland drop)")]
        fig, axes = plt.subplots(1, 2, figsize=(13, 6.8))
        for ax, (run, title) in zip(axes, panels):
            wet, land, res = wet_mosaic(args.work_dir / "depth" / run, window, FACTOR[zoom])
            img = np.full(wet.shape + (3,), [0.53, 0.82, 0.92])
            img[land] = [0.84, 0.91, 0.84]
            img[wet] = [0.94, 0.42, 0.42]
            ax.imshow(img, extent=[w, e, s, n], interpolation="nearest")
            states.cx[w:e, s:n].boundary.plot(ax=ax, color="#666666", linewidth=0.6)
            for label, (x, y) in places.items():
                ax.plot(x, y, "ko", ms=3)
                ax.text(x + 0.01 * (e - w), y + 0.01 * (n - s), label, fontsize=8)
            ax.set_xlim(w, e)
            ax.set_ylim(s, n)
            ax.set_aspect(1 / np.cos(np.radians((s + n) / 2)))
            ax.set_title(title, fontsize=10)
            cell_km2 = (res * 111.32 * np.cos(np.radians((s + n) / 2))) * (res * 110.574)
            ax.text(0.02, 0.02, f"~{wet.sum() * cell_km2:,.0f} km² in window (coarse cells)",
                    transform=ax.transAxes, fontsize=8, bbox=dict(fc="white", alpha=0.7, lw=0))
        fig.suptitle(f"{name.replace('_', ' / ')}: land below the 100-year flood level in {args.year} "
                     f"({args.ssp.upper()}, AR6 median, COAST-RP), DeltaDTM terrain", fontsize=11)
        fig.tight_layout()
        png = out_dir / f"{name}_{args.ssp}_{args.year}.png"
        fig.savefig(png, dpi=110)
        plt.close(fig)
        links.append((name, png.name, cc_url(w, s, e, n, zoom, args.ssp, args.year)))
        print(png)
    with open(out_dir / f"climate_central_links_{args.ssp}_{args.year}.md", "w") as f:
        f.write(f"# Climate Central links matching our maps ({args.ssp}, {args.year})\n\n")
        for name, png, url in links:
            f.write(f"- **{name.replace('_', ' / ')}** (ours: `{png}`): {url}\n")
    for name, _, url in links:
        print(name, url)


if __name__ == "__main__":
    main()
