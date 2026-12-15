"""Our maps over the three regional extents of the Climate Central screenshots (10 Nov 2026).

Climate Central settings: sea level rise + 100-year flood, SSP5-8.5 (unchecked pollution),
medium luck (median), IPCC 2021 leading consensus, 2050, isolated areas excluded.
Left: ours with the same settings (no inland drop). Right: our lower estimate (0.2 m/km drop).
Our tiles cover India (plus slivers of neighbours), so compare India only.

Usage (repo root, irt env):
    python docs/coastal/evidence/climate_central_comparison_20261107/compare_screenshots.py \
        scratch/coastal/national_india_20261108_v3 [any|majority]
"""
import sys
from pathlib import Path

import geopandas as gpd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from compare_regions import wet_mosaic  # noqa: E402

EXTENTS = {  # W, S, E, N read off the screenshots
    "east_odisha_bengal": (78.0, 15.5, 93.5, 25.8),
    "west_gujarat_mumbai": (61.5, 17.5, 83.0, 28.5),
    "south_kerala_tamilnadu": (70.0, 5.5, 83.5, 17.5),
}
HERE = Path(__file__).resolve().parent


def main(work: Path, rule: str = "any") -> None:
    states = gpd.read_file(Path("../irt_data/states_4326.geojson"))
    for name, (w, s, e, n) in EXTENTS.items():
        fig, axes = plt.subplots(1, 2, figsize=(15, 6.2))
        for ax, (run, title) in zip(axes, [
                ("rp100_nodrop_ssp585_2050__comparison", "Ours, Climate Central's settings (no inland drop)"),
                ("ssp585_2050__lower", "Ours, lower estimate (0.2 m/km inland drop)")]):
            wet, land, res = wet_mosaic(work / "depth" / run, (w, s, e, n), 32, rule)
            img = np.full(wet.shape + (3,), [0.53, 0.82, 0.92])
            img[land] = [0.84, 0.91, 0.84]
            img[wet] = [0.94, 0.42, 0.42]
            ax.set_facecolor([0.93, 0.93, 0.90])
            states.cx[w:e, s:n].plot(ax=ax, color=[0.84, 0.91, 0.84], linewidth=0, zorder=1)
            ax.imshow(np.dstack([img, (land | wet).astype(float)]), extent=[w, e, s, n], interpolation="nearest", zorder=2)
            states.cx[w:e, s:n].boundary.plot(ax=ax, color="#888888", linewidth=0.4, zorder=3)
            ax.set_xlim(w, e); ax.set_ylim(s, n)
            ax.set_aspect(1 / np.cos(np.radians((s + n) / 2)))
            ax.set_title(title, fontsize=10)
        fig.suptitle(f"Land below the 100-year flood level in 2050, SSP5-8.5 (AR6 median, COAST-RP), DeltaDTM; ~1 km cells, rule: {rule}", fontsize=11)
        fig.tight_layout()
        out = HERE / "regions" / f"screenshot_extent_{name}_{rule}.png"
        fig.savefig(out, dpi=100); plt.close(fig); print(out)


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else "any")
