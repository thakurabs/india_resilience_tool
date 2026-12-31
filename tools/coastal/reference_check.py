"""Compare national static coastal results with an independent product (CHG-0815).

Reads already-downloaded WRI Aqueduct Floods v2 coastal inundation rasters
(1 km, global) and the national run's ``districts.csv``, and writes per-district
flooded areas side by side. Downloads nothing; read-only on its inputs.

Usage:
    python -m tools.coastal.reference_check --aqueduct-dir scratch/coastal/refs_20261106/aqueduct \
        --districts docs/coastal/evidence/national_odisha_20261106/districts.csv \
        --state Odisha --output docs/coastal/evidence/national_odisha_20261106/reference_comparison/aqueduct_district_areas.csv
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import numpy as np
import pandas as pd

# Aqueduct file -> label. "rcp8p5_nosub_2050" is the closest Aqueduct match to SSP5-8.5 2050.
AQUEDUCT = {
    "inuncoast_historical_nosub_hist_rp0001_5.tif": "aqueduct_today_rp1_5",
    "inuncoast_historical_nosub_hist_rp0100_0.tif": "aqueduct_today_rp100",
    "inuncoast_rcp8p5_nosub_2050_rp0100_0.tif": "aqueduct_rcp85_2050_rp100",
}
OURS = {
    "ours_yearly_high_water_rp1": "flooded_km2__yearly_high_water__rp1",
    "ours_today_lower": "flooded_km2__baseline__lower",
    "ours_today_upper": "flooded_km2__baseline__upper",
    "ours_ssp585_2050_lower": "flooded_km2__ssp585_2050__lower",
    "ours_ssp585_2050_upper": "flooded_km2__ssp585_2050__upper",
}


def aqueduct_areas(path: Path, districts, threshold_m: float) -> np.ndarray:
    """Flooded area (km2, depth > threshold) per district polygon from one Aqueduct raster."""
    import rasterio
    from rasterio.features import rasterize
    from rasterio.windows import from_bounds

    west, south, east, north = districts.total_bounds
    with rasterio.open(path) as src:
        win = from_bounds(west - 0.1, south - 0.1, east + 0.1, north + 0.1, src.transform)
        win = win.round_offsets().round_lengths()
        depth = src.read(1, window=win).astype(float)
        t = src.window_transform(win)
        if src.nodata is not None:
            depth[depth == src.nodata] = np.nan
    lat = t.f + (np.arange(depth.shape[0]) + 0.5) * t.e
    cell_km2 = (t.a * 111.32 * np.cos(np.radians(lat)))[:, None] * (abs(t.e) * 110.574) * np.ones((1, depth.shape[1]))
    idx = rasterize(((g, i) for i, g in enumerate(districts.geometry)), out_shape=depth.shape,
                    transform=t, fill=-1, dtype="int32")
    wet = (idx >= 0) & (depth > threshold_m)
    return np.bincount(idx[wet], weights=cell_km2[wet], minlength=len(districts))


def main() -> None:
    """CLI entry point."""
    import geopandas as gpd

    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--aqueduct-dir", type=Path, required=True)
    p.add_argument("--districts", type=Path, required=True, help="national_run districts.csv")
    p.add_argument("--state", required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--threshold-m", type=float, default=0.10)
    p.add_argument("--admin-dir", type=Path, default=Path(os.environ.get("IRT_DATA_DIR", "../irt_data")))
    a = p.parse_args()
    polys = gpd.read_file(a.admin_dir / "districts_4326.geojson")
    polys = polys[polys.state_name == a.state].reset_index(drop=True)
    out = pd.DataFrame({"district_name": polys.district_name})
    for name, label in AQUEDUCT.items():
        out[label] = aqueduct_areas(a.aqueduct_dir / name, polys, a.threshold_m)
    ours = pd.read_csv(a.districts)
    ours = ours[ours.state_name == a.state][["district_name", *OURS.values()]]
    out = out.merge(ours.rename(columns={v: k for k, v in OURS.items()}), on="district_name", how="left").fillna(0.0)
    out = out[out.drop(columns="district_name").sum(axis=1) > 0]
    total = out.drop(columns="district_name").sum().to_frame().T
    total.insert(0, "district_name", f"{a.state} total")
    out = pd.concat([out, total], ignore_index=True).round(1)
    a.output.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(a.output, index=False)
    print(out.to_string(index=False))


if __name__ == "__main__":
    main()
