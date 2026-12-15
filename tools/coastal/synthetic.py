"""Create a tiny, artificial coastal floodplain near Paradip for functional tests.

The arbitrary terrain, vertical reference, hydrograph and SLR values are not
observations or design estimates. No synthetic output is suitable for risk use.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
from pyproj import Transformer
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import Point, box

from tools.coastal.pipeline import digest, save_json


def create_case(root: Path, solver_sha256: str) -> Path:
    """Write a deterministic 20×12 test with wet, dry, missing and marine cells."""
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=False)
    crs, x0, y0, dx = "EPSG:32645", 430000, 2250000, 100
    width, height = 20, 12
    transform = from_origin(x0, y0 + height * dx, dx, dx)
    terrain = np.tile(
        np.array(
            [
                -2,
                -2,
                -1,
                0,
                0.2,
                0.4,
                0.6,
                0.8,
                1,
                1.2,
                1.4,
                1.6,
                1.8,
                2,
                2.5,
                3,
                3.5,
                4,
                5,
                6,
            ],
            dtype="float32",
        ),
        (height, 1),
    )
    terrain[3, 9] = -9999
    # Missing terrain enclosed by coast-connected candidates exercises NoData.
    marine = np.zeros_like(terrain, dtype="uint8")
    marine[:, :3] = 1
    for name, data in (
        ("terrain", terrain),
        ("roughness", np.full_like(terrain, 0.035)),
        ("marine", marine),
    ):
        with rasterio.open(
            root / f"{name}.tif",
            "w",
            driver="GTiff",
            width=width,
            height=height,
            count=1,
            dtype=data.dtype,
            crs=crs,
            transform=transform,
            nodata=255 if name == "marine" else -9999,
        ) as dst:
            dst.write(data, 1)
    gpd.GeoDataFrame(
        {"name": ["physical coastal test domain"]},
        geometry=[box(x0, y0, x0 + width * dx, y0 + height * dx)],
        crs=crs,
    ).to_file(root / "domain.geojson", driver="GeoJSON")
    # One forcing location per open-ocean edge cell, all with the same level.
    ids = [f"ocean_{r:02d}" for r in range(height)]
    points = [Point(x0 + dx / 2, y0 + (r + 0.5) * dx) for r in range(height)]
    gpd.GeoDataFrame({"boundary_id": ids}, geometry=points, crs=crs).to_file(
        root / "boundary.geojson", driver="GeoJSON"
    )
    # Unequal admin areas make averaging child percentages detectably wrong.
    gpd.GeoDataFrame(
        {"admin_id": ["B001", "B002"], "district_id": ["D001", "D001"]},
        geometry=[
            box(x0, y0, x0 + 800, y0 + 1200),
            box(x0 + 800, y0, x0 + 2000, y0 + 1200),
        ],
        crs=crs,
    ).to_file(root / "blocks.geojson", driver="GeoJSON")
    gpd.GeoDataFrame(
        {"admin_id": ["D001"]}, geometry=[box(x0, y0, x0 + 2000, y0 + 1200)], crs=crs
    ).to_file(root / "districts.geojson", driver="GeoJSON")
    time = pd.date_range("2020-01-01", periods=13, freq="5min", tz="UTC")
    levels = 1.5 * np.sin(np.linspace(0, np.pi, len(time))) ** 2
    hydro = pd.DataFrame(
        {"time": time.strftime("%Y-%m-%dT%H:%M:%SZ"), **{i: levels for i in ids}}
    )
    hydro.to_csv(root / "hydrograph.csv", index=False)
    lon, lat = Transformer.from_crs(crs, 4326, always_xy=True).transform(x0, y0)
    records = []
    for scenario in ("ssp245", "ssp585"):
        for year, value in ((2020, 100), (2030, 150), (2050, 300), (2070, 500)):
            records.append(
                dict(
                    scenario=scenario,
                    year=year,
                    quantile=0.5,
                    relative_sea_level_mm=value,
                    location_id="synthetic_paradip",
                    longitude=lon,
                    latitude=lat,
                )
            )
    pd.DataFrame(records).to_csv(root / "slr.csv", index=False)
    inputs = {
        name: {
            "path": name
            + (
                ".tif"
                if name in ("terrain", "roughness", "marine")
                else ".csv"
                if name in ("hydrograph", "slr")
                else ".geojson"
            ),
            "source": "IRT deterministic synthetic functional test; not real pilot data",
        }
        for name in (
            "terrain",
            "roughness",
            "marine",
            "domain",
            "boundary",
            "blocks",
            "districts",
            "hydrograph",
            "slr",
        )
    }
    inputs["terrain"]["units"] = "m"
    inputs["roughness"]["units"] = "s m-1/3"
    c = dict(
        synthetic=True,
        work_dir="run",
        inputs=inputs,
        scenario=dict(
            ssp="ssp585", year=2050, return_period_years=100, slr_quantile=0.5
        ),
        depth_threshold_m=0.1,
        minimum_coverage=0.99,
        connectivity_ceiling_m=10,
        connectivity_rationale="Artificial open western ocean; retain four-neighbour connected terrain below 10 m; administrative boundaries are reporting only.",
        initial_water_level_m=0,
        maximum_slr_distance_m=200000,
        slr_location_id="synthetic_paradip",
        references=dict(
            terrain_datum="SYNTHETIC_MSL",
            water_level_datum="SYNTHETIC_MSL",
            initial_datum="SYNTHETIC_MSL",
            model_datum="SYNTHETIC_MSL",
            datum_evidence="All artificial elevations constructed on one arbitrary datum; no transformation",
            slr_baseline="1995-2014",
            event_slr_reference_year=2020,
        ),
        event=dict(
            units="m",
            timezone="UTC",
            start="2020-01-01T00:00:00Z",
            stop="2020-01-01T01:00:00Z",
            duration_seconds=3600,
            return_period_years=100,
            return_level_m=1.5,
            return_level_source="Artificial 1.5 m peak labelled RP100 for plumbing only; no frequency inference",
            shape_source="Analytic synthetic sin-squared pulse sampled every 300 s",
            shape_description="1 hour sin-squared pulse, zero at endpoints, peak at 30 min",
            future_storm_assumption="stationary design event; additive relative SLR only",
        ),
        maximum_forcing_gap_seconds=300,
        map_interval_seconds=300,
        timeout_seconds=120,
        solver=dict(version="SFINCS 2.3.0 mt Faber", sha256=solver_sha256),
    )
    path = root / "config.json"
    save_json(path, c)
    return path


def main() -> None:
    """Generate synthetic source files, recording an operator-supplied solver pin."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--directory", type=Path, required=True, help="New output directory"
    )
    parser.add_argument("--executable", type=Path, required=True)
    args = parser.parse_args()
    print(create_case(args.directory, digest(args.executable)))


if __name__ == "__main__":
    main()
