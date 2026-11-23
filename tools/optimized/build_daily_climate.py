"""Publish a bounded, read-only-source district daily climate pilot."""

from __future__ import annotations

import argparse
import hashlib
import json
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory

import geopandas as gpd
import numpy as np
import pandas as pd
import xarray as xr

from india_resilience_tool.compute.daily_climate import area_weighted_daily
from india_resilience_tool.compute.drought_risk_gridfirst import pr_to_mm_per_day_strict, temperature_to_celsius_strict
from india_resilience_tool.compute.gridfirst_spatial import (
    DEFAULT_ANALYSIS_CRS, bbox_to_index_range, boundary_content_hash, build_area_weights, dataset_grid_spec,
    normalize_lat_lon, subset_grid_by_index,
)
from india_resilience_tool.data.adm2_loader import ensure_key_column, load_local_adm2
from india_resilience_tool.data.daily_climate import DAILY_COLUMNS, DAILY_UNITS, DailyProduct
from india_resilience_tool.utils.naming import alias
from paths import get_paths_config

IMD_VARIABLES = {"pr": "rain", "tasmax": "tmax", "tasmin": "tmin"}


def _select_districts(boundary: Path, labels: list[str]) -> gpd.GeoDataFrame:
    gdf = load_local_adm2(boundary, tolerance=0, bbox=None, min_area=0)
    gdf = ensure_key_column(gdf, district_col="district_name", alias_fn=alias, key_col="unit_key")
    keys = []
    for label in labels:
        state, sep, district = label.partition(":")
        if not sep or not alias(state) or not alias(district):
            raise ValueError("Use --district 'State:District' for every district")
        keys.append(f"{alias(state)}|{alias(district)}")
    selected = gdf.loc[gdf["unit_key"].isin(keys), ["unit_key", "state_name", "district_name", "geometry"]]
    found = set(selected["unit_key"])
    if found != set(keys):
        raise ValueError(f"Boundary keys not found: {', '.join(sorted(set(keys) - found))}")
    selected = selected.dissolve(by="unit_key", as_index=False)
    if selected.geometry.is_empty.any() or not selected.is_valid.all():
        raise ValueError("The selected boundaries must have valid polygon geometries")
    return selected


class _DistrictReducer:
    def __init__(self, districts: gpd.GeoDataFrame) -> None:
        self.districts = districts
        self.areas = districts.to_crs(DEFAULT_ANALYSIS_CRS).set_index("unit_key").geometry.area.to_dict()
        self._grids = {}

    def reduce(self, da: xr.DataArray, model: str, year: int, variable: str, *, observed: bool = False) -> pd.DataFrame:
        grid = dataset_grid_spec(da.to_dataset(name="daily"))
        cached = self._grids.get(grid)
        if cached is None:
            cached = []
            for index, row in self.districts.iterrows():
                bounds = bbox_to_index_range(grid.lat, grid.lon, row.geometry.bounds, buffer_cells=1)
                sample = subset_grid_by_index(da, bounds)
                one = self.districts.loc[[index]].copy()
                # The spatial helper groups by district_name. Use the canonical key for the join.
                one["district_name"] = row.unit_key
                weights = build_area_weights(one, dataset_grid_spec(sample.to_dataset(name="daily")))
                if weights.empty:
                    raise ValueError(f"The input grid does not overlap {row.unit_key}")
                cached.append((row, bounds, weights))
            self._grids[grid] = cached
        years = da.time.dt.year.values
        if len(years) == 0 or not np.all(years == year):
            raise ValueError(f"{model} {year} contains no dates or dates from a different year")
        dates = pd.DataFrame({"calendar": str(da.time.dt.calendar), "year": years,
                              "month": da.time.dt.month.values, "day": da.time.dt.day.values})
        if dates.duplicated().any():
            raise ValueError(f"{model} {year} contains duplicate daily dates")
        frames = []
        for row, bounds, weights in cached:
            subset = subset_grid_by_index(da, bounds).transpose("time", "lat", "lon")
            if not observed:
                subset = pr_to_mm_per_day_strict(subset) if variable == "pr" else temperature_to_celsius_strict(subset)
            values = subset.values[:, weights.lat_index.to_numpy(), weights.lon_index.to_numpy()]
            values = np.where(values >= 0 if variable == "pr" else values > -90, values, np.nan)
            mean, coverage = area_weighted_daily(values, weights.area_m2.to_numpy(), self.areas[row.unit_key])
            frames.append(dates.assign(unit_key=row.unit_key, state=row.state_name, district=row.district_name,
                                       block="", model=model, value=mean, valid_area_fraction=coverage))
        return pd.concat(frames, ignore_index=True)[list(DAILY_COLUMNS)]


def _product_files(args: argparse.Namespace) -> list[tuple[str, str, str, str | None, list[tuple[str, int, Path]]]]:
    products = []
    if args.imd_root:
        for variable, directory in IMD_VARIABLES.items():
            files = [("IMD", int(path.stem), path) for path in sorted((args.imd_root / directory).iterdir())
                     if path.suffix.lower() == ".grd" and path.stem.isdigit()]
            if files:
                products.append(("observed", "IMD gridded observations", variable, None, files))
    if args.nex_root:
        first, last = args.nex_years
        for variable in DAILY_UNITS:
            inputs = [(model, year, args.nex_root / args.scenario / variable / model / f"{year}.nc")
                      for model in args.model for year in range(first, last + 1)]
            files = [(model, year, path) for model, year, path in inputs if path.is_file()]
            if files:
                products.append(("projection", "Local NEX-GDDP-CMIP6 r1i1p1f1 daily inputs", variable, args.scenario, files))
    if not products:
        raise ValueError("No daily input files matched the selected products")
    return products


def _nex_frame(path: Path, variable: str, model: str, year: int, reducer: _DistrictReducer) -> pd.DataFrame:
    with xr.open_dataset(path) as source:
        da = normalize_lat_lon(source)[variable]
        return reducer.reduce(da, model, year, variable)


def _imd_frame(root: Path, variable: str, year: int, reducer: _DistrictReducer) -> pd.DataFrame:
    import imdlib

    name = IMD_VARIABLES[variable]
    da = normalize_lat_lon(imdlib.open_data(name, year, year, "yearwise", str(root)).get_xarray())[name]
    return reducer.reduce(da, "IMD", year, variable, observed=True)


def main(argv: list[str] | None = None) -> int:
    """Build an immutable daily dataset using an explicit, bounded list of districts."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--district", required=True, action="append", help="State:District. Repeat to include more districts.")
    parser.add_argument("--output", type=Path, required=True, help="New pilot directory. Existing outputs are preserved.")
    parser.add_argument("--boundary", type=Path, default=get_paths_config().districts_path)
    parser.add_argument("--imd-root", type=Path)
    parser.add_argument("--nex-root", type=Path)
    parser.add_argument("--nex-years", type=int, nargs=2, metavar=("FIRST", "LAST"))
    parser.add_argument("--model", action="append")
    parser.add_argument("--scenario", default="ssp245", choices=("ssp245", "ssp585"))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.nex_root and (not args.model or not args.nex_years or not 0 <= args.nex_years[1] - args.nex_years[0] <= 70):
        parser.error("--nex-root requires --model and an ordered --nex-years range spanning up to 71 years")
    if args.output.exists():
        parser.error("Choose a new output directory")
    products = _product_files(args)
    if args.dry_run:
        for kind, _, variable, scenario, files in products:
            print(f"{kind} {variable} {scenario or ''} · {len(files)} source files")
        return 0

    districts = _select_districts(args.boundary, args.district)
    reducer = _DistrictReducer(districts)
    manifest = {"schema_version": 1, "boundary_sha256": boundary_content_hash(args.boundary), "products": [],
                "source_inventory": []}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=args.output.parent) as temp:
        stage = Path(temp) / "bundle"
        stage.mkdir()
        for kind, source, variable, scenario, files in products:
            name = f"{kind}-{scenario or 'imd'}-{variable}.parquet"
            print(f"Building {name} from {len(files)} source files", flush=True)
            frames = [(_imd_frame(args.imd_root, variable, year, reducer) if kind == "observed"
                       else _nex_frame(path, variable, model, year, reducer)) for model, year, path in files]
            frame = pd.concat(frames, ignore_index=True).sort_values(["unit_key", "model", "year", "month", "day"])
            frame.to_parquet(stage / name, index=False, row_group_size=8192)
            entry = DailyProduct(kind, source, scenario, variable, "district", name,
                                 sorted(set(frame.model)), sorted(set(int(year) for year in frame.year)),
                                 sorted(set(frame.unit_key)))
            manifest["products"].append(asdict(entry))
            # Inventory fingerprint records the exact files and versions reused by this run.
            inventory = [{"path": str(path), "size": path.stat().st_size, "mtime_ns": path.stat().st_mtime_ns}
                         for _, _, path in files]
            manifest["source_inventory"].append({"partition": name, "files": inventory,
                "sha256": hashlib.sha256(json.dumps(inventory, sort_keys=True).encode()).hexdigest()})
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        stage.rename(args.output)
    print(f"Published {len(products)} daily partitions to {args.output}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
