"""Publish a bounded, read-only-source district daily climate pilot."""

from __future__ import annotations

import argparse
import hashlib
import json
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, replace
from io import BytesIO
from pathlib import Path
from shutil import copy2, rmtree
from tempfile import TemporaryDirectory

import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import xarray as xr

from india_resilience_tool.compute.daily_climate import area_weighted_daily
from india_resilience_tool.compute.drought_risk_gridfirst import pr_to_mm_per_day_strict, temperature_to_celsius_strict
from india_resilience_tool.compute.gridfirst_spatial import (
    DEFAULT_ANALYSIS_CRS, bbox_to_index_range, boundary_content_hash, build_area_weights, dataset_grid_spec,
    normalize_lat_lon, subset_grid_by_index,
)
from india_resilience_tool.data.adm2_loader import ensure_key_column, load_local_adm2
from india_resilience_tool.data.daily_climate import DAILY_COLUMNS, DAILY_UNITS, DailyClimateReader, DailyProduct
from india_resilience_tool.utils.naming import alias
from paths import get_paths_config

IMD_VARIABLES = {"pr": "rain", "tasmax": "tmax", "tasmin": "tmin"}
NEX_SOURCE = "Local NEX-GDDP-CMIP6 r1i1p1f1 daily inputs"
TMAX_SEGMENTS = {"historical": (1951, 2014), "ssp245": (2015, 2100), "ssp585": (2015, 2100)}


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
                products.append(("projection", NEX_SOURCE, variable, args.scenario, files))
    if not products:
        raise ValueError("No daily input files matched the selected products")
    return products


def _nex_frame(path: Path, variable: str, model: str, year: int, reducer: _DistrictReducer, *,
               buffered: bool = False) -> pd.DataFrame:
    # Buffer one annual file to avoid repeated small disk reads when cutting
    # several district windows from the same compressed NetCDF input.
    with xr.open_dataset(BytesIO(path.read_bytes()) if buffered else path) as source:
        da = normalize_lat_lon(source)[variable]
        return reducer.reduce(da, model, year, variable)


def _imd_frame(root: Path, variable: str, year: int, reducer: _DistrictReducer) -> pd.DataFrame:
    import imdlib

    name = IMD_VARIABLES[variable]
    da = normalize_lat_lon(imdlib.open_data(name, year, year, "yearwise", str(root)).get_xarray())[name]
    return reducer.reduce(da, "IMD", year, variable, observed=True)


def _tmax_model_parts(job: tuple[gpd.GeoDataFrame, Path, str, dict[str, dict[int, Path]]]) -> str:
    """Reduce one model and write separate historical and scenario partitions."""
    districts, stage, model, sources = job
    reducer = _DistrictReducer(districts)
    for segment, files in sources.items():
        if files:
            rows = pd.concat([_nex_frame(path, "tasmax", model, year, reducer, buffered=True)
                              for year, path in files.items()], ignore_index=True)
            rows.sort_values(["unit_key", "year", "month", "day"]).to_parquet(
                stage / f"{segment}-{model}.parquet", index=False, row_group_size=8192,
            )
    return model


def _expand_tmax(args: argparse.Namespace) -> int:
    """Publish all locally available daily Tmax models, with an explicit source inventory."""
    base = DailyClimateReader(args.base_bundle)
    boundary_hash = boundary_content_hash(args.boundary)
    if base.metadata.get("boundary_sha256") != boundary_hash:
        raise ValueError("The daily pilot boundary differs from the base bundle")
    districts = _select_districts(args.boundary, args.district)
    original = [p for p in base.products if p.source_kind == "projection" and p.variable == "tasmax"]
    if not original or any(set(p.unit_keys) != set(districts.unit_key) for p in original):
        raise ValueError("Use the same districts as the base Tmax product")
    available = {}
    for segment, (first, last) in TMAX_SEGMENTS.items():
        root = args.nex_root / segment / "tasmax"
        available[segment] = {folder.name: files for folder in sorted(root.glob("*")) if folder.is_dir()
                              and (files := {year: path for year in range(first, last + 1)
                                             if (path := folder / f"{year}.nc").is_file()})}
        print(f"{segment}: {len(available[segment])} models, "
              f"{sum(map(len, available[segment].values()))} daily files.", flush=True)
    models = sorted(set().union(*(set(group) for group in available.values())))
    if not available["historical"] or not (available["ssp245"] or available["ssp585"]):
        raise ValueError("Expansion needs historical and future daily Tmax inputs")
    inputs = {model: {segment: group.get(model, {}) for segment, group in available.items()} for model in models}
    inventory = {}
    for model, segments in inputs.items():
        inventory[model] = {}
        for segment, files in segments.items():
            first, last = TMAX_SEGMENTS[segment]
            inventory[model][segment] = {
                "missing_years": sorted(set(range(first, last + 1)) - set(files)),
                "files": [{"year": year, "path": str(path), "size": (stat := path.stat()).st_size,
                           "mtime_ns": stat.st_mtime_ns} for year, path in files.items()],
            }
    if args.dry_run:
        incomplete = sum(bool(item["missing_years"]) for segments in inventory.values() for item in segments.values())
        print(f"{incomplete} of {len(models) * len(TMAX_SEGMENTS)} model/segment combinations have missing years.")
        return 0
    retained = [p for p in base.products if p.source_kind == "projection" and p.variable != "tasmax"]
    output = args.output
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as temp:
        stage = Path(temp)
        with ProcessPoolExecutor(max_workers=args.workers) as pool:
            for model in pool.map(_tmax_model_parts, ((districts, stage, model, inputs[model]) for model in models)):
                print(f"Reduced daily Tmax for {model}.", flush=True)
        products = list(retained)
        output.mkdir(exist_ok=False)
        try:
            for entry in retained:
                copy2(base.root / entry.path, output / entry.path)
            for scenario in ("ssp245", "ssp585"):
                if not available[scenario]:
                    continue
                # Use the union so historical-only and future-only models retain their available years.
                roster = sorted(set(available["historical"]) | set(available[scenario]))
                years = sorted({year for model in roster for segment in ("historical", scenario)
                                for year in inputs[model][segment]})
                name = f"projection-{scenario}-tasmax.parquet"
                parts = [stage / f"{segment}-{model}.parquet" for model in roster
                         for segment in ("historical", scenario) if inputs[model][segment]]
                with pq.ParquetWriter(output / name, pq.read_schema(parts[0])) as writer:
                    for part in parts:
                        writer.write_table(pq.read_table(part), row_group_size=8192)
                products.append(DailyProduct("projection", NEX_SOURCE, scenario, "tasmax", "district",
                                             name, roster, years, sorted(districts.unit_key), 2014))
            manifest = {"schema_version": 1, "boundary_sha256": boundary_hash,
                        "base_manifest_sha256": hashlib.sha256((base.root / "manifest.json").read_bytes()).hexdigest(),
                        "products": list(map(asdict, products)), "tasmax_source_inventory": inventory}
            temporary_manifest = output / "manifest.tmp"
            temporary_manifest.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
            temporary_manifest.replace(output / "manifest.json")
        except Exception:
            rmtree(output)
            raise
    print(f"Published model-only daily pilot to {output}", flush=True)
    return 0


def _extend_tasmax_history(args: argparse.Namespace) -> int:
    """Backfill Tmax for the same pilot districts and models, retaining the original products."""
    base = DailyClimateReader(args.base_bundle)
    candidates = [p for p in base.products if p.source_kind == "projection" and p.variable == "tasmax"
                  and p.scenario == args.scenario]
    if len(candidates) != 1:
        raise ValueError("The base bundle must contain one matching projected Tmax product")
    product = candidates[0]
    if product.source != NEX_SOURCE or min(product.years) != 2015 or product.historical_through is not None:
        raise ValueError("The base must contain the original NEX projection beginning in 2015")
    root = args.nex_root
    first_year = args.history_start
    if not 1950 <= first_year <= 2014:
        raise ValueError("Select a historical starting year between 1950 and 2014")
    if base.metadata.get("boundary_sha256") != boundary_content_hash(args.boundary):
        raise ValueError("The daily pilot boundary differs from the base bundle")
    districts = _select_districts(args.boundary, args.district)
    if set(districts.unit_key) != set(product.unit_keys):
        raise ValueError("Use the same districts as the base Tmax product")
    sources = [(model, year, root / "historical" / "tasmax" / model / f"{year}.nc")
               for model in product.models for year in range(first_year, 2015)]
    missing = [path for _, _, path in sources if not path.is_file()]
    if missing:
        raise ValueError(f"{len(missing)} required historical inputs are missing. First missing file is {missing[0]}")
    print(f"Historical Tmax extension for {len(product.unit_keys)} districts and {len(product.models)} models "
          f"from {first_year} through 2014. Verified {len(sources)} inputs.", flush=True)
    if args.dry_run:
        return 0
    args.output.parent.mkdir(parents=True, exist_ok=True)
    reducer = _DistrictReducer(districts)
    manifest = dict(base.metadata)
    product_extended = replace(product, years=sorted(set(product.years) | set(range(first_year, 2015))),
                               historical_through=2014)
    manifest["products"] = [asdict(product_extended if entry == product else entry) for entry in base.products]
    inventory = [{"path": str(path), "size": path.stat().st_size, "mtime_ns": path.stat().st_mtime_ns}
                 for _, _, path in sources]
    manifest["historical_tasmax_inventory"] = {"partition": product.path, "files": inventory,
        "sha256": hashlib.sha256(json.dumps(inventory, sort_keys=True).encode()).hexdigest()}
    with TemporaryDirectory(dir=args.output.parent) as temp:
        stage = Path(temp) / "bundle"
        stage.mkdir()
        for entry in base.products:
            if entry != product:
                copy2(base.root / entry.path, stage / entry.path)
        frames = [pd.read_parquet(base.root / product.path)]
        for model in product.models:
            print(f"Reducing historical Tmax for {model}", flush=True)
            frames.extend(_nex_frame(path, "tasmax", model, year, reducer)
                          for source_model, year, path in sources if source_model == model)
        merged = pd.concat(frames, ignore_index=True).sort_values(["unit_key", "model", "year", "month", "day"])
        merged.to_parquet(stage / product.path, index=False, row_group_size=8192)
        # Some Windows readers hold directory handles after reading Parquet. Publish
        # into a new directory and make it discoverable only once its manifest is complete.
        args.output.mkdir(exist_ok=False)
        try:
            for entry in base.products:
                copy2(stage / entry.path, args.output / entry.path)
            temporary_manifest = args.output / "manifest.tmp"
            temporary_manifest.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
            temporary_manifest.replace(args.output / "manifest.json")
        except OSError:
            rmtree(args.output)
            raise
    print(f"Published the extended daily pilot to {args.output}", flush=True)
    return 0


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
    parser.add_argument("--base-bundle", type=Path, help="Existing pilot to retain while backfilling Tmax.")
    parser.add_argument("--history-start", type=int, help="First historical year for the bounded Tmax backfill.")
    parser.add_argument("--expand-tmax", action="store_true", help="Publish a model-only Tmax pilot with every available model.")
    parser.add_argument("--workers", type=int, default=4, help="Concurrent models for the Tmax expansion.")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.output.exists():
        parser.error("Choose a new output directory")
    if args.expand_tmax:
        if (args.base_bundle is None or args.nex_root is None or args.imd_root or args.nex_years
                or args.model or args.history_start or not 1 <= args.workers <= 12):
            parser.error("Tmax expansion needs --base-bundle, --nex-root and 1–12 workers. "
                         "Model and year coverage are discovered from the local source files.")
        try:
            return _expand_tmax(args)
        except (ValueError, OSError) as exc:
            parser.error(str(exc))
    if args.base_bundle is not None or args.history_start is not None:
        if (args.base_bundle is None or args.history_start is None or args.nex_root is None or args.imd_root
                or args.nex_years or args.model):
            parser.error("Historical extension needs --base-bundle, --history-start and --nex-root. "
                         "It uses the districts and models in the base product.")
        try:
            return _extend_tasmax_history(args)
        except (ValueError, OSError) as exc:
            parser.error(str(exc))
    if args.nex_root and (not args.model or not args.nex_years or not 0 <= args.nex_years[1] - args.nex_years[0] <= 70):
        parser.error("--nex-root requires --model and an ordered --nex-years range spanning up to 71 years")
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
