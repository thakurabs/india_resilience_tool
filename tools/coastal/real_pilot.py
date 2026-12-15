"""Build, run and assess bounded real-data coastal sensitivity experiments.

This adapter consumes acquired native inputs. It never treats an unsupported
channel bed or unresolved reference convention as a measured/resolved input.
The original publication/readiness audit remains independent of these runs.
"""

from __future__ import annotations

import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import pickle
import time

import geopandas as gpd
import netCDF4
import numpy as np
import pandas as pd
from pyproj import Transformer
import rasterio
from rasterio.transform import from_origin
from rasterio.warp import reproject, Resampling
from scipy.interpolate import RegularGridInterpolator
from shapely.geometry import Point, box
import yaml

from tools.coastal import pipeline
from tools.coastal.paradip_pilot import _admins

AUTHOR_DATA_HASHES = {
    "levels": "88b042dee5ccd566c08364b19d4d99bc7acf9f2fd33a3c321b44c2f1a2e94544",
    "coordinates": "586ce8d9b23c5fa42573dc61c819f5abf37c4d243f3260efb7e2b28d745de7ef",
}


class _AuthorDataReader(pickle.Unpickler):
    """Restrict the pinned authors' legacy files to their data constructors."""

    def find_class(self, module: str, name: str):
        allowed = {
            ("pandas.core.frame", "DataFrame"),
            ("pandas.core.internals.managers", "BlockManager"),
            ("pandas.core.indexes.base", "_new_Index"),
            ("pandas.core.indexes.base", "Index"),
            ("pandas.core.indexes.range", "RangeIndex"),
            ("pandas.core.indexes.numeric", "Int64Index"),
            ("pandas.core.indexes.numeric", "Float64Index"),
            ("numpy.core.multiarray", "_reconstruct"),
            ("numpy.core.multiarray", "scalar"),
            ("numpy.core.numeric", "_frombuffer"),
            ("numpy", "ndarray"),
            ("numpy", "dtype"),
            ("pandas.core.internals.blocks", "new_block"),
            ("pandas._libs.internals", "_unpickle_block"),
            ("builtins", "slice"),
        }
        if (module, name) not in allowed:
            raise ValueError(f"Unapproved serialized constructor: {module}.{name}")
        if module == "pandas.core.indexes.numeric":
            return pd.Index
        return super().find_class(module, name)


def normalize_author_return_levels(
    levels: Path, coordinates: Path, output: Path
) -> None:
    """Convert the exact pinned author tables into a portable coordinate CSV.

    Only known source hashes are accepted, before deserialization. No downloaded
    Python scripts or arbitrary pickle globals are executed. Partial table
    coverage is retained through an inner join with recorded counts.
    """
    if output.exists():
        raise FileExistsError(output)
    sources = {"levels": levels, "coordinates": coordinates}
    frames = {}
    for key, path in sources.items():
        if pipeline.digest(path) != AUTHOR_DATA_HASHES[key]:
            raise ValueError(f"{key}: not the pinned author file")
        with path.open("rb") as stream:
            frames[key] = _AuthorDataReader(stream).load()
        if not isinstance(frames[key], pd.DataFrame) or not frames[key].index.is_unique:
            raise ValueError("Expected a table with unique station indices")
    frame = frames["coordinates"].join(frames["levels"], how="inner")
    if frame.empty:
        raise ValueError("No matched coastal locations")
    for column in frames["levels"].columns:
        frame[column] = pd.to_numeric(frame[column], errors="raise")
    if not frame.lon.between(-180, 180).all() or not frame.lat.between(-90, 90).all():
        raise ValueError("Invalid source coordinates")
    output.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(output, index_label="coast_rp_index")
    pipeline.save_json(
        output.with_suffix(".provenance.json"),
        {
            "source_revision": "629ef2850b8371d0bfe862bbbf0bbef2d62cf2a1",
            "source_url": "https://github.com/jobdullaart/HGRAPHER",
            "source_hashes": AUTHOR_DATA_HASHES,
            "coordinate_rows": len(frames["coordinates"]),
            "return_level_rows": len(frames["levels"]),
            "joined_rows": len(frame),
            "output_sha256": pipeline.digest(output),
            "units": "m above SLR-free MSL, interpreted using the authors' HGRAPHER method",
        },
    )


def read_spec(path: Path) -> dict:
    """Load the acquisition-specific specification and resolve local paths."""
    path = path.resolve()
    c = yaml.safe_load(path.read_text())
    c["_spec_path"] = str(path)
    for key in ("work_dir", "admin_dir", "solver_root", "template", "reference_image"):
        c[key] = str((path.parent / c[key]).resolve())
    for item in c["sources"].values():
        item["path"] = str((path.parent / item["path"]).resolve())
    return c


def check_sources(spec: dict) -> dict:
    """Verify source identity before using values or creating model inputs."""
    records = {}
    for key, item in spec["sources"].items():
        p = Path(item["path"])
        if not p.is_file():
            raise FileNotFoundError(f"{key}: {p}")
        actual = pipeline.digest(p)
        if actual != item["sha256"]:
            raise ValueError(f"{key}: changed source SHA256")
        records[key] = {**item, "sha256": actual}
    return records


def cosine_design(
    tide: np.ndarray,
    dt_seconds: float,
    return_level_m: float,
    half_duration_hours: float,
    phase_hours: float = 0,
) -> tuple[np.ndarray, dict]:
    """Add a compact cosine surge, scaling its peak to a documented total level.

    The tide remains unscaled. The surge peak is phased relative to the largest
    high tide in the middle half of the simulation. Duration is a prescribed
    design assumption, not inferred from the return level or a validated storm.
    """
    tide = np.asarray(tide, dtype=float)
    if tide.ndim != 1 or len(tide) < 5 or not np.isfinite(tide).all():
        raise ValueError("Design tide must contain at least five finite samples")
    parameters = [dt_seconds, return_level_m, half_duration_hours, phase_hours]
    if not np.isfinite(parameters).all() or dt_seconds <= 0 or half_duration_hours <= 0:
        raise ValueError("Invalid design hydrograph parameters")
    if tide.max() >= return_level_m:
        raise ValueError("Return level must exceed the tide-only maximum")
    lo, hi = len(tide) // 4, 3 * len(tide) // 4
    centre = lo + int(np.argmax(tide[lo:hi]))
    seconds = np.arange(len(tide)) * dt_seconds
    peak_time = seconds[centre] + phase_hours * 3600
    width = half_duration_hours * 3600
    if peak_time - width <= 0 or peak_time + width >= seconds[-1]:
        raise ValueError("Surge support truncates spin-up or recession; extend event")
    delta = (seconds - peak_time) / width
    shape = np.where(np.abs(delta) <= 1, 0.5 * (1 + np.cos(np.pi * delta)), 0)
    use = shape > 1e-12
    amplitude = float(np.min((return_level_m - tide[use]) / shape[use]))
    result = tide + amplitude * shape
    if amplitude <= 0 or not np.isclose(result.max(), return_level_m, atol=1e-9):
        raise ValueError("Could not construct the requested total design peak")
    return result, {
        "shape": "compact cosine bell",
        "surge_amplitude_m": amplitude,
        "surge_full_support_hours": 2 * half_duration_hours,
        "surge_peak_hours_from_start": peak_time / 3600,
        "tide_phase_shift_hours": phase_hours,
        "initial_surge_m": float(amplitude * shape[0]),
        "final_surge_m": float(amplitude * shape[-1]),
        "design_peak_m_above_slr_free_msl": float(result.max()),
        "duration_is_prescribed_not_validated": True,
    }


def source_tide(spec: dict) -> tuple[pd.DatetimeIndex, np.ndarray, dict]:
    """Separate annual mean and hourly surge from ten-minute total water levels."""
    raw = pd.read_csv(spec["sources"]["total"]["path"])
    raw_time = pd.DatetimeIndex(pd.to_datetime(raw.iloc[:, 0], utc=True))
    start, stop = pd.Timestamp(spec["source_start"]), pd.Timestamp(spec["source_stop"])
    use = (raw_time >= start) & (raw_time <= stop)
    times = raw_time[use]
    total = raw.iloc[:, 1].to_numpy(float)[use]
    if len(times) < 3 or times[0] != start or times[-1] != stop:
        raise ValueError("Total water level does not cover the requested source window")
    if not np.isfinite(total).all() or not (np.diff(times.asi8) == 600 * 10**9).all():
        raise ValueError("Source window must have complete, regular ten-minute data")
    with netCDF4.Dataset(spec["sources"]["surge"]["path"]) as d:
        ids = np.asarray(d["stations"][:])
        match = np.flatnonzero(ids == spec["station_id"])
        if len(match) != 1:
            raise ValueError("Surge station identity not unique")
        index = int(match[0])
        lon = float(d["station_x_coordinate"][index])
        lat = float(d["station_y_coordinate"][index])
        if not np.allclose([lon, lat], spec["station_lonlat"], atol=1e-8):
            raise ValueError("Surge and total-water-level coordinates differ")
        key = "surge" if "surge" in d.variables else "storm_surge_residual"
        if d[key].units != "m":
            raise ValueError("Surge source must declare metres")
        values = np.ma.filled(d[key][:, index], np.nan)
        t = d["time"]
        source_times = pd.DatetimeIndex(
            pd.to_datetime(
                [
                    str(v)
                    for v in netCDF4.num2date(
                        t[:], t.units, t.calendar, only_use_cftime_datetimes=False
                    )
                ],
                utc=True,
            )
        )
    select = (source_times >= start.floor("h")) & (source_times <= stop.ceil("h"))
    st, sv = source_times[select], values[select]
    if not len(st) or st[0] > start or st[-1] < stop or not np.isfinite(sv).all():
        raise ValueError("Surge component has missing samples in the source window")
    if not (np.diff(st.asi8) == 3600 * 10**9).all():
        raise ValueError("Unexpected surge time step")
    surge = np.interp((times.asi8 - st.asi8[0]) / 1e9, (st.asi8 - st.asi8[0]) / 1e9, sv)
    annual = pd.read_csv(spec["sources"]["annual_means"]["path"])
    v = (
        annual[annual.station_id == spec["station_id"]]
        .set_index("year")
        .mean_sea_level_m
    )
    if v.index.duplicated().any() or not set(range(1986, 2015)).issubset(v.index):
        raise ValueError("Incomplete/duplicate annual reference fields")
    tide = total - surge - float(v.loc[start.year])
    return (
        times,
        tide,
        {
            "station_id": spec["station_id"],
            "longitude": lon,
            "latitude": lat,
            "source_start": str(start),
            "source_stop": str(stop),
            "source_samples": len(times),
            "surge_interpolation": "hourly to ten-minute; piecewise linear",
            "annual_source_term_removed_m": float(v.loc[start.year]),
            "epoch_1995_2014_minus_1993_2012_m": float(
                v.loc[1995:2014].mean() - v.loc[1993:2012].mean()
            ),
            "tide_min_m": float(tide.min()),
            "tide_max_m": float(tide.max()),
        },
    )


def _warp(
    path: str, profile: dict, method: Resampling, values: np.ndarray | None = None
) -> np.ndarray:
    with rasterio.open(path) as src:
        data = (
            src.read(1, masked=True).astype("float64").filled(np.nan)
            if values is None
            else values
        )
        out = np.full((profile["height"], profile["width"]), np.nan)
        reproject(
            data,
            out,
            src_transform=src.transform,
            src_crs=src.crs,
            src_nodata=np.nan,
            dst_transform=profile["transform"],
            dst_crs=profile["crs"],
            dst_nodata=np.nan,
            resampling=method,
        )
    return out


def _nc_grid(
    path: str, variable: str, lon: np.ndarray, lat: np.ndarray, method: str = "linear"
) -> np.ndarray:
    with netCDF4.Dataset(path) as d:
        x, y = np.asarray(d["lon"][:]), np.asarray(d["lat"][:])
        a = np.ma.filled(d[variable][:], np.nan)
        if d[variable].dimensions == ("lon", "lat"):
            a = a.T
        interp = RegularGridInterpolator((y, x), a, method=method, bounds_error=True)
        return interp(np.column_stack([lat.ravel(), lon.ravel()])).reshape(lon.shape)


def spatial_inputs(spec: dict, resolution: float) -> tuple[dict, dict, dict]:
    """Merge source land/sea grids while retaining an explicit assumed-bed class."""
    n = int(round(spec["domain_width_m"] / resolution))
    if n < 10 or not np.isclose(n * resolution, spec["domain_width_m"]):
        raise ValueError("Grid resolution must divide the domain width")
    crs = spec["crs"]
    x, y = Transformer.from_crs(4326, crs, always_xy=True).transform(
        *spec["centre_lonlat"]
    )
    transform = from_origin(
        x - n * resolution / 2, y + n * resolution / 2, resolution, resolution
    )
    profile = dict(width=n, height=n, transform=transform, crs=crs)
    yy, xx = np.indices((n, n))
    gx, gy = transform * (xx + 0.5, yy + 0.5)
    lon, lat = Transformer.from_crs(crs, 4326, always_xy=True).transform(gx, gy)
    sources = spec["sources"]
    with rasterio.open(sources["terrain"]["path"]) as d:
        terrain = d.read(1, masked=True).astype("float64").filled(np.nan)
    with rasterio.open(sources["terrain_mask"]["path"]) as d:
        mask = d.read(1)
    terrain[mask == 2] = np.nan  # finite water surfaces are not channel beds
    land_terrain = _warp(
        sources["terrain"]["path"], profile, Resampling.average, terrain
    )
    water_fraction = _warp(
        sources["terrain_mask"]["path"],
        profile,
        Resampling.average,
        (mask == 2).astype(float),
    )
    with rasterio.open(sources["worldcover"]["path"]) as d:
        cover = d.read(1)
    wc_water = _warp(
        sources["worldcover"]["path"],
        profile,
        Resampling.average,
        (cover == 80).astype(float),
    )
    wc = _warp(sources["worldcover"]["path"], profile, Resampling.mode)
    water = np.maximum(water_fraction, wc_water) >= spec["water_fraction_threshold"]
    gebco = _nc_grid(sources["bathymetry"]["path"], "elevation", lon, lat)
    # Nearest native bathymetric class prevents interpolation across a land-coded cell.
    with netCDF4.Dataset(sources["bathymetry"]["path"]) as d:
        sx, sy = np.asarray(d["lon"][:]), np.asarray(d["lat"][:])
        values = np.asarray(d["elevation"][:])
        nearest = RegularGridInterpolator(
            (sy, sx), values, method="nearest", bounds_error=True
        )(np.column_stack([lat.ravel(), lon.ravel()])).reshape(lon.shape)
    tid = _nc_grid(sources["bathymetry_tid"]["path"], "tid", lon, lat, "nearest")
    support = (nearest < 0) & (tid > 0)
    perimeter = np.zeros((n, n), bool)
    perimeter[[0, -1], :] = True
    perimeter[:, [0, -1]] = True
    seeds = perimeter & water & support
    marine = pipeline.connected_domain(water, seeds)
    disconnected = water & ~marine
    mss = _nc_grid(sources["mss"]["path"], spec["mss_variable"], lon, lat)
    with rasterio.open(sources["geoid"]["path"]) as d:
        a = d.read(1).astype(float)
        geoid_y = d.transform.f + (np.arange(d.height) + 0.5) * d.transform.e
        geoid_x = d.transform.c + (np.arange(d.width) + 0.5) * d.transform.a
        geoid = RegularGridInterpolator((geoid_y, geoid_x), a, bounds_error=True)(
            np.column_stack([lat.ravel(), lon.ravel()])
        ).reshape(lon.shape)
    nominal_msl = mss - geoid
    roughness = np.full((n, n), np.nan)
    for key, value in spec["manning_by_worldcover"].items():
        roughness[wc == int(key)] = value
    roughness[marine] = spec["marine_manning"]
    if (
        not np.isfinite(land_terrain[~water]).all()
        or not np.isfinite(roughness[~disconnected]).all()
    ):
        raise ValueError(
            "Unexplained land terrain/roughness gaps after source alignment"
        )
    grids = dict(
        land_terrain=land_terrain,
        marine=marine,
        disconnected=disconnected,
        nominal_msl=nominal_msl,
        gebco=gebco,
        support=support,
        roughness=roughness,
        seeds=seeds,
        lon=lon,
        lat=lat,
    )
    summary = {
        "resolution_m": resolution,
        "shape": [n, n],
        "marine_cells": int(marine.sum()),
        "disconnected_water_excluded_cells": int(disconnected.sum()),
        "assumed_channel_cells": int((marine & ~support).sum()),
        "nominal_supported_bathymetry_cells": int((marine & support).sum()),
        "boundary_cells": int(seeds.sum()),
        "classification": "coast-connected union of source water fractions; no elevation-only sea mask",
    }
    return profile, grids, summary


def _raster(path: Path, array: np.ndarray, profile: dict, units: str) -> None:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        count=1,
        dtype="float32",
        nodata=pipeline.NODATA,
        compress="deflate",
        tiled=True,
        **profile,
    ) as d:
        d.write(
            np.where(np.isfinite(array), array, pipeline.NODATA).astype("float32"), 1
        )
        d.set_band_unit(1, units)


def build(spec: dict) -> Path:
    """Write immutable model inputs and case configurations from native sources."""
    sources = check_sources(spec)
    root = Path(spec["work_dir"])
    if root.exists():
        raise FileExistsError(f"Choose a new work_dir: {root}")
    root.mkdir(parents=True)
    times, tide, tide_metadata = source_tide(spec)
    levels = pd.read_csv(spec["sources"]["return_levels"]["path"])
    selected = levels[levels.coast_rp_index == spec["station_id"]]
    if len(selected) != 1 or not np.allclose(
        selected[["lon", "lat"]].iloc[0], spec["station_lonlat"]
    ):
        raise ValueError("COAST-RP station and tidal coordinates do not match")
    return_level = float(selected[str(spec["return_period_years"])].iloc[0])
    template = yaml.safe_load(Path(spec["template"]).read_text())
    grids_by_resolution = {}
    configs, receipts = [], []
    admin_files = {}
    for case in spec["cases"]:
        name = case["name"]
        if Path(name).name != name or name in (".", ".."):
            raise ValueError("Case name must be a single safe path component")
        directory = root / name
        directory.mkdir()
        inputs = directory / "inputs"
        inputs.mkdir()
        res = case.get("resolution_m", spec["resolution_m"])
        width = case.get("domain_width_m", spec["domain_width_m"])
        grid_key = (res, width)
        if grid_key not in grids_by_resolution:
            grids_by_resolution[grid_key] = spatial_inputs(
                {**spec, "domain_width_m": width}, res
            )
        profile, grids, spatial = grids_by_resolution[grid_key]
        r, t = grids, profile["transform"]
        bed = np.where(
            r["marine"],
            np.where(
                r["support"],
                r["gebco"],
                -case.get("channel_depth_m", spec["channel_depth_m"]),
            )
            + r["nominal_msl"],
            r["land_terrain"],
        )
        bed[r["disconnected"]] = np.nan
        marine = np.where(r["disconnected"], np.nan, r["marine"].astype(float))
        # One coastal mean surface anchors the uniform small-domain boundary.
        sx, sy = Transformer.from_crs(4326, spec["crs"], always_xy=True).transform(
            *spec["station_lonlat"]
        )
        cf, rf = ~t * (sx, sy)
        rr, cc = int(np.floor(rf)), int(np.floor(cf))
        if not (0 <= rr < profile["height"] and 0 <= cc < profile["width"]):
            raise ValueError("Forcing station outside candidate grid")
        offset = (
            float(r["nominal_msl"][rr, cc])
            + tide_metadata["epoch_1995_2014_minus_1993_2012_m"]
        )
        stress = case.get("datum_offset_m", 0)
        design, design_metadata = cosine_design(
            tide,
            600,
            return_level,
            case.get("surge_half_duration_hours", spec["surge_half_duration_hours"]),
            case.get("phase_hours", 0),
        )
        water = design + offset + stress
        for key, a, units in [
            ("terrain", bed, "m"),
            ("roughness", r["roughness"], "s m-1/3"),
            ("marine", marine, "1"),
        ]:
            _raster(inputs / f"{key}.tif", a, profile, units)
        shape = (profile["height"], profile["width"])
        bounds = rasterio.transform.array_bounds(*shape, t)
        domain = gpd.GeoDataFrame(
            {
                "purpose": [
                    "physical connectivity envelope, not administrative boundary"
                ]
            },
            geometry=[box(*bounds)],
            crs=spec["crs"],
        )
        domain.to_file(inputs / "domain.geojson", driver="GeoJSON")
        positions = np.argwhere(r["seeds"])
        ids = [f"ocean_{i:04d}" for i in range(len(positions))]
        points = [Point(*(t * (col + 0.5, row + 0.5))) for row, col in positions]
        gpd.GeoDataFrame(
            {"boundary_id": ids}, geometry=points, crs=spec["crs"]
        ).to_file(inputs / "boundary.geojson", driver="GeoJSON")
        clock = pd.date_range("2020-01-01", periods=len(times), freq="600s", tz="UTC")
        hydro = pd.DataFrame(np.tile(water[:, None], (1, len(ids))), columns=ids)
        hydro.insert(0, "time", clock.strftime("%Y-%m-%dT%H:%M:%SZ"))
        hydro.to_csv(inputs / "hydrograph.csv", index=False)
        if not admin_files:
            admins = _admins(Path(spec["admin_dir"]), domain)
            for key, g in admins.items():
                target = root / f"{key}.geojson"
                g.to_file(target, driver="GeoJSON")
                admin_files[key] = str(target)
        c = deepcopy(template)
        c.update(
            synthetic=False,
            work_dir="run",
            initial_water_level_m=float(water[0]),
            initial_condition_mode="coast_connected",
            experiment_purpose="reference_sensitivity",
            connectivity_ceiling_m=spec["connectivity_ceiling_m"],
            map_interval_seconds=3600,
            timeout_seconds=spec["timeout_seconds"],
            slr_location_id=spec["slr_location_id"],
            maximum_slr_distance_m=30000,
            quality_flags=[
                "ASSUMED_CHANNEL_BED",
                "NOMINAL_GEBCO_MSL",
                "UNIFORM_COASTAL_BOUNDARY",
                "PRESCRIBED_SURGE_SHAPE",
                "COASTAL_TERRAIN_NOT_LOCALLY_VALIDATED",
                "COARSE_GRID_CHANNEL_REPRESENTATION",
            ],
        )
        c["solver_depth_tolerance_m"] = spec["solver_depth_tolerance_m"]
        c["allow_shallow_censored_nodata"] = spec["allow_shallow_censored_nodata"]
        c["scenario"].update(
            ssp=spec["ssp"],
            year=spec["year"],
            slr_quantile=spec["slr_quantile"],
            return_period_years=spec["return_period_years"],
        )
        c["references"].update(
            terrain_datum="EGM2008",
            water_level_datum="EGM2008",
            initial_datum="EGM2008",
            model_datum="EGM2008",
            event_slr_reference_year="1995-2014",
            status="unresolved_sensitivity",
            unresolved_transformations=spec["unresolved_transformations"],
            sensitivity_offset_m=stress,
            sensitivity_rationale="Explicit +/- datum perturbations are stress tests, not confidence bounds; no publication/readiness claim.",
            datum_evidence=f"DTU21 WGS84 MSS minus EGM2008 geoid, plus model epoch difference {tide_metadata['epoch_1995_2014_minus_1993_2012_m']}; unresolved permanent-tide and nominal bathymetry references flagged. Model labels describe the assumed frame, not a resolved conversion.",
        )
        c["connectivity_rationale"] = (
            f"{width} m envelope with four-neighbour water/lowland connectivity and ocean perimeter seeds; no administrative clipping. Disconnected water excluded; ceiling {spec['connectivity_ceiling_m']} m. Land-edge wetting assessed in report."
        )
        c["event"].update(
            start=clock[0].isoformat(),
            stop=clock[-1].isoformat(),
            duration_seconds=(len(clock) - 1) * 600,
            return_period_years=spec["return_period_years"],
            return_level_m=float(water.max()),
            return_level_source=f"Author COAST-RP table, HGRAPHER revision {spec['coast_rp_revision']}, station {spec['station_id']}: {return_level} m above SLR-free MSL; model reference offset {offset + stress} m. This is a distribution-based design scenario, not a historical RP assignment.",
            shape_source="CDS GTSMv3 total 10-min minus hourly surge (linearly interpolated) minus 1999 annual mean; compact prescribed cosine surge added, tide unscaled.",
            shape_description=json.dumps(design_metadata)
            + "; source dates shifted to an arbitrary simulation clock; stationary future storms; initial sea connectivity, no rainfall/river discharge/waves.",
        )
        for key in c["inputs"]:
            if key in admin_files:
                c["inputs"][key]["path"] = os.path.relpath(admin_files[key], directory)
            elif key == "slr":
                c["inputs"][key]["path"] = os.path.relpath(
                    spec["sources"]["ar6"]["path"], directory
                )
            else:
                ext = (
                    ".tif"
                    if key in ("terrain", "marine", "roughness")
                    else ".csv"
                    if key == "hydrograph"
                    else ".geojson"
                )
                c["inputs"][key]["path"] = "inputs/" + key + ext
            c["inputs"][key]["source"] = spec["input_citations"][key]
        config = directory / "config.json"
        pipeline.save_json(config, c)
        validated = pipeline.validate(pipeline.load_config(config))
        receipt = {
            "case": name,
            "parameters": case,
            "spatial": spatial,
            "nominal_coastal_mss_above_egm2008_m": offset
            - tide_metadata["epoch_1995_2014_minus_1993_2012_m"],
            "coast_rp_design_level_m": return_level,
            "effective_model_design_peak_m": float(
                validated["hydrograph"].to_numpy().max()
            ),
            "slr_increment_m": validated["slr_increment_m"],
            "design": design_metadata,
            "active_cells": int(validated["active"].sum()),
            "config_sha256": pipeline.digest(config),
        }
        pipeline.save_json(directory / "input_receipt.json", receipt)
        configs.append(str(config))
        receipts.append(receipt)
    pipeline.save_json(
        root / "experiment.json",
        {
            "specification": spec,
            "sources": sources,
            "tide_decomposition": tide_metadata,
            "configs": configs,
            "receipts": receipts,
            "status": "INPUTS_BUILT_SENSITIVITY_ONLY",
            "scientifically_validated": False,
        },
    )
    return root


def execute(spec: dict) -> None:
    """Resume independent prepare/run/postprocess stages for the declared cases."""
    root = Path(spec["work_dir"])
    manifest = json.loads((root / "experiment.json").read_text())
    check_sources(spec)
    solver_root = Path(spec["solver_root"])
    executable = solver_root / "usr/local/bin/sfincs"
    os.environ.update(
        IRT_SFINCS_LOADER=str(
            solver_root / "usr/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2"
        ),
        IRT_SFINCS_LIBRARY_PATH=f"{solver_root}/usr/lib/x86_64-linux-gnu:{solver_root}/usr/local/lib",
    )
    for filename in manifest["configs"]:
        c = pipeline.load_config(Path(filename))
        work = Path(c["work_dir"])
        print(f"Processing {Path(filename).parent.name}", flush=True)
        started = time.monotonic()
        if not (work / "prepared.json").exists():
            pipeline.prepare(c)
        else:
            pipeline._prepared(c)
        if not (work / "executed.json").exists():
            pipeline.run(c, executable)
        if not (work / "outputs").exists():
            pipeline.postprocess(c)
        else:
            output = work / "outputs"
            prov = json.loads((output / "provenance.json").read_text())
            if prov["identity"] != pipeline._identity(c):
                raise ValueError("Existing output belongs to different inputs")
            pipeline._verify_artifacts(output, prov["outputs"])
        print(
            f"Completed {Path(filename).parent.name} in {time.monotonic() - started:.1f}s",
            flush=True,
        )


def roi_weights(
    profile: dict, centre_lonlat: list[float], width_m: float
) -> np.ndarray:
    """Return exact intersection areas for an axis-aligned reporting square."""
    x, y = Transformer.from_crs(4326, profile["crs"], always_xy=True).transform(
        *centre_lonlat
    )
    t = profile["transform"]
    left = t.c + np.arange(profile["width"]) * t.a
    top = t.f + np.arange(profile["height"]) * t.e
    dx = np.maximum(
        0, np.minimum(left + t.a, x + width_m / 2) - np.maximum(left, x - width_m / 2)
    )
    dy = np.maximum(
        0, np.minimum(top, y + width_m / 2) - np.maximum(top + t.e, y - width_m / 2)
    )
    return dy[:, None] * dx[None, :]


def export_candidate(
    source: Path, target: Path, flags: list[str], convergence: dict
) -> Path:
    """Package a tested case with qualification failures attached to every output.

    Source outputs remain immutable. Raster values and numeric table fields are
    preserved; only explicit assessment labels and provenance are added.
    """
    original = json.loads((source / "provenance.json").read_text())
    pipeline._verify_artifacts(source, original["outputs"])
    labels = list(dict.fromkeys(original["quality_flags"] + flags))
    source_hash = pipeline.digest(source / "provenance.json")
    if target.exists():
        previous = json.loads((target / "provenance.json").read_text())
        if (
            previous["source_provenance_sha256"] != source_hash
            or previous["quality_flags"] != labels
        ):
            raise ValueError(
                "Candidate package changed; select a new assessment directory"
            )
        pipeline._verify_artifacts(target, previous["outputs"])
        return target
    target.mkdir()
    names = [
        "max_depth_m.tif",
        "inundation_extent.tif",
        "depth_validity.tif",
        "blocks.csv",
        "districts.csv",
    ]
    for name in names[:3]:
        with rasterio.open(source / name) as src:
            data, profile, nodata, units, tags = (
                src.read(1),
                src.profile,
                src.nodata,
                src.units[0],
                src.tags(),
            )
        tags.update(
            quality_flags=";".join(labels),
            qualification="EXPLORATORY_FINEST_TESTED_NOT_CONVERGED"
            if "GRID_NOT_CONVERGED" in labels
            else "EXPLORATORY_NOT_VALIDATED",
        )
        pipeline.write_cog(target / name, data, profile, nodata, units, tags)
        with rasterio.open(target / name) as dest:
            if not np.array_equal(dest.read(1), data):
                raise ValueError("Candidate packaging changed raster values")
    for name in names[3:]:
        frame = pd.read_csv(source / name, dtype={"admin_id": str, "district_id": str})
        frame["quality_flags"] = frame.quality_flags.fillna("").map(
            lambda value: ";".join(dict.fromkeys(value.split(";") + flags))
        )
        frame.to_csv(target / name, index=False, na_rep="")
    pipeline.save_json(
        target / "provenance.json",
        {
            "source_output_directory": str(source),
            "source_provenance_sha256": source_hash,
            "source_case": source.parents[1].name,
            "source_output_hashes": original["outputs"],
            "quality_flags": labels,
            "convergence_assessment": convergence,
            "selection_rule": "finest tested grid, not an assertion of convergence",
            "scientifically_validated": False,
            "publication_ready": False,
            "outputs": pipeline._artifacts(target, names),
        },
    )
    return target


def report(spec: dict) -> Path:
    """Check real outputs, quantify sensitivities and write a qualitative comparison."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.colors import ListedColormap
    from matplotlib.patches import Rectangle, Patch
    import shutil

    root = Path(spec["work_dir"])
    manifest = json.loads((root / "experiment.json").read_text())
    out = root / "assessment"
    out.mkdir(exist_ok=True)
    summaries, checks, baseline, finest = [], {}, None, None
    for filename in manifest["configs"]:
        c = pipeline.load_config(Path(filename))
        case = Path(filename).parent.name
        work = Path(c["work_dir"])
        output = work / "outputs"
        receipt = json.loads((Path(filename).parent / "input_receipt.json").read_text())
        prov = json.loads((output / "provenance.json").read_text())
        pipeline._prepared(c)
        pipeline._verify_artifacts(output, prov["outputs"])
        with rasterio.open(output / "max_depth_m.tif") as d:
            a = d.read(1, masked=True).filled(np.nan)
            profile = d.profile.copy()
            checks[case + "_georeferenced_metre_cog"] = (
                d.crs.to_string() == spec["crs"]
                and d.units == ("m",)
                and d.tags(ns="IMAGE_STRUCTURE").get("LAYOUT") == "COG"
            )
            checks[case + "_datum_flag_in_raster"] = (
                "UNRESOLVED_VERTICAL_REFERENCE" in d.tags()["quality_flags"]
            )
        checks[case + "_nonnegative_finite_valid_depth"] = bool(
            np.isfinite(a[np.isfinite(a)]).all() and (a[np.isfinite(a)] >= 0).all()
        )
        checks[case + "_has_dry_and_nodata"] = bool(
            (a == 0).any() and (~np.isfinite(a)).any()
        )
        with rasterio.open(output / "inundation_extent.tif") as d:
            extent = d.read(1)
            checks[case + "_extent_and_nodata"] = bool(
                (extent[~np.isfinite(a)] == 255).all()
                and np.array_equal(
                    extent[np.isfinite(a)],
                    (a[np.isfinite(a)] >= c["depth_threshold_m"]).astype("uint8"),
                )
            )
        with rasterio.open(c["inputs"]["marine"]["path"]) as d:
            marine = d.read(1, masked=True).filled(np.nan)
        checks[case + "_marine_excluded"] = bool((~np.isfinite(a[marine == 1])).all())
        cell_area = abs(profile["transform"].a * profile["transform"].e)
        # Recompute from the exported COG; independent whole-grid area bounds follow.
        v = pipeline.validate(c)
        with rasterio.open(output / "depth_validity.tif") as q:
            validity = q.read(1)
        checks[case + "_valid_land_support_preserved"] = bool(
            np.array_equal(
                np.isfinite(a),
                v["active"] & (v["arrays"]["marine"] == 0) & (validity != 2),
            )
        )
        checks[case + "_censored_depths_are_nodata"] = bool(
            (~np.isfinite(a[validity == 2])).all()
        )
        for key, level in [("blocks", "block"), ("districts", "district")]:
            actual = pd.read_csv(
                output / f"{key}.csv", dtype={"admin_id": str, "district_id": str}
            ).set_index("admin_id")
            expected = pipeline.administrative_statistics(
                a, marine, profile["transform"], v["admins"][key], c, level
            ).set_index("admin_id")
            columns = [
                "valid_land_area_m2",
                "inundated_area_m2",
                "inundated_land_pct",
                "mean_depth_m",
                "median_depth_m",
                "p90_depth_m",
                "max_depth_m",
            ]
            checks[case + "_" + key + "_match_raster"] = bool(
                np.allclose(
                    actual.loc[expected.index, columns],
                    expected[columns],
                    equal_nan=True,
                    rtol=1e-8,
                    atol=1e-5,
                )
            )
            checks[case + "_" + key + "_quality_flags"] = bool(
                actual.quality_flags.str.contains("UNRESOLVED_VERTICAL_REFERENCE").all()
            )
            checks[case + "_" + key + "_percentage_identity"] = bool(
                np.allclose(
                    actual.inundated_land_pct,
                    100 * actual.inundated_area_m2 / actual.valid_land_area_m2,
                    equal_nan=True,
                )
            )
        # Verify whole raster/direct district-area consistency when all land is covered.
        district_union = v["admins"]["districts"].geometry.union_all()
        coverage_fraction = district_union.intersection(
            box(
                *rasterio.transform.array_bounds(
                    a.shape[0], a.shape[1], profile["transform"]
                )
            )
        ).area / (a.size * cell_area)
        district_table = pd.read_csv(output / "districts.csv")
        checks[case + "_district_area_not_exceed_raster"] = bool(
            district_table.valid_land_area_m2.sum()
            <= np.isfinite(a).sum() * cell_area + 1
        )
        weights = roi_weights(profile, spec["centre_lonlat"], spec["reporting_width_m"])
        valid = np.isfinite(a)
        valid_area = float(weights[valid].sum())
        wet_area = float(weights[valid & (a >= c["depth_threshold_m"])].sum())
        thresholds = [
            float(weights[valid & (a >= value)].sum()) for value in (0.05, 0.1, 0.2)
        ]
        checks[case + "_threshold_monotonicity"] = (
            thresholds[0] >= thresholds[1] >= thresholds[2]
        )
        edge = np.zeros(a.shape, bool)
        edge[[0, -1], :] = True
        edge[:, [0, -1]] = True
        row = {
            "case": case,
            "resolution_m": profile["transform"].a,
            "roi_valid_land_area_m2": valid_area,
            "roi_inundated_area_m2": wet_area,
            "roi_inundated_land_pct": 100 * wet_area / valid_area
            if valid_area
            else None,
            "roi_max_depth_m": float(np.nanmax(np.where(weights > 0, a, np.nan))),
            "roi_wet_area_005m_m2": thresholds[0],
            "roi_wet_area_020m_m2": thresholds[2],
            "all_grid_valid_land_area_m2": int(valid.sum()) * cell_area,
            "all_grid_inundated_area_m2": int(
                (valid & (a >= c["depth_threshold_m"])).sum()
            )
            * cell_area,
            "raster_land_covered_by_districts_fraction": float(
                district_table.valid_land_area_m2.sum() / (valid.sum() * cell_area)
            ),
            "wet_land_outer_edge_cells": int(
                (edge & valid & (a >= c["depth_threshold_m"])).sum()
            ),
            "district_polygon_fraction_of_grid": coverage_fraction,
            "effective_model_peak_m": receipt["effective_model_design_peak_m"],
            "quality_flags": ";".join(prov["quality_flags"]),
        }
        summaries.append(row)
        if baseline is None:
            baseline = (a, marine, profile, c)
        if finest is None or profile["transform"].a < finest[2]["transform"].a:
            finest = (a, marine, profile, c)
    df = pd.DataFrame(summaries)
    base_area = float(df.iloc[0].roi_inundated_area_m2)
    df["roi_wet_area_change_pct_from_baseline"] = (
        100 * (df.roi_inundated_area_m2 - base_area) / base_area
        if base_area
        else np.nan
    )
    df.to_csv(out / "sensitivity_summary.csv", index=False)
    # Convergence thresholds were specified before execution; they are not observations.
    convergence = {}
    for case, limit in spec["sensitivity_assessment_limits_pct"].items():
        value = float(
            df.set_index("case").loc[case, "roi_wet_area_change_pct_from_baseline"]
        )
        convergence[case] = {
            "absolute_change_pct": abs(value),
            "predeclared_limit_pct": limit,
            "within_limit": abs(value) <= limit,
        }
    extra_flags = []
    if not convergence.get("grid_100m", {}).get("within_limit", True):
        extra_flags.append("GRID_NOT_CONVERGED")
    if not convergence.get("envelope_20km", {}).get("within_limit", True):
        extra_flags.append("DOMAIN_SENSITIVE")
    a, marine, profile, c = finest
    selected_case = Path(c["_config_path"]).parent.name
    candidate = export_candidate(
        Path(c["work_dir"]) / "outputs",
        out / "candidate_outputs",
        extra_flags,
        convergence,
    )
    checks["candidate_has_assessment_flags"] = all(
        flag in json.loads((candidate / "provenance.json").read_text())["quality_flags"]
        for flag in extra_flags
    )
    selected = pipeline.validate(c)
    peak = float(selected["hydrograph"].to_numpy().max())
    potential = pipeline.connected_domain(
        selected["active"] & (selected["arrays"]["terrain"] < peak), selected["seeds"]
    )
    land = selected["active"] & (selected["arrays"]["marine"] == 0)
    screening_depth = np.where(
        land,
        np.where(potential, np.maximum(0, peak - selected["arrays"]["terrain"]), 0),
        np.nan,
    )
    weights = roi_weights(profile, spec["centre_lonlat"], spec["reporting_width_m"])
    screening_area = float(
        weights[
            np.isfinite(screening_depth) & (screening_depth >= c["depth_threshold_m"])
        ].sum()
    )
    screening = {
        "kind": "same-terrain coast-connected peak-level screening diagnostic; not SFINCS or reference truth",
        "selected_case": selected_case,
        "assumed_peak_m": peak,
        "roi_inundated_area_m2": screening_area,
        "reference_screenshot_pixel_statistics_computed": False,
    }
    pipeline.save_json(out / "connected_screening_diagnostic.json", screening)
    t = profile["transform"]
    bounds = rasterio.transform.array_bounds(a.shape[0], a.shape[1], t)
    fig, ax = plt.subplots(figsize=(9, 8), layout="constrained")
    ax.imshow(
        np.where(marine == 1, 1, np.nan),
        extent=[bounds[0], bounds[2], bounds[1], bounds[3]],
        cmap=ListedColormap(["#c2deef"]),
        origin="upper",
        vmin=0,
        vmax=1,
    )
    ax.imshow(
        np.where(np.isfinite(a), 0, np.nan),
        extent=[bounds[0], bounds[2], bounds[1], bounds[3]],
        cmap=ListedColormap(["#eee9d5"]),
        origin="upper",
        vmin=0,
        vmax=1,
    )
    wet = np.ma.masked_where(~np.isfinite(a) | (a < c["depth_threshold_m"]), a)
    im = ax.imshow(
        wet,
        extent=[bounds[0], bounds[2], bounds[1], bounds[3]],
        origin="upper",
        cmap="Blues",
        vmin=0,
        vmax=max(0.1, float(np.nanmax(a))),
    )
    x, y = Transformer.from_crs(4326, spec["crs"], always_xy=True).transform(
        *spec["centre_lonlat"]
    )
    width = spec["reporting_width_m"]
    ax.add_patch(
        Rectangle(
            (x - width / 2, y - width / 2),
            width,
            width,
            fill=False,
            edgecolor="red",
            lw=1.5,
        )
    )
    ax.plot(x, y, "k+", label="Paradip study centre")
    ax.set_title(
        f"Exploratory Paradip SSP5-8.5 / 2050 / median SLR / COAST-RP100 ({profile['transform'].a:g} m grid)\nUnresolved reference, assumed beds; grid convergence not established"
    )
    ax.set_xlabel("UTM 45N easting (m)")
    ax.set_ylabel("UTM 45N northing (m)")
    handles, labels = ax.get_legend_handles_labels()
    handles.extend(
        [
            Patch(facecolor="#eee9d5", label="Valid land below 0.10 m threshold"),
            Patch(facecolor="#c2deef", label="Existing marine water"),
            Patch(facecolor="white", edgecolor="grey", label="NoData / excluded water"),
        ]
    )
    ax.legend(handles=handles, loc="upper right", fontsize=8)
    fig.colorbar(im, ax=ax, label="Maximum depth above ground on inundated land (m)")
    fig.savefig(out / "pilot_extent_depth.png", dpi=150)
    plt.close(fig)
    reference = Path(spec["reference_image"])
    shutil.copyfile(reference, out / "climate_central_reference.png")
    html = (
        """<!doctype html><html><meta charset="utf-8"><title>Paradip exploratory comparison</title>
<style>body{font:16px system-ui;margin:2em;max-width:1600px} .maps{display:flex;gap:1em}.maps figure{width:50%;margin:0}img{max-width:100%}table{border-collapse:collapse}td,th{padding:.4em;border:1px solid #ccc}</style>
<h1>Paradip: exploratory model and Climate Central reference</h1>
<p>Same nominal SSP5-8.5, 2050, median SLR, RP100 settings. Model: dynamic SFINCS, GEDTM30 and GEBCO with assumed channel beds. Reference: CoastalDEM connected screening, MHHW conventions. The reference screenshot is not georeferenced; the image panels have different framing. Do not infer quantitative overlap, depth accuracy or area accuracy from these panels.</p>
<p><strong>Unresolved vertical conventions remain flagged. Results are sensitivity experiments, not scientifically validated or publication-ready estimates.</strong></p>
<div class="maps"><figure><img src="pilot_extent_depth.png"><figcaption>Maximum event depth, dry land beige; marine water pale blue; red reporting square.</figcaption></figure>
<figure><img src="climate_central_reference.png"><figcaption>Climate Central public reference; original attribution retained.</figcaption></figure></div>
<p><a href="candidate_outputs/max_depth_m.tif">Finest-tested depth COG</a> · <a href="candidate_outputs/blocks.csv">Block table</a> · <a href="candidate_outputs/districts.csv">District table</a>. Candidate tags and tables include failed convergence checks; this is not an accepted operational hazard layer.</p>
<h2>Direct raster-based sensitivity results</h2>"""
        + df.to_html(index=False)
        + f"<p>On the finest tested grid, a separate connected peak-level screening diagnostic using our terrain and water level gives {screening_area / 1e6:.2f} km². This is a model-method control, not a Climate Central measurement. Visual inspection of the reference shows more widespread inland risk than the dynamic model; agreement has not been established.</p>"
        + """<p>See sensitivity_summary.csv and quality_checks.json. Flood depth COGs and exact block/district tables remain in each case's run/outputs directory.</p></html>"""
    )
    (out / "comparison.html").write_text(html)
    result = {
        "checks": {k: bool(value) for k, value in checks.items()},
        "passed": sum(bool(value) for value in checks.values()),
        "total": len(checks),
        "convergence_assessment": convergence,
        "scientifically_validated": False,
        "reference_comparison": "qualitative only; no licensed georeferenced reference raster acquired",
        "unresolved_transformations": spec["unresolved_transformations"],
        "all_cases_executed": len(df) == len(spec["cases"]),
        "selected_export_case": selected_case,
        "candidate_package": "assessment/candidate_outputs",
        "assessment_quality_flags": extra_flags,
        "connected_screening_diagnostic": screening,
    }
    result["processing_code_hashes"] = {
        str(path): pipeline.digest(path)
        for path in [Path(__file__), Path(pipeline.__file__)]
    }
    pipeline.save_json(out / "quality_checks.json", result)
    if not all(checks.values()):
        raise ValueError("Output checks failed; inspect assessment/quality_checks.json")
    return out


def main() -> None:
    """Run local input validation, building, execution or assessment separately."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "stage", choices=["normalize-coast-rp", "check", "build", "run", "report"]
    )
    parser.add_argument("--spec", type=Path)
    parser.add_argument("--levels", type=Path)
    parser.add_argument("--coordinates", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.stage == "normalize-coast-rp":
        if not all([args.levels, args.coordinates, args.output]):
            parser.error(
                "normalize-coast-rp requires --levels, --coordinates and --output"
            )
        normalize_author_return_levels(args.levels, args.coordinates, args.output)
        return
    if args.spec is None:
        parser.error("This stage requires --spec")
    spec = read_spec(args.spec)
    if args.stage == "check":
        print(json.dumps({"sources_verified": len(check_sources(spec))}))
    elif args.stage == "build":
        print(build(spec))
    elif args.stage == "run":
        execute(spec)
    else:
        report(spec)


if __name__ == "__main__":
    main()
