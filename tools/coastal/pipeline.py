"""Validated, independently runnable coastal preparation, solver and export stages.

Only regular, north-up, projected metre grids are supported. Source preparation
must align terrain, Manning n and a surveyed/classified existing-marine mask.
No implicit reprojection, vertical conversion, gap filling or SLR extrapolation.
"""

from __future__ import annotations

import argparse
from collections import deque
from datetime import datetime, timezone
import hashlib
from importlib.metadata import version
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
from typing import Any

import geopandas as gpd
import numpy as np
import pandas as pd
from pyproj import CRS, Transformer
import rasterio
from rasterio.features import geometry_mask
from rasterio.shutil import copy as raster_copy
from shapely.geometry import Point
import yaml

LOG = logging.getLogger(__name__)
NODATA = -9999.0
PACKAGES = (
    "hydromt_sfincs",
    "hydromt",
    "numpy",
    "pandas",
    "rasterio",
    "geopandas",
    "pyproj",
    "xarray",
    "netCDF4",
)


def digest(path: Path) -> str:
    """Return a streaming SHA-256 digest of a source or artifact."""
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def save_json(path: Path, value: Any) -> None:
    """Atomically write a strict machine-readable JSON document."""
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(value, indent=2, allow_nan=False) + "\n", encoding="utf-8"
    )
    temporary.replace(path)


def load_config(path: Path) -> dict:
    """Read YAML/JSON and resolve all paths relative to the configuration file."""
    path = path.resolve()
    c = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(c, dict):
        raise ValueError("Configuration must be a mapping")
    c["_config_path"] = str(path)
    c["_config_sha256"] = digest(path)
    for key, item in c["inputs"].items():
        item["path"] = str((path.parent / item["path"]).resolve())
    c["work_dir"] = str((path.parent / c["work_dir"]).resolve())
    return c


def _finite(value: Any, name: str, minimum: float | None = None) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid {name}: {value}") from exc
    if not np.isfinite(result) or (minimum is not None and result < minimum):
        raise ValueError(f"Invalid {name}: {value}")
    return result


def _has_text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _check_raster_units(
    src: rasterio.io.DatasetReader, name: str, expected: str
) -> None:
    """Reject conflicting band/dataset units without assuming a conversion."""
    aliases = {
        "m": {"m", "meter", "meters", "metre", "metres"},
        "s m-1/3": {"sm-1/3", "s.m-1/3", "sm^-1/3", "sm^(-1/3)", "s/m^(1/3)"},
    }
    declarations = [src.units[0]]
    for tags in (src.tags(), src.tags(1)):
        declarations.extend(
            value
            for key, value in tags.items()
            if key.casefold() in {"unit", "units", "unittype"}
        )
    for value in declarations:
        if value is None or not value.strip():
            continue  # Untagged inputs still require the explicit configuration declaration.
        normalized = "".join(value.casefold().split())
        if normalized not in aliases[expected]:
            raise ValueError(
                f"{name}: raster units {value!r} conflict with required {expected!r}; "
                "convert the source explicitly before preparation"
            )


def _vector(c: dict, name: str, crs: CRS, kind: str) -> gpd.GeoDataFrame:
    g = gpd.read_file(c["inputs"][name]["path"])
    if g.empty or g.crs is None:
        raise ValueError(f"{name}: empty or missing CRS")
    if g.geometry.is_empty.any() or g.geometry.isna().any() or not g.is_valid.all():
        raise ValueError(f"{name}: empty/missing/invalid geometry")
    if not g.geom_type.isin(
        [kind, "Multi" + kind] if kind == "Polygon" else [kind]
    ).all():
        raise ValueError(f"{name}: expected {kind} geometry")
    return g.to_crs(crs)


def connected_domain(candidate: np.ndarray, seeds: np.ndarray) -> np.ndarray:
    """Keep only four-neighbour candidate cells connected to open marine seeds."""
    result = np.zeros(candidate.shape, dtype=bool)
    queue = deque(map(tuple, np.argwhere(candidate & seeds)))
    for row, col in queue:
        result[row, col] = True
    while queue:
        row, col = queue.popleft()
        for rr, cc in ((row - 1, col), (row + 1, col), (row, col - 1), (row, col + 1)):
            if (
                0 <= rr < result.shape[0]
                and 0 <= cc < result.shape[1]
                and candidate[rr, cc]
                and not result[rr, cc]
            ):
                result[rr, cc] = True
                queue.append((rr, cc))
    return result


def quality_flags(c: dict) -> list[str]:
    """Return mandatory run labels plus explicit source/experiment limitations."""
    flags = [
        "SYNTHETIC_NOT_SCIENTIFICALLY_VALIDATED"
        if c["synthetic"]
        else "PILOT_NOT_OBSERVATIONALLY_VALIDATED"
    ]
    extra = c.get("quality_flags", [])
    if not isinstance(extra, list) or any(
        not _has_text(flag) or ";" in flag for flag in extra
    ):
        raise ValueError(
            "quality_flags must be a list of nonempty semicolon-free strings"
        )
    flags.extend(extra)
    if c.get("references", {}).get("status") == "unresolved_sensitivity":
        flags.append("UNRESOLVED_VERTICAL_REFERENCE_SENSITIVITY_ONLY")
    if c.get("sea_level_mode") == "no_added_slr":
        flags.append("NO_ADDED_SLR_1995_2014_REFERENCE")
    if c.get("event", {}).get("kind") == "tide_only":
        flags.append("TIDE_DOMINATED_REFERENCE_NO_RETURN_PERIOD")
    if c.get("event", {}).get("kind") == "water_level_sensitivity":
        flags.append("WATER_LEVEL_SENSITIVITY_NO_RETURN_PERIOD")
    return list(dict.fromkeys(flags))


def coast_connected_initial_level(
    terrain: np.ndarray, active: np.ndarray, seeds: np.ndarray, level: float
) -> np.ndarray:
    """Initialize submerged cells reachable below the coastal starting level.

    Other active cells start dry at their bed; disconnected low depressions are
    not pre-flooded. Inactive cells retain NoData. All inputs share one grid.
    """
    if terrain.shape != active.shape or terrain.shape != seeds.shape:
        raise ValueError("Initial-condition arrays must share a grid")
    if not np.isfinite(level) or not np.isfinite(terrain[active]).all():
        raise ValueError("Initial condition needs finite active beds and water level")
    wet = connected_domain(active & (terrain < level), seeds)
    return np.where(active, np.where(wet, level, terrain), NODATA).astype("float32")


def check_solver_depths(depths: np.ndarray, tolerance_m: float = 0) -> dict:
    """Reject invalid depths; quantify explicitly permitted submillimetre noise.

    The tolerance is capped at 1 mm and does not modify native output. Exported
    maximum inundation depths remain clipped at zero independently.
    """
    tolerance = _finite(tolerance_m, "solver depth tolerance", 0)
    if tolerance > 0.001:
        raise ValueError("Solver numerical depth tolerance cannot exceed 0.001 m")
    if not depths.size or not np.isfinite(depths).all() or (depths < -tolerance).any():
        raise ValueError("Invalid time-series depths on active land")
    return {
        "tolerance_m": tolerance,
        "negative_samples": int((depths < 0).sum()),
        "minimum_raw_depth_m": float(depths.min()),
    }


def classify_solver_maxima(
    zmax: np.ndarray,
    hmax: np.ndarray,
    h: np.ndarray,
    wet_seconds: np.ndarray,
    land: np.ndarray,
    zfill: float,
    hfill: float,
    recording_threshold_m: float,
    tolerance_m: float,
) -> tuple[np.ndarray, np.ndarray]:
    """Distinguish never-wet land from source-censored shallow maxima.

    SFINCS 2.3 writes maxima only above huthresh. Wet duration accumulated at
    every solver step with zero threshold proves dryness; hourly snapshots do
    not. Shallow wet cells lacking an exact maximum remain explicitly invalid.
    """
    if not np.isfinite(wet_seconds[:, land]).all() or (wet_seconds[:, land] < 0).any():
        raise ValueError("Invalid all-step wet duration on active land")
    missing = (zmax == zfill).all(axis=0) & (hmax == hfill).all(axis=0) & land
    ever_wet = (wet_seconds > 0).any(axis=0) | (h > 0).any(axis=0)
    dry = missing & ~ever_wet & (np.abs(h) <= tolerance_m).all(axis=0)
    censored = missing & ever_wet
    if (h[:, censored] > recording_threshold_m + tolerance_m).any():
        raise ValueError("Missing maxima exceed documented shallow-output censoring")
    return dry, censored


def validate(c: dict) -> dict:
    """Check source contracts and return aligned inputs without writing any files.

    Unknown datums or missing marine classifications fail. Terrain gaps are
    excluded explicitly; gaps in roughness at candidate model cells fail.
    """
    required = {
        "terrain",
        "roughness",
        "marine",
        "domain",
        "boundary",
        "hydrograph",
        "slr",
        "blocks",
        "districts",
    }
    if set(c["inputs"]) != required:
        raise ValueError(f"inputs must contain exactly {sorted(required)}")
    for name, item in c["inputs"].items():
        if not Path(item["path"]).is_file():
            raise FileNotFoundError(f"{name}: {item['path']}")
        if not _has_text(item.get("source")):
            raise ValueError(f"{name}: source citation required")
    scenario = c["scenario"]
    if scenario["ssp"] not in ("ssp245", "ssp585") or scenario["year"] not in (
        2030,
        2050,
        2070,
    ):
        raise ValueError("Supported scenarios: ssp245/ssp585 and years 2030/2050/2070")
    quantile = _finite(scenario["slr_quantile"], "slr_quantile", 0)
    if quantile > 1:
        raise ValueError("slr_quantile must be in [0,1]")
    event_kind = c["event"].get("kind", "storm_tide")
    if event_kind not in ("storm_tide", "tide_only", "water_level_sensitivity"):
        raise ValueError("Unknown event kind")
    sea_level_mode = c.get("sea_level_mode", "projected")
    if sea_level_mode not in ("projected", "no_added_slr"):
        raise ValueError("Unknown sea_level_mode")
    if sea_level_mode == "no_added_slr" and (
        c.get("experiment_purpose") != "reference_sensitivity"
        or c["references"]["event_slr_reference_year"] != "1995-2014"
    ):
        raise ValueError(
            "No-added-SLR cases require reference_sensitivity and 1995-2014 reference"
        )
    if event_kind == "tide_only" and (
        scenario["return_period_years"] is not None
        or c["event"]["return_period_years"] is not None
        or sea_level_mode != "no_added_slr"
    ):
        raise ValueError(
            "Tide-only reference requires null return periods and no_added_slr"
        )
    if event_kind == "water_level_sensitivity" and (
        scenario["return_period_years"] is not None
        or c["event"]["return_period_years"] is not None
        or sea_level_mode != "no_added_slr"
        or c.get("experiment_purpose") != "reference_sensitivity"
    ):
        raise ValueError(
            "Water-level sensitivity requires null return periods and no_added_slr reference_sensitivity"
        )
    if event_kind == "storm_tide" and (
        _finite(scenario["return_period_years"], "return period", 1)
        != c["event"]["return_period_years"]
    ):
        raise ValueError("Scenario and design event return periods differ")
    _finite(c["depth_threshold_m"], "depth threshold", 0.000001)
    _finite(c["connectivity_ceiling_m"], "connectivity ceiling")
    _finite(c["initial_water_level_m"], "initial water level")
    tolerance = _finite(
        c.get("solver_depth_tolerance_m", 0), "solver depth tolerance", 0
    )
    if tolerance > 0.001:
        raise ValueError("Solver numerical depth tolerance cannot exceed 0.001 m")
    if not isinstance(c.get("allow_shallow_censored_nodata", False), bool):
        raise ValueError("allow_shallow_censored_nodata must be a boolean")
    if not _has_text(c.get("connectivity_rationale")):
        raise ValueError("Document the physical domain and connectivity rationale")
    if not 0 < _finite(c["minimum_coverage"], "minimum coverage") <= 1:
        raise ValueError("minimum_coverage must be in (0,1]")
    if c["inputs"]["terrain"]["units"] != "m" or c["event"]["units"] != "m":
        raise ValueError("Terrain and water levels must use metres")
    if c["inputs"]["roughness"]["units"] != "s m-1/3":
        raise ValueError("Roughness must be Manning n in s m-1/3")
    refs = c["references"]
    status = refs.get("status", "declared_resolved")
    if status not in ("declared_resolved", "unresolved_sensitivity"):
        raise ValueError("Unknown reference status")
    unresolved = refs.get("unresolved_transformations", [])
    if not isinstance(unresolved, list) or any(not _has_text(v) for v in unresolved):
        raise ValueError("unresolved_transformations must be a list of descriptions")
    if status == "unresolved_sensitivity":
        if (
            c.get("experiment_purpose") != "reference_sensitivity"
            or not unresolved
            or not _has_text(refs.get("sensitivity_rationale"))
        ):
            raise ValueError(
                "Unresolved references require an explicit reference_sensitivity experiment and rationale"
            )
        _finite(refs.get("sensitivity_offset_m"), "reference sensitivity offset")
    elif unresolved:
        raise ValueError("Unresolved transformations cannot be declared resolved")
    quality_flags(c)
    if c.get("initial_condition_mode", "uniform") not in ("uniform", "coast_connected"):
        raise ValueError("Unknown initial_condition_mode")
    for key in ("terrain_datum", "water_level_datum", "initial_datum", "model_datum"):
        value = refs.get(key)
        if not _has_text(value) or value.strip().lower() in (
            "unknown",
            "unresolved",
            "tbd",
            "none",
            "null",
            "nan",
        ):
            raise ValueError(f"Unresolved vertical datum: {key}")
    if (
        not len(
            {
                refs[k]
                for k in (
                    "terrain_datum",
                    "water_level_datum",
                    "initial_datum",
                    "model_datum",
                )
            }
        )
        == 1
    ):
        raise ValueError(
            "Incompatible vertical references: transform inputs externally and document it"
        )
    if not _has_text(refs.get("datum_evidence")) or refs["slr_baseline"] != "1995-2014":
        raise ValueError("Datum evidence and AR6 1995-2014 baseline required")
    event = c["event"]
    for key in (
        "return_level_source",
        "shape_source",
        "shape_description",
        "future_storm_assumption",
    ):
        if not _has_text(event.get(key)):
            raise ValueError(f"Incomplete forcing metadata: {key}")
    if (
        event["future_storm_assumption"]
        != "stationary design event; additive relative SLR only"
    ):
        raise ValueError(
            "Only stationary event statistics with additive relative SLR are supported"
        )
    start, stop = pd.Timestamp(event["start"]), pd.Timestamp(event["stop"])
    if (
        start.tz is None
        or stop.tz is None
        or stop <= start
        or event["timezone"] != "UTC"
    ):
        raise ValueError("Event must have increasing timezone-aware UTC start/stop")
    duration = (stop - start).total_seconds()
    if duration != _finite(event["duration_seconds"], "event duration", 1):
        raise ValueError("Event duration disagrees with start/stop")
    for key in (
        "map_interval_seconds",
        "maximum_forcing_gap_seconds",
        "timeout_seconds",
    ):
        _finite(c[key], key, 1)
    if c["map_interval_seconds"] > duration:
        raise ValueError("Map output interval exceeds event duration")
    intervals = duration / c["map_interval_seconds"]
    if not np.isclose(intervals, round(intervals), rtol=0, atol=1e-9):
        raise ValueError(
            "map_interval_seconds must divide event duration exactly so the final "
            "depth map covers the event end"
        )
    if not isinstance(c.get("synthetic"), bool):
        raise ValueError("synthetic must explicitly be true or false")
    reference_year = refs["event_slr_reference_year"]
    if isinstance(reference_year, (int, float)) and reference_year >= scenario["year"]:
        raise ValueError("Event SLR reference year must precede representative year")
    arrays = {}
    with rasterio.open(c["inputs"]["terrain"]["path"]) as src:
        profile = src.profile.copy()
        crs = CRS(src.crs)
        transform = src.transform
        if (
            not crs.is_projected
            or crs.to_epsg() is None
            or any(axis.unit_conversion_factor != 1 for axis in crs.axis_info[:2])
            or transform.b != 0
            or transform.d != 0
            or transform.a <= 0
            or transform.e >= 0
        ):
            raise ValueError("Use a north-up EPSG projected grid in metres")
        if src.count != 1:
            raise ValueError("Terrain must be single-band")
        _check_raster_units(src, "terrain", "m")
        arrays["terrain"] = src.read(1, masked=True).astype(float).filled(np.nan)
    for name in ("roughness", "marine"):
        with rasterio.open(c["inputs"][name]["path"]) as src:
            if (
                src.count != 1
                or src.crs != crs
                or src.transform != transform
                or (src.height, src.width) != arrays["terrain"].shape
            ):
                raise ValueError(
                    f"{name}: incompatible CRS/grid; align explicitly before preparation"
                )
            if name == "roughness":
                _check_raster_units(src, name, "s m-1/3")
            arrays[name] = src.read(1).astype(float)
            arrays[name][src.read_masks(1) == 0] = np.nan
    domain = _vector(c, "domain", crs, "Polygon")
    inside = geometry_mask(
        domain.geometry, arrays["terrain"].shape, transform, invert=True
    )
    terrain_ok = np.isfinite(arrays["terrain"])
    if not np.isin(arrays["marine"][inside & terrain_ok], [0, 1]).all():
        raise ValueError(
            "Marine mask must classify every valid domain cell as 0=land or 1=marine"
        )
    candidate = inside & terrain_ok & (arrays["terrain"] <= c["connectivity_ceiling_m"])
    rough = arrays["roughness"][candidate]
    if not np.all(np.isfinite(rough) & (rough > 0) & (rough <= 1)):
        raise ValueError(
            "Missing or invalid Manning n at candidate cells (expected 0 < n <= 1)"
        )
    boundary = _vector(c, "boundary", crs, "Point")
    if (
        "boundary_id" not in boundary
        or boundary.boundary_id.isna().any()
        or boundary.boundary_id.duplicated().any()
    ):
        raise ValueError("Boundary IDs must be present and unique")
    boundary["boundary_id"] = boundary.boundary_id.astype(str)
    seeds = np.zeros(candidate.shape, bool)
    for point in boundary.geometry:
        col, row = ~transform * (point.x, point.y)
        row, col = int(np.floor(row)), int(np.floor(col))
        if not (
            0 <= row < seeds.shape[0]
            and 0 <= col < seeds.shape[1]
            and candidate[row, col]
            and arrays["marine"][row, col] == 1
        ):
            raise ValueError("Boundary point must occupy a valid candidate marine cell")
        # Open ocean cells must touch an edge of the candidate domain.
        if all(
            0 <= rr < seeds.shape[0] and 0 <= cc < seeds.shape[1] and candidate[rr, cc]
            for rr, cc in (
                (row - 1, col),
                (row + 1, col),
                (row, col - 1),
                (row, col + 1),
            )
        ):
            raise ValueError("Open marine boundary must touch model perimeter")
        seeds[row, col] = True
    active = connected_domain(candidate, seeds)
    if not active.any() or not (active & (arrays["marine"] == 0)).any():
        raise ValueError("No coast-connected valid land in model domain")
    hydro = pd.read_csv(c["inputs"]["hydrograph"]["path"])
    ids = boundary.boundary_id.tolist()
    if set(hydro.columns) != {"time", *ids} or len(hydro) < 3:
        raise ValueError(
            "Incomplete forcing: time plus every boundary ID and at least three samples required"
        )
    time = pd.to_datetime(hydro.pop("time"), utc=True, errors="raise")
    # Requiring explicit UTC suffix avoids treating ambiguous local times as UTC.
    raw_time = pd.read_csv(c["inputs"]["hydrograph"]["path"], usecols=["time"])[
        "time"
    ].astype(str)
    if not raw_time.str.endswith(("Z", "+00:00")).all():
        raise ValueError("Hydrograph timestamps must explicitly use UTC")
    if (
        not time.is_monotonic_increasing
        or time.duplicated().any()
        or time.iloc[0] != start
        or time.iloc[-1] != stop
        or time.diff().dt.total_seconds().max() > c["maximum_forcing_gap_seconds"]
    ):
        raise ValueError(
            "Incomplete forcing: require ordered, unique, full-duration samples without excessive gaps"
        )
    if not np.isfinite(hydro.to_numpy(dtype=float)).all():
        raise ValueError("Forcing contains missing/non-finite levels")
    if not np.isclose(
        hydro.to_numpy().max(),
        _finite(event["return_level_m"], "return level"),
        atol=1e-6,
    ):
        raise ValueError("Hydrograph peak differs from documented return level")
    if not np.allclose(hydro.iloc[0], c["initial_water_level_m"], atol=1e-6):
        raise ValueError(
            "Initial condition must match the initial coastal level at every boundary"
        )
    slr = pd.read_csv(c["inputs"]["slr"]["path"])
    needed = {
        "scenario",
        "year",
        "quantile",
        "relative_sea_level_mm",
        "location_id",
        "longitude",
        "latitude",
    }
    if not needed.issubset(slr):
        raise ValueError(f"SLR table requires {sorted(needed)}")
    selected = slr[
        (slr.scenario == scenario["ssp"])
        & (slr["quantile"] == quantile)
        & (slr.location_id.astype(str) == str(c["slr_location_id"]))
    ]
    if selected.year.duplicated().any():
        raise ValueError("Duplicate SLR projection year")
    values = selected.set_index("year")
    refyear = refs["event_slr_reference_year"]
    if scenario["year"] not in values.index or (
        refyear != "1995-2014" and refyear not in values.index
    ):
        raise ValueError(
            "Missing exact AR6 target/reference year; no implicit interpolation/extrapolation"
        )
    numeric = selected[
        ["year", "quantile", "relative_sea_level_mm", "longitude", "latitude"]
    ].to_numpy(float)
    if (
        not np.isfinite(numeric).all()
        or not selected.longitude.between(-180, 180).all()
        or not selected.latitude.between(-90, 90).all()
    ):
        raise ValueError("Non-finite/out-of-range AR6 regional values")
    if selected[["longitude", "latitude"]].drop_duplicates().shape[0] != 1:
        raise ValueError("SLR location changes between projection years")
    xx, yy = Transformer.from_crs(4326, crs, always_xy=True).transform(
        float(selected.iloc[0].longitude), float(selected.iloc[0].latitude)
    )
    if boundary.geometry.distance(Point(xx, yy)).min() > _finite(
        c["maximum_slr_distance_m"], "SLR distance", 1
    ):
        raise ValueError("AR6 projection point too far from coastal boundary")
    base = (
        0
        if refyear == "1995-2014"
        else float(values.loc[refyear, "relative_sea_level_mm"])
    )
    increment = (
        float(values.loc[scenario["year"], "relative_sea_level_mm"]) - base
    ) / 1000
    if sea_level_mode == "no_added_slr":
        increment = 0.0
    hydro.index = pd.DatetimeIndex(time).tz_convert("UTC").tz_localize(None)
    hydro += increment
    admins = {}
    for name in ("blocks", "districts"):
        g = _vector(c, name, crs, "Polygon")
        for field in ("admin_id", "district_id") if name == "blocks" else ("admin_id",):
            if field not in g or g[field].isna().any():
                raise ValueError(f"{name}: missing {field}")
            g[field] = g[field].astype(str)
        if g.admin_id.duplicated().any():
            raise ValueError(f"{name}: duplicate admin_id")
        # Exact overlap check protects area reconciliation; touching borders are fine.
        if g.geometry.area.sum() - g.geometry.union_all().area > 0.01:
            raise ValueError(f"{name}: overlapping administrative polygons")
        admins[name] = g
    if not set(admins["blocks"].district_id).issubset(
        set(admins["districts"].admin_id)
    ):
        raise ValueError("Block district_id has no corresponding district")
    for _, block in admins["blocks"].iterrows():
        parent = (
            admins["districts"].set_index("admin_id").loc[block.district_id].geometry
        )
        if block.geometry.difference(parent).area > 0.01:
            raise ValueError("Block geometry lies outside its declared district")
    return dict(
        arrays=arrays,
        profile=profile,
        crs=crs,
        transform=transform,
        active=active,
        seeds=seeds,
        boundary=boundary,
        hydrograph=hydro,
        slr_increment_m=increment,
        admins=admins,
    )


def _identity(c: dict) -> dict:
    return {
        "config_sha256": c["_config_sha256"],
        "sources": {
            name: {**item, "sha256": digest(Path(item["path"]))}
            for name, item in c["inputs"].items()
        },
    }


def _artifacts(root: Path, names: list[str]) -> dict[str, str]:
    return {name: digest(root / name) for name in names}


def _verify_artifacts(root: Path, items: dict[str, str]) -> None:
    for name, expected in items.items():
        if digest(root / name) != expected:
            raise ValueError(
                f"Changed artifact: {root / name}; rerun the preceding stage"
            )


def _prepared(c: dict) -> tuple[Path, dict]:
    work = Path(c["work_dir"])
    p = json.loads((work / "prepared.json").read_text())
    if p["identity"] != _identity(c):
        raise ValueError("Configuration/source changed since preparation")
    _verify_artifacts(work / "model", p["model_files"])
    return work, p


def prepare(c: dict) -> Path:
    """Use HydroMT-SFINCS to write a new, immutable regular-grid model setup."""
    from hydromt_sfincs import SfincsModel

    v = validate(c)
    work = Path(c["work_dir"])
    work.mkdir(parents=True, exist_ok=True)
    model_dir = work / "model"
    if model_dir.exists():
        raise FileExistsError(
            f"Refusing to overwrite {model_dir}; choose a new work_dir"
        )
    logging.getLogger().addHandler(logging.FileHandler(work / "prepare.log"))
    model = SfincsModel(root=str(model_dir), mode="w", logger=LOG)
    t = v["transform"]
    rows, cols = v["active"].shape
    model.setup_grid(
        x0=t.c,
        y0=t.f + rows * t.e,
        dx=t.a,
        dy=-t.e,
        nmax=rows,
        mmax=cols,
        rotation=0,
        epsg=v["crs"].to_epsg(),
    )
    # HydroMT regular grids are stored south-to-north, source GeoTIFFs north-to-south.
    template = model.reggrid.empty_mask
    for name, values in (
        ("dep", v["arrays"]["terrain"]),
        ("manning", v["arrays"]["roughness"]),
        ("msk", np.where(v["seeds"], 2, v["active"].astype(np.uint8))),
    ):
        da = template.copy(
            data=np.flipud(values).astype(np.uint8 if name == "msk" else np.float32)
        )
        da.raster.set_nodata(0 if name == "msk" else NODATA)
        if name != "msk":
            da = da.fillna(NODATA)
        model.set_grid(da, name=name)
    start = pd.Timestamp(c["event"]["start"]).tz_convert("UTC").tz_localize(None)
    stop = pd.Timestamp(c["event"]["stop"]).tz_convert("UTC").tz_localize(None)
    model.setup_config(
        tref=start.strftime("%Y%m%d %H%M%S"),
        tstart=start.strftime("%Y%m%d %H%M%S"),
        tstop=stop.strftime("%Y%m%d %H%M%S"),
        dtout=c["map_interval_seconds"],
        dtmaxout=(stop - start).total_seconds(),
        trstout=0,
        advection=1,
        storevel=0,
        storetwet=1,
        twet_threshold=0.0,
        zsini=c["initial_water_level_m"] + v["slr_increment_m"],
        mskfile="sfincs.msk",
        indexfile="sfincs.ind",
        depfile="sfincs.dep",
        manningfile="sfincs.man",
    )
    if c.get("initial_condition_mode", "uniform") == "coast_connected":
        initial = coast_connected_initial_level(
            v["arrays"]["terrain"],
            v["active"],
            v["seeds"],
            c["initial_water_level_m"] + v["slr_increment_m"],
        )
        state = template.copy(data=np.flipud(initial))
        state.raster.set_nodata(NODATA)
        model.set_states(state, "zsini")
    locations = v["boundary"].copy()
    locations.index = pd.Index(range(1, len(locations) + 1), name="index")
    ts = v["hydrograph"].loc[:, locations.boundary_id.tolist()].copy()
    ts.columns = locations.index
    model.setup_waterlevel_forcing(timeseries=ts, locations=locations)
    model.write()
    # Preserve sub-centimetre SLR increments rather than the upstream 2-decimal default.
    model.write_forcing(fmt="%12.6f")
    files = sorted(
        str(p.relative_to(model_dir))
        for p in model_dir.rglob("*")
        if p.is_file() and p.suffix != ".log"
    )
    provenance = {
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "identity": _identity(c),
        "effective_configuration": c,
        "software": {p: version(p) for p in PACKAGES},
        "python": sys.version,
        "slr_increment_m": v["slr_increment_m"],
        "active_cells": int(v["active"].sum()),
        "land_cells": int((v["active"] & (v["arrays"]["marine"] == 0)).sum()),
        "quality_flags": quality_flags(c),
        "reference_status": c["references"].get("status", "declared_resolved"),
        "initial_condition_mode": c.get("initial_condition_mode", "uniform"),
        "steps": [
            "validate references and full event",
            "subtract AR6 event baseline from target",
            "four-neighbour coastal connectivity",
            "HydroMT regular-grid model write",
        ],
        "model_files": _artifacts(model_dir, files),
    }
    save_json(work / "prepared.json", provenance)
    LOG.info("Prepared %s; %s active cells", model_dir, provenance["active_cells"])
    return work


def run(c: dict, executable: Path) -> Path:
    """Execute a pinned real SFINCS binary and record successful output hashes."""
    work, prepared = _prepared(c)
    executable = executable.resolve(strict=True)
    expected = c["solver"]["sha256"]
    if len(expected) != 64 or digest(executable) != expected:
        raise ValueError("SFINCS executable SHA-256 differs from pinned configuration")
    marker = work / "executed.json"
    model = work / "model"
    if marker.exists() or (model / "sfincs_map.nc").exists():
        raise FileExistsError("Execution outputs already exist; prepare a new work_dir")
    started = datetime.now(timezone.utc).isoformat()
    env = {**os.environ, "OMP_NUM_THREADS": "1"}
    # Restrict the optional loader path to the solver subprocess, not Python.
    library_path = os.environ.get("IRT_SFINCS_LIBRARY_PATH")
    if library_path:
        env["LD_LIBRARY_PATH"] = library_path
    loader = os.environ.get("IRT_SFINCS_LOADER")
    command = [str(executable)]
    if loader:
        # An extracted OCI binary must use its matching glibc loader as well.
        command = [
            str(Path(loader).resolve(strict=True)),
            "--library-path",
            library_path or "",
            str(executable),
        ]
    with (work / "solver.log").open("w", encoding="utf-8") as stream:
        result = subprocess.run(
            command,
            cwd=model,
            env=env,
            stdout=stream,
            stderr=subprocess.STDOUT,
            timeout=c["timeout_seconds"],
            check=False,
        )
    if result.returncode != 0 or not (model / "sfincs_map.nc").is_file():
        raise RuntimeError(
            f"SFINCS failed ({result.returncode}); inspect {work / 'solver.log'}"
        )
    # SFINCS can return exit code zero even after a Fortran STOP on invalid input.
    log = (work / "solver.log").read_text(errors="replace")
    if "Simulation finished" not in log:
        raise RuntimeError(
            "SFINCS did not report completed simulation; inspect solver.log"
        )
    save_json(
        marker,
        {
            "prepared_sha256": digest(work / "prepared.json"),
            "started_utc": started,
            "finished_utc": datetime.now(timezone.utc).isoformat(),
            "command": command,
            "solver": c["solver"],
            "returncode": result.returncode,
            "outputs": _artifacts(model, ["sfincs_map.nc"]),
            "solver_log_sha256": digest(work / "solver.log"),
            "solver_library_path": library_path,
            "solver_loader_sha256": digest(Path(loader)) if loader else None,
            "solver_banner": log.splitlines()[:35],
            "software": prepared["software"],
        },
    )
    return work


def write_cog(
    path: Path,
    data: np.ndarray,
    profile: dict,
    nodata: float,
    units: str,
    metadata: dict[str, str] | None = None,
) -> None:
    """Write a georeferenced COG, preserving the explicit dry/invalid distinction."""
    temporary = path.with_suffix(".source.tif")
    p = {k: profile[k] for k in ("width", "height", "crs", "transform")}
    with rasterio.open(
        temporary, "w", driver="GTiff", count=1, dtype=data.dtype, nodata=nodata, **p
    ) as dst:
        dst.write(data, 1)
        dst.set_band_unit(1, units)
        dst.update_tags(
            units=units,
            depth_threshold_rule="depth >= configured threshold",
            AREA_OR_POINT="Area",
        )
        if metadata:
            dst.update_tags(**metadata)
    raster_copy(
        temporary,
        path,
        driver="COG",
        compress="DEFLATE",
        blocksize=256,
        overview_resampling="nearest",
    )
    temporary.unlink()


def administrative_statistics(
    depth: np.ndarray,
    marine: np.ndarray,
    transform: Any,
    admins: gpd.GeoDataFrame,
    c: dict,
    level: str,
) -> pd.DataFrame:
    """Compute each polygon directly using exact pixel/polygon intersection areas.

    Coverage uses polygon area minus known marine area. Unknown marine mask and
    areas outside the model grid remain uncovered. Depth quantiles are area-
    weighted inverse empirical CDFs (no interpolation). Empty wet sets yield NaN.
    This deliberately favours transparent small-pilot accuracy over national speed.
    """
    from shapely.geometry import box

    cell_area = abs(transform.a * transform.e)
    wet_grid = depth >= c["depth_threshold_m"]
    records = []
    for _, admin in admins.iterrows():
        geom = admin.geometry
        valid_area, marine_area = 0.0, 0.0
        wet_values, wet_weights = [], []
        # Bounding-window restriction avoids scanning unrelated pixels per admin.
        window = rasterio.windows.from_bounds(*geom.bounds, transform=transform)
        row0, col0 = (
            max(0, int(np.floor(window.row_off))),
            max(0, int(np.floor(window.col_off))),
        )
        row1 = min(depth.shape[0], int(np.ceil(window.row_off + window.height)))
        col1 = min(depth.shape[1], int(np.ceil(window.col_off + window.width)))
        for row in range(row0, row1):
            for col in range(col0, col1):
                x, y = transform * (col, row)
                weight = geom.intersection(
                    box(x, y + transform.e, x + transform.a, y)
                ).area
                if weight <= cell_area * 1e-12:
                    continue
                if marine[row, col] == 1:
                    marine_area += weight
                elif marine[row, col] == 0 and np.isfinite(depth[row, col]):
                    valid_area += weight
                    if wet_grid[row, col]:
                        wet_values.append(float(depth[row, col]))
                        wet_weights.append(weight)
        land_area = max(0.0, geom.area - marine_area)
        coverage = min(1.0, valid_area / land_area) if land_area > 0 else np.nan
        wet_area = sum(wet_weights)
        flags = quality_flags(c)
        if not valid_area:
            flags.append("NO_VALID_LAND")
        if land_area > 0 and (
            not np.isfinite(coverage) or coverage < c["minimum_coverage"]
        ):
            flags.append("PARTIAL_COVERAGE")
        if not wet_area:
            flags.append("NO_INUNDATED_LAND")
        stats = dict.fromkeys(
            ("mean_depth_m", "median_depth_m", "p90_depth_m", "max_depth_m"), np.nan
        )
        if wet_area:
            order = np.argsort(wet_values)
            values, weights = (
                np.asarray(wet_values)[order],
                np.asarray(wet_weights)[order],
            )
            cumulative = np.cumsum(weights) / wet_area
            stats = {
                "mean_depth_m": float(np.average(values, weights=weights)),
                "median_depth_m": float(values[np.searchsorted(cumulative, 0.5)]),
                "p90_depth_m": float(
                    values[min(np.searchsorted(cumulative, 0.9), len(values) - 1)]
                ),
                "max_depth_m": float(values[-1]),
            }
        records.append(
            {
                "admin_id": admin.admin_id,
                "admin_level": level,
                "district_id": admin.district_id
                if level == "block"
                else admin.admin_id,
                "scenario": c["scenario"]["ssp"],
                "representative_year": c["scenario"]["year"],
                "return_period_years": c["scenario"]["return_period_years"],
                "slr_quantile": c["scenario"]["slr_quantile"],
                "sea_level_mode": c.get("sea_level_mode", "projected"),
                "forcing_kind": c["event"].get("kind", "storm_tide"),
                "depth_threshold_m": c["depth_threshold_m"],
                "potential_land_area_m2": land_area,
                "valid_land_area_m2": valid_area,
                "inundated_area_m2": wet_area,
                "inundated_land_pct": 100 * wet_area / valid_area
                if valid_area
                else np.nan,
                **stats,
                "coverage_fraction": coverage,
                "quality_flags": ";".join(flags),
            }
        )
    return pd.DataFrame(records)


def postprocess(c: dict) -> Path:
    """Export event maximum land depth and independent block/district summaries."""
    from hydromt_sfincs import SfincsModel

    v = validate(c)
    work, _ = _prepared(c)
    execution = json.loads((work / "executed.json").read_text())
    if execution["prepared_sha256"] != digest(work / "prepared.json"):
        raise ValueError("Execution belongs to another preparation")
    _verify_artifacts(work / "model", execution["outputs"])
    model = SfincsModel(root=str(work / "model"), mode="r", logger=LOG)
    model.read()
    model.read_results()
    if "zsmax" not in model.results:
        raise ValueError("Solver output has no event-maximum water level zsmax")
    zs = model.results["zsmax"]
    # Use every maximum-output interval, not just the final map snapshot.
    dims = [d for d in zs.dims if d not in ("x", "y")]
    if dims:
        zs = zs.max(dim=dims, skipna=True)
    if zs.raster.res[1] > 0:
        zs = zs.raster.flipud()
    if (
        zs.shape != v["active"].shape
        or not np.allclose(tuple(zs.raster.transform), tuple(v["transform"]))
        or zs.raster.crs != v["crs"]
    ):
        raise ValueError("Solver result grid differs from prepared terrain")
    water = zs.values.astype(float)
    land = v["active"] & (v["arrays"]["marine"] == 0)
    import xarray as xr

    # SFINCS 2.3 censors maxima below huthresh. All-step wet duration at a
    # zero threshold distinguishes never-wet land from censored shallow water.
    # Snapshot zeros alone cannot prove dryness between output times.
    with xr.open_dataset(
        work / "model/sfincs_map.nc", mask_and_scale=False, decode_timedelta=False
    ) as raw:
        for key in ("zsmax", "hmax", "h", "zb"):
            if raw[key].attrs.get("units") != "m":
                raise ValueError(f"Solver {key} does not declare metres")
        if (
            not np.isfinite(raw.status.values).all()
            or not (raw.status.values == 0).all()
        ):
            raise ValueError("Solver NetCDF status is not successful")
        expected_start = (
            pd.Timestamp(c["event"]["start"]).tz_convert("UTC").tz_localize(None)
        )
        expected_stop = (
            pd.Timestamp(c["event"]["stop"]).tz_convert("UTC").tz_localize(None)
        )
        if (
            pd.Timestamp(raw.time.values[0]) != expected_start
            or pd.Timestamp(raw.time.values[-1]) != expected_stop
            or pd.Timestamp(raw.timemax.values[-1]) != expected_stop
        ):
            raise ValueError("Solver output does not cover the entire event")

        def north_up(name: str, dims: tuple[str, ...]) -> np.ndarray:
            return np.flip(raw[name].transpose(*dims).values, axis=-2)

        msk = north_up("msk", ("n", "m"))
        bed = north_up("zb", ("n", "m"))
        h = north_up("h", ("time", "n", "m"))
        zmax = north_up("zsmax", ("timemax", "n", "m"))
        hmax = north_up("hmax", ("timemax", "n", "m"))
        if not np.array_equal(msk > 0, v["active"]) or not np.allclose(
            bed[land], v["arrays"]["terrain"][land], atol=1e-5
        ):
            raise ValueError("Solver modelled mask/terrain differ from preparation")
        numerical_depths = check_solver_depths(
            h[:, land], c.get("solver_depth_tolerance_m", 0)
        )
        if (
            "tmax" not in raw
            or raw.inp.attrs.get("twet_threshold") != 0
            or raw.tmax.attrs.get("units") != "seconds"
        ):
            raise ValueError(
                "All-step wet duration with zero threshold required; rerun preparation"
            )
        wet_seconds = north_up("tmax", ("timemax", "n", "m"))
        dry, censored = classify_solver_maxima(
            zmax,
            hmax,
            h,
            wet_seconds,
            land,
            raw.zsmax.attrs["_FillValue"],
            raw.hmax.attrs["_FillValue"],
            float(raw.inp.attrs["huthresh"]),
            numerical_depths["tolerance_m"],
        )
        if censored.any() and not c.get("allow_shallow_censored_nodata", False):
            raise ValueError(
                "Shallow maxima censored by solver; explicitly allow censored NoData or revise the output contract"
            )
        numerical_depths["shallow_censored_land_cells"] = int(censored.sum())
        numerical_depths["censored_depth_upper_bound_m"] = float(
            raw.inp.attrs["huthresh"]
        )
    water[dry] = v["arrays"]["terrain"][dry]
    land_valid = land & ~censored
    if not np.isfinite(water[land_valid]).all() or (water[land_valid] <= NODATA).any():
        raise ValueError(
            "Missing solver maxima on active land; refusing to label invalid cells dry"
        )
    depth = np.where(
        land_valid, np.maximum(0, water - v["arrays"]["terrain"]), np.nan
    ).astype("float32")
    extent = np.where(
        np.isfinite(depth), (depth >= c["depth_threshold_m"]).astype("uint8"), 255
    ).astype("uint8")
    output = work / "outputs"
    if output.exists():
        raise FileExistsError(f"Refusing to overwrite {output}")
    output.mkdir()
    flags = quality_flags(c)
    if censored.any():
        flags.append("SHALLOW_SOLVER_MAXIMA_CENSORED_NODATA")
    metadata = {
        "quality_flags": ";".join(flags),
        "reference_status": c["references"].get("status", "declared_resolved"),
        "experiment_purpose": c.get("experiment_purpose", "pilot"),
        "sea_level_mode": c.get("sea_level_mode", "projected"),
        "forcing_kind": c["event"].get("kind", "storm_tide"),
        "slr_increment_m": str(v["slr_increment_m"]),
    }
    write_cog(
        output / "max_depth_m.tif",
        np.where(np.isfinite(depth), depth, NODATA).astype("float32"),
        v["profile"],
        NODATA,
        "m",
        metadata,
    )
    write_cog(
        output / "inundation_extent.tif", extent, v["profile"], 255, "1", metadata
    )
    validity = np.where(land_valid, 1, np.where(censored, 2, 0)).astype("uint8")
    write_cog(
        output / "depth_validity.tif",
        validity,
        v["profile"],
        255,
        "1",
        {
            **metadata,
            "class_0": "outside valid reporting land",
            "class_1": "valid depth",
            "class_2": "solver maximum censored below output threshold; depth is NoData",
        },
    )
    stats_config = {**c, "quality_flags": flags}
    for name, level in (("blocks", "block"), ("districts", "district")):
        frame = administrative_statistics(
            depth,
            v["arrays"]["marine"],
            v["transform"],
            v["admins"][name],
            stats_config,
            level,
        )
        frame.to_csv(output / f"{name}.csv", index=False, na_rep="")
    save_json(
        output / "provenance.json",
        {
            "identity": _identity(c),
            "prepared_sha256": digest(work / "prepared.json"),
            "executed_sha256": digest(work / "executed.json"),
            "steps": [
                "maximum of all zsmax intervals minus model bed; clip at zero",
                "exclude existing marine and inactive cells",
                "COG export",
                "exact pixel intersection weighted statistics independently at both admin levels",
            ],
            "units": "m",
            "inundation_rule": f"depth >= {c['depth_threshold_m']} m",
            "area_method": "projected grid m2; exact polygon/pixel intersection",
            "quantile_method": "area-weighted inverse empirical CDF",
            "scientifically_validated": False,
            "quality_flags": flags,
            "reference_status": metadata["reference_status"],
            "sea_level_mode": metadata["sea_level_mode"],
            "forcing_kind": metadata["forcing_kind"],
            "slr_increment_m": v["slr_increment_m"],
            "solver_depth_numerics": numerical_depths,
            "outputs": _artifacts(
                output,
                [
                    "max_depth_m.tif",
                    "inundation_extent.tif",
                    "depth_validity.tif",
                    "blocks.csv",
                    "districts.csv",
                ],
            ),
        },
    )
    return output


def main() -> None:
    """Run a single explicit pilot stage from the command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["validate", "prepare", "run", "postprocess"])
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument(
        "--executable", type=Path, help="Pinned SFINCS binary; required for run"
    )
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    try:
        c = load_config(args.config)
        if args.stage == "validate":
            v = validate(c)
            print(
                json.dumps(
                    {
                        "valid": True,
                        "active_cells": int(v["active"].sum()),
                        "slr_increment_m": v["slr_increment_m"],
                    }
                )
            )
        elif args.stage == "prepare":
            print(prepare(c))
        elif args.stage == "run":
            if args.executable is None:
                parser.error("run requires --executable")
            print(run(c, args.executable))
        else:
            print(postprocess(c))
    except (
        ValueError,
        KeyError,
        OSError,
        RuntimeError,
        subprocess.TimeoutExpired,
    ) as exc:
        LOG.error("%s", exc)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
