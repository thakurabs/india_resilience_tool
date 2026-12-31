"""Isolate coastal forcing, terrain and assumed-bed sensitivity on frozen geometry.

Each case changes exactly one declared ingredient from a completed no-added-SLR
parent. Neither numerical levels nor alternative terrain establish validation.
"""

from __future__ import annotations

import argparse
from copy import deepcopy
import json
from pathlib import Path
import re
import shutil

import numpy as np
import pandas as pd
import rasterio
from rasterio.warp import reproject, Resampling, transform_bounds
from rasterio.windows import from_bounds
import yaml

from tools.coastal import pipeline, real_pilot, reference_cases, deltadtm
from tools.coastal.grid_diagnostics import _verified_case


def read_spec(path: Path) -> dict:
    """Load a bounded, explicit one-factor experiment and resolve source paths."""
    path = path.resolve()
    spec = yaml.safe_load(path.read_text())
    for key in ("parent_spec", "parent_config", "work_dir"):
        spec[key] = str((path.parent / spec[key]).resolve())
    spec["_spec_path"] = str(path)
    spec["parent"] = real_pilot.read_spec(Path(spec["parent_spec"]))
    if not 1 <= len(spec["cases"]) <= 8:
        raise ValueError("Declare between one and eight bounded cases")
    names = [case["name"] for case in spec["cases"]]
    if len(set(names)) != len(names) or any(
        not re.fullmatch(r"[a-z][a-z0-9_]*", n) for n in names
    ):
        raise ValueError("Case names must be unique safe identifiers")
    for case in spec["cases"]:
        if case["kind"] not in ("level", "terrain", "channel_bed"):
            raise ValueError("Unknown controlled case kind")
        for source in case.get("sources", {}).values():
            source["path"] = str((path.parent / source["path"]).resolve())
    return spec


def channel_bed(
    bed: np.ndarray, mask: np.ndarray, old_depth: float, new_depth: float
) -> np.ndarray:
    """Change only explicitly assumed marine beds; keep land and supported beds exact."""
    if (
        bed.ndim != 2
        or bed.shape != mask.shape
        or mask.dtype != bool
        or not mask.any()
        or not np.isfinite(bed[mask]).all()
        or not np.isfinite([old_depth, new_depth]).all()
        or min(old_depth, new_depth) <= 0
    ):
        raise ValueError(
            "Finite positive bed depths and a nonempty aligned assumed-bed mask required"
        )
    result = bed.copy()
    result[mask] += old_depth - new_depth
    return result


def terrain_surface(
    sources: dict, profile: dict, baseline: np.ndarray, land: np.ndarray
) -> tuple[np.ndarray, dict]:
    """Average native DeltaDTM land values onto a fixed grid, documenting every gap.

    The verified EGM2008 heights are not vertically transformed. Water/clipped
    pixels are excluded. Missing alternative land retains baseline elevations
    explicitly, with a flagged hybrid result; coverage below 95% is rejected.
    """
    for item in sources.values():
        if pipeline.digest(Path(item["path"])) != item["sha256"]:
            raise ValueError("Alternative terrain source SHA256 changed")
    with (
        rasterio.open(sources["terrain"]["path"]) as src,
        rasterio.open(sources["mask"]["path"]) as mask,
    ):
        reference = deltadtm.vertical_reference(src)
        if src.shape != mask.shape or src.transform != mask.transform:
            raise ValueError("Native terrain/mask grids differ")
        bounds = rasterio.transform.array_bounds(
            profile["height"], profile["width"], profile["transform"]
        )
        geographic = transform_bounds(
            profile["crs"], "EPSG:4326", *bounds, densify_pts=21
        )
        win = from_bounds(*geographic, src.transform).round_offsets().round_lengths()
        values = src.read(1, window=win, masked=True).astype(float).filled(np.nan)
        classes = mask.read(1, window=win)
        values[(classes != 0) | (values >= 30)] = np.nan
        alternative = np.full(baseline.shape, np.nan)
        reproject(
            values,
            alternative,
            src_transform=src.window_transform(win),
            src_crs="EPSG:4326",
            dst_transform=profile["transform"],
            dst_crs=profile["crs"],
            src_nodata=np.nan,
            dst_nodata=np.nan,
            resampling=Resampling.average,
        )
    covered = land & np.isfinite(alternative)
    if not land.any() or covered.sum() / land.sum() < 0.95:
        raise ValueError("Alternative terrain covers less than 95% of fixed model land")
    result = baseline.copy()
    result[covered] = alternative[covered]
    delta = result[covered] - baseline[covered]
    return result, {
        **reference,
        "source_doi": "10.4121/21997565.v4",
        "vertical_reference": "EGM2008",
        "covered_land_cells": int(covered.sum()),
        "baseline_retained_gap_cells": int((land & ~covered).sum()),
        "covered_model_land_fraction": float(covered.sum() / land.sum()),
        "common_land_mean_signed_elevation_change_m": float(delta.mean()),
        "common_land_mean_absolute_elevation_change_m": float(np.abs(delta).mean()),
        "common_land_elevation_change_p05_p50_p95_m": np.percentile(
            delta, [5, 50, 95]
        ).tolist(),
        "qualification": "Product spread on covered model land, not independent accuracy or a confidence interval. Baseline retained at explicitly counted gaps.",
    }


def build(spec: dict) -> Path:
    """Build immutable one-factor cases with explicit controls and source identities."""
    real_pilot.check_sources(spec["parent"])
    c, v = _verified_case(Path(spec["parent_config"]))
    if c.get("sea_level_mode") != "no_added_slr" or v["slr_increment_m"] != 0:
        raise ValueError("Controlled cases require a completed no-added-SLR parent")
    root = Path(spec["work_dir"])
    if root.exists():
        raise FileExistsError(root)
    times, tide, _ = real_pilot.source_tide(spec["parent"])
    raw = pd.read_csv(c["inputs"]["hydrograph"]["path"])
    signal = raw.drop(columns="time").to_numpy(float)
    if len(times) != len(raw) or not np.array_equal(
        signal, np.tile(signal[:, :1], (1, signal.shape[1]))
    ):
        raise ValueError("Expected complete uniform parent forcing")
    _, offset = reference_cases.reference_waveforms(
        tide, signal[:, 0], 1.534, 1.271, spec["parent"]["surge_half_duration_hours"]
    )
    root.mkdir(parents=True)
    configs, identities, checks, details, native_identities = [], {}, {}, {}, {}
    grids = None
    for case in spec["cases"]:
        name, kind = case["name"], case["kind"]
        directory = root / name
        directory.mkdir()
        new = deepcopy(c)
        for key in ("_config_path", "_config_sha256"):
            new.pop(key, None)
        new["work_dir"] = "run"
        new["quality_flags"] = sorted(
            set(
                new.get("quality_flags", [])
                + ["GRID_NOT_CONVERGED", "CONTROLLED_SINGLE_INGREDIENT_EXPERIMENT"]
            )
        )
        changed = "hydrograph" if kind == "level" else "terrain"
        if kind == "level":
            level = float(case["peak_above_reference_msl_m"])
            if not np.isfinite(level) or not 1.534 < level <= 4:
                raise ValueError(
                    "Sensitivity levels must be above 1.534 and at most 4 m"
                )
            water, meta = real_pilot.cosine_design(
                tide, 600, level, spec["parent"]["surge_half_duration_hours"]
            )
            water += offset
            hydro = raw.copy()
            hydro.iloc[:, 1:] = np.tile(water[:, None], (1, signal.shape[1]))
            target = directory / "hydrograph.csv"
            hydro.to_csv(target, index=False, float_format="%.17g")
            new["inputs"]["hydrograph"]["path"] = str(target)
            new["initial_water_level_m"] = float(water[0])
            new["scenario"]["return_period_years"] = None
            new["event"].update(
                kind="water_level_sensitivity",
                return_period_years=None,
                return_level_m=float(water.max()),
                return_level_source=f"CHG-0804 numerical sensitivity peak {level} m above assumed 1995-2014 MSL; no assigned return period, no adopted historical/INCOIS datum conversion. Unchanged model offset {offset} m.",
                shape_description=json.dumps(meta)
                + "; prescribed 36-hour surge support, unscaled tide, no waves or added SLR.",
            )
            new["inputs"]["hydrograph"]["source"] = new["event"]["return_level_source"]
            details[name] = {
                "kind": kind,
                "peak_above_reference_msl_m": level,
                "role": case.get("role", "training"),
            }
        else:
            bed = v["arrays"]["terrain"]
            if kind == "channel_bed":
                if grids is None:
                    _, grids, _ = real_pilot.spatial_inputs(
                        spec["parent"], v["transform"].a
                    )
                mask = (v["arrays"]["marine"] == 1) & ~grids["support"]
                if not np.array_equal(grids["marine"], v["arrays"]["marine"] == 1):
                    raise ValueError(
                        "Native reconstruction differs from parent marine mask"
                    )
                result = channel_bed(
                    bed, mask, spec["parent"]["channel_depth_m"], float(case["depth_m"])
                )
                details[name] = {
                    "kind": kind,
                    "assumed_bed_cells": int(mask.sum()),
                    "depth_m": case["depth_m"],
                    "land_beds_unchanged": bool(
                        np.array_equal(result[~mask], bed[~mask], equal_nan=True)
                    ),
                }
            else:
                result, details[name] = terrain_surface(
                    case["sources"],
                    v["profile"],
                    bed,
                    v["active"] & (v["arrays"]["marine"] == 0),
                )
                details[name]["kind"] = kind
                for key, item in case["sources"].items():
                    native_identities[item["path"]] = item["sha256"]
                if details[name]["baseline_retained_gap_cells"]:
                    new["quality_flags"].append(
                        "ALTERNATIVE_TERRAIN_GAPS_BASELINE_RETAINED"
                    )
                new["quality_flags"].append("ALTERNATIVE_TERRAIN_NOT_LOCALLY_VALIDATED")
            target = directory / "terrain.tif"
            raster_profile = {
                key: v["profile"][key]
                for key in ("width", "height", "transform", "crs")
            }
            real_pilot._raster(target, result, raster_profile, "m")
            new["inputs"]["terrain"]["path"] = str(target)
            new["inputs"]["terrain"]["source"] += "; Controlled change: " + json.dumps(
                details[name]
            )
        path = directory / "config.json"
        pipeline.save_json(path, new)
        loaded = pipeline.load_config(path)
        actual = pipeline.validate(loaded)
        checks[name + "_same_active_support"] = np.array_equal(
            v["active"], actual["active"]
        )
        checks[name + "_same_zero_slr"] = actual["slr_increment_m"] == 0
        checks[name + "_only_declared_input_changes"] = all(
            pipeline.digest(Path(c["inputs"][key]["path"]))
            == pipeline.digest(Path(loaded["inputs"][key]["path"]))
            for key in c["inputs"]
            if key != changed
        )
        if kind != "level":
            checks[name + "_identical_effective_forcing"] = np.array_equal(
                v["hydrograph"].to_numpy(), actual["hydrograph"].to_numpy()
            )
        else:
            checks[name + "_expected_total_peak"] = bool(
                np.isclose(
                    actual["hydrograph"].to_numpy().max(),
                    level + offset,
                    rtol=0,
                    atol=1e-12,
                )
            )
        identities[str(path)] = pipeline._identity(loaded)
        configs.append(str(path))
    if not all(checks.values()):
        raise ValueError(f"Controlled checks failed: {checks}")
    pipeline.save_json(
        root / "experiment.json",
        {
            "change_id": spec["change_id"],
            "specification": spec,
            "configs": configs,
            "spec_sha256": pipeline.digest(Path(spec["_spec_path"])),
            "case_identities": identities,
            "source_identity": pipeline._identity(c),
            "source_config": spec["parent_config"],
            "native_identities": native_identities,
            "details": details,
            "control_checks": checks,
            "scientifically_validated": False,
        },
    )
    return root


def _manifest(spec: dict) -> dict:
    m = json.loads((Path(spec["work_dir"]) / "experiment.json").read_text())
    if m["specification"] != json.loads(json.dumps(spec)) or m[
        "spec_sha256"
    ] != pipeline.digest(Path(spec["_spec_path"])):
        raise ValueError("Controlled specification changed")
    real_pilot.check_sources(spec["parent"])
    c, _ = _verified_case(Path(m["source_config"]))
    if pipeline._identity(c) != m["source_identity"]:
        raise ValueError("Controlled parent changed")
    for path, identity in m["case_identities"].items():
        if pipeline._identity(pipeline.load_config(Path(path))) != identity:
            raise ValueError("Controlled case inputs changed")
    for path, sha in m["native_identities"].items():
        if pipeline.digest(Path(path)) != sha:
            raise ValueError("Native alternative terrain changed")
    if not all(m["control_checks"].values()):
        raise ValueError("Controlled checks did not pass")
    return m


def interpolation_check(
    low: np.ndarray,
    high: np.ndarray,
    observed: np.ndarray,
    weights: np.ndarray,
    threshold: float,
    fraction: float,
) -> dict:
    """Test withheld pixel-depth interpolation using common finite support only."""
    for values in (low, high):
        reference_cases.compare_depths(values, observed, weights, threshold)
    if not np.isfinite(fraction) or not 0 < fraction < 1:
        raise ValueError("Withheld level must be strictly between bracketing levels")
    common = (
        np.isfinite(low) & np.isfinite(high) & np.isfinite(observed) & (weights > 0)
    )
    predicted = low * (1 - fraction) + high * fraction
    obs_wet, pred_wet = (
        common & (observed >= threshold),
        common & (predicted >= threshold),
    )
    wet = common & (obs_wet | pred_wet)
    actual_area = float(weights[obs_wet].sum())
    predicted_area = float(weights[pred_wet].sum())
    scalar_area = float(
        (1 - fraction) * weights[common & (low >= threshold)].sum()
        + fraction * weights[common & (high >= threshold)].sum()
    )
    errors = np.abs(predicted[wet] - observed[wet])
    if errors.size:
        order = np.argsort(errors)
        cumulative = np.cumsum(weights[wet][order]) / weights[wet].sum()
        p90 = float(
            errors[order[min(np.searchsorted(cumulative, 0.9), len(order) - 1)]]
        )
    else:
        p90 = None
    area_error_pct = (
        100 * abs(predicted_area - actual_area) / actual_area if actual_area else None
    )
    return {
        "common_valid_land_m2": float(weights[common].sum()),
        "observed_wet_m2": actual_area,
        "interpolated_depth_wet_m2": predicted_area,
        "scalar_interpolated_wet_m2": scalar_area,
        "scalar_area_error_pct": 100 * abs(scalar_area - actual_area) / actual_area
        if actual_area
        else None,
        "absolute_area_error_pct": area_error_pct,
        "wet_union_p90_absolute_depth_error_m": p90,
        "screen_met": area_error_pct is not None
        and area_error_pct <= 10
        and p90 is not None
        and p90 <= 0.15,
        "qualification": "One withheld level on common valid land; 10% area/0.15m p90 numerical screen only, not a national interpolation validation.",
    }


def report(spec: dict) -> Path:
    """Verify completed outputs and quantify one-factor changes against the parent."""
    manifest = _manifest(spec)
    paths = {
        "parent": manifest["source_config"],
        **{Path(p).parent.name: p for p in manifest["configs"]},
    }
    depths, rows, hashes, checks = {}, [], {}, {}
    profile, weights = None, None
    for name, path in paths.items():
        c, v = _verified_case(Path(path))
        out = Path(c["work_dir"]) / "outputs"
        with rasterio.open(out / "max_depth_m.tif") as d:
            a = d.read(1, masked=True).filled(np.nan)
            if profile is None:
                profile = d.profile
                weights = real_pilot.roi_weights(
                    profile,
                    spec["parent"]["centre_lonlat"],
                    spec["parent"]["reporting_width_m"],
                )
            if any(
                d.profile[k] != profile[k]
                for k in ("crs", "transform", "width", "height")
            ):
                raise ValueError("Controlled output grids differ")
            checks[name + "_cog_and_metre"] = (
                d.units == ("m",)
                and d.tags(ns="IMAGE_STRUCTURE").get("LAYOUT") == "COG"
            )
            checks[name + "_reference_flags"] = (
                "UNRESOLVED_VERTICAL_REFERENCE" in d.tags()["quality_flags"]
                and d.tags()["sea_level_mode"] == "no_added_slr"
            )
        checks[name + "_nonnegative_land_and_excluded_marine"] = bool(
            (a[np.isfinite(a)] >= 0).all()
            and (~np.isfinite(a[v["arrays"]["marine"] == 1])).all()
        )
        threshold = c["depth_threshold_m"]
        with rasterio.open(out / "inundation_extent.tif") as d:
            extent = d.read(1)
            checks[name + "_extent_matches_depth"] = bool(
                (extent[~np.isfinite(a)] == 255).all()
                and np.array_equal(
                    extent[np.isfinite(a)],
                    (a[np.isfinite(a)] >= threshold).astype("uint8"),
                )
            )
        with rasterio.open(out / "depth_validity.tif") as d:
            validity = d.read(1)
            checks[name + "_validity_support"] = np.array_equal(
                np.isfinite(a),
                v["active"] & (v["arrays"]["marine"] == 0) & (validity != 2),
            )
        for key, level in (("blocks", "block"), ("districts", "district")):
            table = pd.read_csv(out / f"{key}.csv", dtype={"admin_id": str}).set_index(
                "admin_id"
            )
            expected = pipeline.administrative_statistics(
                a, v["arrays"]["marine"], v["transform"], v["admins"][key], c, level
            ).set_index("admin_id")
            cols = [
                "valid_land_area_m2",
                "inundated_area_m2",
                "inundated_land_pct",
                "mean_depth_m",
                "p90_depth_m",
            ]
            checks[name + "_" + key + "_statistics"] = bool(
                table.index.equals(expected.index)
                and np.allclose(
                    table[cols], expected[cols], equal_nan=True, rtol=1e-8, atol=1e-5
                )
            )
            checks[name + "_" + key + "_mode_and_return_period"] = bool(
                (table.sea_level_mode == "no_added_slr").all()
                and (table.forcing_kind == c["event"].get("kind", "storm_tide")).all()
                and (
                    table.return_period_years.isna().all()
                    if c["scenario"]["return_period_years"] is None
                    else (
                        table.return_period_years
                        == c["scenario"]["return_period_years"]
                    ).all()
                )
            )
        depths[name] = a
        edge = np.zeros(a.shape, bool)
        edge[[0, -1], :] = True
        edge[:, [0, -1]] = True
        rows.append(
            {
                "case": name,
                "effective_peak_m": float(v["hydrograph"].to_numpy().max()),
                "roi_valid_land_m2": float(weights[np.isfinite(a)].sum()),
                "roi_inundated_m2": float(weights[a >= threshold].sum()),
                "wet_land_domain_edge_cells": int(
                    (edge & np.isfinite(a) & (a >= threshold)).sum()
                ),
            }
        )
        hashes[name] = pipeline._artifacts(
            out,
            [
                "max_depth_m.tif",
                "inundation_extent.tif",
                "depth_validity.tif",
                "blocks.csv",
                "districts.csv",
                "provenance.json",
            ],
        )
    pairs = {
        name: reference_cases.compare_depths(depths["parent"], a, weights, threshold)
        for name, a in depths.items()
        if name != "parent"
    }
    withheld = {}
    if "interpolation" in spec:
        x = spec["interpolation"]
        levels = {
            case["name"]: case["peak_above_reference_msl_m"] for case in spec["cases"]
        }
        fraction = (levels[x["withheld"]] - levels[x["low"]]) / (
            levels[x["high"]] - levels[x["low"]]
        )
        withheld = interpolation_check(
            depths[x["low"]],
            depths[x["high"]],
            depths[x["withheld"]],
            weights,
            threshold,
            fraction,
        )
    if not all(checks.values()):
        raise ValueError(f"Controlled output checks failed: {checks}")
    out = Path(spec["work_dir"]) / "assessment"
    out.mkdir(exist_ok=True)
    pd.DataFrame(rows).to_csv(out / "area_summary.csv", index=False)
    _plot(rows, manifest["details"], out / "sensitivity.png")
    pipeline.save_json(
        out / "comparison.json",
        {
            "change_id": spec["change_id"],
            "control_checks": manifest["control_checks"],
            "output_checks": checks,
            "details": manifest["details"],
            "cases": rows,
            "comparisons": pairs,
            "withheld_interpolation": withheld,
            "output_hashes": hashes,
            "scientifically_validated": False,
            "qualification": "One-factor sensitivity on fixed geometry; no new probability assignment or resolution of original scientific gates.",
        },
    )
    return out


def _plot(rows: list[dict], details: dict, path: Path) -> None:
    """Write a standalone sensitivity figure; plotted totals retain support caveats."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(8, 4.5), constrained_layout=True)
    if all(item["kind"] == "level" for item in details.values()):
        ordered = sorted(rows, key=lambda row: row["effective_peak_m"])
        training = [
            r for r in ordered if details.get(r["case"], {}).get("role") != "withheld"
        ]
        ax.plot(
            [r["effective_peak_m"] for r in training],
            [r["roi_inundated_m2"] / 1e6 for r in training],
            "o-",
            label="Executed training levels",
        )
        held = [
            r for r in ordered if details.get(r["case"], {}).get("role") == "withheld"
        ]
        ax.scatter(
            [r["effective_peak_m"] for r in held],
            [r["roi_inundated_m2"] / 1e6 for r in held],
            marker="x",
            s=90,
            color="#c44e52",
            label="Executed withheld level",
            zorder=4,
        )
        ax.set_xlabel("Effective peak in assumed model datum (m)")
        ax.legend()
    else:
        ax.bar(
            [r["case"].replace("_", " ") for r in rows],
            [r["roi_inundated_m2"] / 1e6 for r in rows],
            color="#2c7f8a",
        )
    ax.set_ylabel("Inundated land at depth >=0.10 m (km²)")
    ax.set_title(
        "Paradip: conditional model sensitivity, no added SLR\n15 × 15 km reporting square; valid depth support varies",
        fontsize=11,
    )
    ax.grid(axis="y", alpha=0.2)
    ax.set_ylim(bottom=0)
    fig.savefig(path, dpi=180)
    plt.close(fig)


def main() -> None:
    """Expose immutable build, solver execution, assessment and evidence retention."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["check", "build", "run", "report", "retain"])
    parser.add_argument("--spec", required=True, type=Path)
    parser.add_argument("--destination", type=Path)
    args = parser.parse_args()
    spec = read_spec(args.spec)
    if args.stage == "build":
        print(build(spec))
    elif args.stage == "check":
        real_pilot.check_sources(spec["parent"])
        _verified_case(Path(spec["parent_config"]))
        print("Completed parent and native sources verified")
    elif args.stage == "run":
        _manifest(spec)
        real_pilot.execute({**spec["parent"], "work_dir": spec["work_dir"]})
    elif args.stage == "report":
        print(report(spec))
    else:
        if args.destination is None:
            parser.error("retain requires --destination (new directory)")
        assessment = report(spec)
        if args.destination.exists():
            raise FileExistsError(args.destination)
        shutil.copytree(assessment, args.destination)
        shutil.copy2(
            Path(spec["work_dir"]) / "experiment.json",
            args.destination / "experiment.json",
        )
        for path in _manifest(spec)["configs"]:
            source = Path(path).parent
            target = args.destination / source.name
            target.mkdir()
            shutil.copy2(source / "config.json", target / "config.json")
            for filename in ("prepared.json", "executed.json", "solver.log"):
                shutil.copy2(source / "run" / filename, target / filename)
            shutil.copytree(source / "run/outputs", target / "outputs")


if __name__ == "__main__":
    main()
