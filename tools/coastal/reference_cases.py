"""Run matched coastal reference cases without rebuilding spatial inputs.

These exploratory cases isolate added SLR and forcing choices. They do not
resolve vertical references, validate terrain or change the failed grid gate.
"""

from __future__ import annotations

import argparse
from copy import deepcopy
import json
from pathlib import Path
import shutil

import numpy as np
import pandas as pd
import rasterio
import yaml

from tools.coastal import pipeline, real_pilot
from tools.coastal.grid_diagnostics import _verified_case, land_change_accounting


def read_spec(path: Path) -> dict:
    """Load paths for a fixed three-case comparison with a completed parent."""
    path = path.resolve()
    spec = yaml.safe_load(path.read_text())
    for key in ("parent_spec", "work_dir"):
        spec[key] = str((path.parent / spec[key]).resolve())
    if spec["parent_case"] != "baseline":
        raise ValueError("Matched reference package requires the baseline parent")
    spec["_spec_path"] = str(path)
    spec["parent"] = real_pilot.read_spec(Path(spec["parent_spec"]))
    return spec


def reference_waveforms(
    tide: np.ndarray,
    baseline: np.ndarray,
    return_level: float,
    rp1_level: float,
    half_duration_hours: float,
) -> tuple[dict[str, np.ndarray], float]:
    """Return raw reference waveforms and the unchanged constant datum offset.

    Complete ten-minute samples are required. Tide is copied, never rescaled;
    RP1 is a total storm-tide peak, not an extra surge added to high tide.
    """
    tide, baseline = np.asarray(tide, float), np.asarray(baseline, float)
    if tide.shape != baseline.shape:
        raise ValueError("Tide and baseline must have identical shapes")
    design, _ = real_pilot.cosine_design(tide, 600, return_level, half_duration_hours)
    if not np.isfinite(baseline).all():
        raise ValueError("Baseline contains nonfinite forcing")
    offsets = baseline - design
    if not np.allclose(offsets, offsets[0], rtol=0, atol=1e-10):
        raise ValueError(
            "Parent waveform differs from the declared tide/design construction"
        )
    offset = float(offsets[0])
    rp1, _ = real_pilot.cosine_design(tide, 600, rp1_level, half_duration_hours)
    return {
        "rp100_no_slr": baseline.copy(),
        "tide_only_no_slr": tide + offset,
        "rp1_no_slr": rp1 + offset,
    }, offset


def build(spec: dict) -> Path:
    """Clone verified baseline geometry and write three immutable reference cases."""
    parent = spec["parent"]
    real_pilot.check_sources(parent)
    source = Path(parent["work_dir"]) / spec["parent_case"] / "config.json"
    c, v = _verified_case(source)
    if (
        c.get("sea_level_mode", "projected") != "projected"
        or c["references"]["event_slr_reference_year"] != "1995-2014"
        or c["scenario"]["return_period_years"] != 100
    ):
        raise ValueError("Parent must be projected RP100 relative to 1995-2014")
    times, tide, tide_metadata = real_pilot.source_tide(parent)
    raw = pd.read_csv(c["inputs"]["hydrograph"]["path"])
    signal = raw.drop(columns="time").to_numpy(float)
    clock = pd.DatetimeIndex(pd.to_datetime(raw.time, utc=True))
    if (
        len(times) != len(clock)
        or not (np.diff(clock.asi8) == 600 * 10**9).all()
        or not np.array_equal(signal, np.tile(signal[:, :1], (1, signal.shape[1])))
    ):
        raise ValueError("Parent must have complete, uniform ten-minute forcing")
    levels = pd.read_csv(parent["sources"]["return_levels"]["path"])
    selected = levels[levels.coast_rp_index == parent["station_id"]]
    if len(selected) != 1 or not np.allclose(
        selected[["lon", "lat"]].iloc[0], parent["station_lonlat"], rtol=0, atol=1e-8
    ):
        raise ValueError("Return-level station identity/coordinates differ")
    rp100, rp1 = float(selected["100"].iloc[0]), float(selected["1"].iloc[0])
    waveforms, offset = reference_waveforms(
        tide, signal[:, 0], rp100, rp1, parent["surge_half_duration_hours"]
    )
    root = Path(spec["work_dir"])
    if root.exists():
        raise FileExistsError(f"Choose a new work_dir: {root}")
    root.mkdir(parents=True)
    configs, checks = [], {}
    for name, water in waveforms.items():
        directory = root / name
        directory.mkdir()
        config = deepcopy(c)
        for key in ("_config_path", "_config_sha256"):
            config.pop(key, None)
        config.update(work_dir="run", sea_level_mode="no_added_slr")
        config["quality_flags"] = sorted(
            set(
                config.get("quality_flags", [])
                + [
                    "GRID_NOT_CONVERGED",
                    "MATCHED_REFERENCE_EXPERIMENT",
                ]
            )
        )
        period = (
            None if name == "tide_only_no_slr" else 1 if name == "rp1_no_slr" else 100
        )
        config["scenario"]["return_period_years"] = period
        event = config["event"]
        event.update(
            kind="tide_only" if period is None else "storm_tide",
            return_period_years=period,
            return_level_m=float(water.max()),
            return_level_source=(
                "Tide-dominated reference waveform; no assigned return period. "
                if period is None
                else f"COAST-RP HGRAPHER revision {parent['coast_rp_revision']}, "
                f"station {parent['station_id']}, RP{period} total level "
                f"{rp1 if period == 1 else rp100} m above SLR-free MSL. "
            )
            + f"Unchanged assumed model-reference offset {offset} m; no added SLR.",
            shape_source=(
                "Same complete CDS total minus interpolated surge minus annual mean "
                "as parent; tide unscaled. "
                + (
                    "No prescribed surge."
                    if period is None
                    else "Same 36-hour compact cosine surge support; peak scaled to total return level."
                )
            ),
            shape_description=(
                "Matched CHG-0803 reference, 1995-2014 MSL, arbitrary simulation clock; "
                "modern geometry retained. Tide-dominated estimate is not a validated "
                "astronomical tide model. No rainfall, rivers or waves."
            ),
        )
        if period is None:
            config["quality_flags"] = [
                f for f in config["quality_flags"] if f != "PRESCRIBED_SURGE_SHAPE"
            ]
        hydro = raw.copy()
        hydro.iloc[:, 1:] = np.tile(water[:, None], (1, signal.shape[1]))
        target = directory / "hydrograph.csv"
        hydro.to_csv(target, index=False, float_format="%.17g")
        config["inputs"]["hydrograph"] = {
            **config["inputs"]["hydrograph"],
            "path": str(target),
            "source": event["return_level_source"] + " " + event["shape_source"],
        }
        config["initial_water_level_m"] = float(water[0])
        config_path = directory / "config.json"
        pipeline.save_json(config_path, config)
        loaded = pipeline.load_config(config_path)
        validated = pipeline.validate(loaded)
        checks[name + "_zero_added_slr"] = validated["slr_increment_m"] == 0
        checks[name + "_unchanged_active_support"] = np.array_equal(
            v["active"], validated["active"]
        )
        checks[name + "_same_static_input_hashes"] = all(
            pipeline.digest(Path(loaded["inputs"][key]["path"]))
            == pipeline.digest(Path(c["inputs"][key]["path"]))
            for key in c["inputs"]
            if key != "hydrograph"
        )
        checks[name + "_expected_effective_waveform"] = np.allclose(
            validated["hydrograph"].to_numpy(),
            np.tile(water[:, None], (1, signal.shape[1])),
            rtol=0,
            atol=1e-12,
        )
        pipeline.save_json(
            directory / "input_receipt.json",
            {
                "case": name,
                "return_period_years": period,
                "sea_level_mode": "no_added_slr",
                "slr_increment_m": 0,
                "effective_model_design_peak_m": float(water.max()),
                "reference_offset_m": offset,
                "identity": pipeline._identity(loaded),
            },
        )
        configs.append(str(config_path))
    if not all(checks.values()):
        raise ValueError(f"Reference invariants failed: {checks}")
    pipeline.save_json(
        root / "experiment.json",
        {
            "change_id": "CHG-0803",
            "specification": spec,
            "spec_sha256": pipeline.digest(Path(spec["_spec_path"])),
            "source_config": str(source),
            "source_identity": pipeline._identity(c),
            "source_provenance_sha256": pipeline.digest(
                Path(c["work_dir"]) / "outputs/provenance.json"
            ),
            "configs": configs,
            "case_identities": {
                p: pipeline._identity(pipeline.load_config(Path(p))) for p in configs
            },
            "control_checks": checks,
            "tide_decomposition": tide_metadata,
            "scientifically_validated": False,
        },
    )
    return root


def _manifest(spec: dict) -> dict:
    manifest = json.loads((Path(spec["work_dir"]) / "experiment.json").read_text())
    if manifest["specification"] != json.loads(json.dumps(spec)) or manifest[
        "spec_sha256"
    ] != pipeline.digest(Path(spec["_spec_path"])):
        raise ValueError("Reference specification changed since build")
    real_pilot.check_sources(spec["parent"])
    source, _ = _verified_case(Path(manifest["source_config"]))
    if manifest["source_identity"] != pipeline._identity(source) or manifest[
        "source_provenance_sha256"
    ] != pipeline.digest(Path(source["work_dir"]) / "outputs/provenance.json"):
        raise ValueError("Parent case changed since build")
    for path, identity in manifest["case_identities"].items():
        if identity != pipeline._identity(pipeline.load_config(Path(path))):
            raise ValueError("Reference case changed since build")
    if not all(manifest["control_checks"].values()):
        raise ValueError("Reference invariants did not pass")
    return manifest


def execute(spec: dict) -> None:
    """Verify frozen identities and resume preparation, solver and COG export."""
    _manifest(spec)
    real_pilot.execute({**spec["parent"], "work_dir": spec["work_dir"]})


def compare_depths(
    before: np.ndarray,
    after: np.ndarray,
    weights: np.ndarray,
    threshold: float,
) -> dict:
    """Compare wet area and signed depth changes on common valid land only."""
    result = land_change_accounting(before, after, weights, threshold)
    common = np.isfinite(before) & np.isfinite(after) & (weights > 0)
    wet_common = common & ((before >= threshold) | (after >= threshold))
    delta = after - before
    result["common_land_mean_depth_change_m"] = (
        float(np.average(delta[common], weights=weights[common]))
        if common.any()
        else None
    )
    result["common_wet_land_mean_depth_change_m"] = (
        float(np.average(delta[wet_common], weights=weights[wet_common]))
        if wet_common.any()
        else None
    )
    result["common_land_max_depth_change_m"] = (
        float(delta[common].max()) if common.any() else None
    )
    result["common_land_min_depth_change_m"] = (
        float(delta[common].min()) if common.any() else None
    )
    return result


def report(spec: dict) -> Path:
    """Verify completed outputs and report matched common-support comparisons."""
    manifest = _manifest(spec)
    paths = {
        "rp100_plus_slr": manifest["source_config"],
        **{Path(p).parent.name: p for p in manifest["configs"]},
    }
    depths, rows, checks, output_hashes = {}, [], {}, {}
    profile, threshold, weights = None, None, None
    for name, path in paths.items():
        c, v = _verified_case(Path(path))
        output = Path(c["work_dir"]) / "outputs"
        with rasterio.open(output / "max_depth_m.tif") as d:
            a = d.read(1, masked=True).filled(np.nan)
            if profile is None:
                profile = d.profile
                threshold = c["depth_threshold_m"]
                weights = real_pilot.roi_weights(
                    profile,
                    spec["parent"]["centre_lonlat"],
                    spec["parent"]["reporting_width_m"],
                )
            if any(
                d.profile[k] != profile[k]
                for k in ("crs", "transform", "width", "height")
            ):
                raise ValueError("Reference output grids differ")
            checks[name + "_metre_cog"] = (
                d.units == ("m",)
                and d.tags(ns="IMAGE_STRUCTURE").get("LAYOUT") == "COG"
            )
            checks[name + "_unresolved_reference_flag"] = (
                "UNRESOLVED_VERTICAL_REFERENCE" in d.tags()["quality_flags"]
            )
            if name != "rp100_plus_slr":
                checks[name + "_reference_tags"] = (
                    d.tags()["sea_level_mode"] == "no_added_slr"
                    and float(d.tags()["slr_increment_m"]) == 0
                    and "GRID_NOT_CONVERGED" in d.tags()["quality_flags"]
                    and d.tags()["forcing_kind"] == c["event"]["kind"]
                )
        if c["depth_threshold_m"] != threshold:
            raise ValueError("Reference thresholds differ")
        checks[name + "_nonnegative_depths"] = bool((a[np.isfinite(a)] >= 0).all())
        checks[name + "_marine_excluded"] = bool(
            (~np.isfinite(a[v["arrays"]["marine"] == 1])).all()
        )
        with rasterio.open(output / "inundation_extent.tif") as d:
            extent = d.read(1)
            checks[name + "_extent_threshold_and_nodata"] = bool(
                (extent[~np.isfinite(a)] == 255).all()
                and np.array_equal(
                    extent[np.isfinite(a)],
                    (a[np.isfinite(a)] >= threshold).astype("uint8"),
                )
            )
        for key in ("blocks", "districts"):
            frame = pd.read_csv(
                output / f"{key}.csv", dtype={"admin_id": str}
            ).set_index("admin_id")
            expected = pipeline.administrative_statistics(
                a,
                v["arrays"]["marine"],
                v["transform"],
                v["admins"][key],
                c,
                "block" if key == "blocks" else "district",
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
            checks[name + "_" + key + "_area_reconciled"] = bool(
                frame.index.equals(expected.index)
                and np.allclose(
                    frame[columns],
                    expected[columns],
                    equal_nan=True,
                    rtol=1e-8,
                    atol=1e-5,
                )
            )
            if name != "rp100_plus_slr":
                period = c["scenario"]["return_period_years"]
                checks[name + "_" + key + "_reference_labels"] = bool(
                    (frame.sea_level_mode == "no_added_slr").all()
                    and (frame.forcing_kind == c["event"]["kind"]).all()
                    and (
                        frame.return_period_years.isna().all()
                        if period is None
                        else (frame.return_period_years == period).all()
                    )
                )
        wet = np.isfinite(a) & (a >= threshold)
        rows.append(
            {
                "case": name,
                "sea_level_mode": c.get("sea_level_mode", "projected"),
                "forcing_kind": c["event"].get("kind", "storm_tide"),
                "return_period_years": c["scenario"]["return_period_years"],
                "slr_increment_m": v["slr_increment_m"],
                "effective_peak_m": float(v["hydrograph"].to_numpy().max()),
                "roi_valid_land_m2": float(weights[np.isfinite(a)].sum()),
                "roi_inundated_m2": float(weights[wet].sum()),
            }
        )
        depths[name] = a
        output_hashes[name] = pipeline._artifacts(
            output,
            [
                "max_depth_m.tif",
                "inundation_extent.tif",
                "depth_validity.tif",
                "blocks.csv",
                "districts.csv",
                "provenance.json",
            ],
        )
    comparisons = {}
    for before, after in (
        ("rp100_no_slr", "rp100_plus_slr"),
        ("tide_only_no_slr", "rp100_no_slr"),
        ("rp1_no_slr", "rp100_no_slr"),
    ):
        pair = compare_depths(depths[before], depths[after], weights, threshold)
        comparisons[before + "_to_" + after] = pair
        checks[before + "_to_" + after + "_accounting_identity"] = (
            abs(pair["accounting_residual_m2"]) < 1e-6
        )
    if not all(checks.values()):
        raise ValueError(f"Reference output checks failed: {checks}")
    out = Path(spec["work_dir"]) / "assessment"
    out.mkdir(exist_ok=True)
    pd.DataFrame(rows).to_csv(out / "area_summary.csv", index=False)
    pipeline.save_json(
        out / "reference_comparison.json",
        {
            "change_id": "CHG-0803",
            "control_checks": manifest["control_checks"],
            "output_checks": checks,
            "cases": rows,
            "comparisons": comparisons,
            "output_hashes": output_hashes,
            "depth_threshold_m": threshold,
            "reporting_area_m2": float(weights.sum()),
            "scientifically_validated": False,
            "qualification": "Matched modern-geometry reference experiments, not historical hindcasts. No-added-SLR means 1995-2014 reference, not present-day. Failed native-grid convergence, assumed channels and unresolved datum retained. Support loss/gain is reported separately from common-land flood changes.",
        },
    )
    return out


def retain(spec: dict, destination: Path) -> None:
    """Copy compact verified outputs/receipts/logs to a new evidence directory."""
    assessment = report(spec)
    if destination.exists():
        raise FileExistsError(destination)
    destination.mkdir(parents=True)
    for filename in ("reference_comparison.json", "area_summary.csv"):
        shutil.copy2(assessment / filename, destination / filename)
    shutil.copy2(
        Path(spec["work_dir"]) / "experiment.json", destination / "experiment.json"
    )
    for path in _manifest(spec)["configs"]:
        source = Path(path).parent
        target = destination / source.name
        target.mkdir()
        for filename in ("config.json", "input_receipt.json"):
            shutil.copy2(source / filename, target / filename)
        for filename in ("prepared.json", "executed.json", "solver.log"):
            shutil.copy2(source / "run" / filename, target / filename)
        shutil.copytree(source / "run/outputs", target / "outputs")


def main() -> None:
    """Expose explicit read-only check, build, run, report and retention stages."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["check", "build", "run", "report", "retain"])
    parser.add_argument("--spec", required=True, type=Path)
    parser.add_argument("--destination", type=Path)
    args = parser.parse_args()
    spec = read_spec(args.spec)
    if args.stage == "check":
        real_pilot.check_sources(spec["parent"])
        _verified_case(
            Path(spec["parent"]["work_dir"]) / spec["parent_case"] / "config.json"
        )
        print("Native sources and completed baseline verified")
    elif args.stage == "build":
        print(build(spec))
    elif args.stage == "run":
        execute(spec)
    elif args.stage == "report":
        print(report(spec))
    elif args.destination is None:
        parser.error("retain requires --destination (new directory)")
    else:
        retain(spec, args.destination)


if __name__ == "__main__":
    main()
