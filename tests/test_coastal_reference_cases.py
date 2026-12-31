"""Contracts for matched no-added-SLR, tide-only and RP1 comparisons."""
# ruff: noqa: E402 -- optional dependency guards precede imports.

from copy import deepcopy
import json
from pathlib import Path

import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pytest.importorskip("hydromt_sfincs")

from tools.coastal import pipeline, real_pilot, reference_cases as reference
from tools.coastal.synthetic import create_case


def test_report_reconciles_partial_admin_support_and_reference_labels(
    tmp_path, monkeypatch
):
    import rasterio
    from pyproj import Transformer

    source_path = create_case(tmp_path / "baseline", "0" * 64)
    source = pipeline.load_config(source_path)
    configs = {}
    paths = []
    for name, period in (
        ("rp100_plus_slr", 100),
        ("rp100_no_slr", 100),
        ("tide_only_no_slr", None),
        ("rp1_no_slr", 1),
    ):
        config = deepcopy(source)
        config["work_dir"] = str(tmp_path / name / "run")
        if name != "rp100_plus_slr":
            config.update(
                sea_level_mode="no_added_slr",
                experiment_purpose="reference_sensitivity",
            )
            config["references"]["event_slr_reference_year"] = "1995-2014"
            config["quality_flags"] = ["GRID_NOT_CONVERGED"]
        config["event"].update(
            kind="tide_only" if period is None else "storm_tide",
            return_period_years=period,
        )
        config["scenario"]["return_period_years"] = period
        values = pipeline.validate(config)
        # Deliberately score a partial admin footprint: raster totals differ.
        for key in ("blocks", "districts"):
            values["admins"][key] = values["admins"][key].copy()
            values["admins"][key].geometry = values["admins"][
                key
            ].geometry.intersection(values["admins"]["blocks"].geometry.iloc[0])
            values["admins"][key] = values["admins"][key][
                ~values["admins"][key].geometry.is_empty
            ]
        depth = np.where(
            values["active"] & (values["arrays"]["marine"] == 0), 0.2, np.nan
        )
        output = Path(config["work_dir"]) / "outputs"
        output.mkdir(parents=True)
        profile = values["profile"]
        tags = {
            "quality_flags": "UNRESOLVED_VERTICAL_REFERENCE;GRID_NOT_CONVERGED",
            "sea_level_mode": config.get("sea_level_mode", "projected"),
            "forcing_kind": config["event"]["kind"],
            "slr_increment_m": str(values["slr_increment_m"]),
        }
        pipeline.write_cog(
            output / "max_depth_m.tif",
            np.where(np.isfinite(depth), depth, -9999).astype("float32"),
            profile,
            -9999,
            "m",
            tags,
        )
        with rasterio.open(output / "max_depth_m.tif") as d:
            depth = d.read(1, masked=True).filled(np.nan)
        pipeline.write_cog(
            output / "inundation_extent.tif",
            np.where(np.isfinite(depth), 1, 255).astype("uint8"),
            profile,
            255,
            "1",
            tags,
        )
        pipeline.write_cog(
            output / "depth_validity.tif",
            np.where(np.isfinite(depth), 1, 0).astype("uint8"),
            profile,
            255,
            "1",
            tags,
        )
        for key in ("blocks", "districts"):
            frame = pipeline.administrative_statistics(
                depth,
                values["arrays"]["marine"],
                values["transform"],
                values["admins"][key],
                config,
                "block" if key == "blocks" else "district",
            )
            frame.to_csv(output / f"{key}.csv", index=False)
            assert frame.inundated_area_m2.sum() < np.isfinite(depth).sum() * 10000
        (output / "provenance.json").write_text("{}")
        path = str(tmp_path / name / "config.json")
        configs[path] = (config, values)
        if name != "rp100_plus_slr":
            paths.append(path)
    manifest = {
        "source_config": str(tmp_path / "rp100_plus_slr/config.json"),
        "configs": paths,
        "control_checks": {"frozen": True},
    }
    monkeypatch.setattr(reference, "_manifest", lambda s: manifest)
    monkeypatch.setattr(reference, "_verified_case", lambda p: configs[str(p)])
    centre = Transformer.from_crs(32645, 4326, always_xy=True).transform(
        431000, 2250600
    )
    spec = {
        "work_dir": str(tmp_path / "assessment_root"),
        "parent": {"centre_lonlat": centre, "reporting_width_m": 1000},
    }
    Path(spec["work_dir"]).mkdir()
    result_path = reference.report(spec)
    result = json.loads((result_path / "reference_comparison.json").read_text())
    assert all(result["output_checks"].values())
    assert (
        result["comparisons"]["rp100_no_slr_to_rp100_plus_slr"]["wet_area_change_m2"]
        == 0
    )
    table = Path(configs[paths[-1]][0]["work_dir"]) / "outputs/blocks.csv"
    frame = pd.read_csv(table)
    frame["sea_level_mode"] = "projected"
    frame.to_csv(table, index=False)
    with pytest.raises(ValueError, match="output checks failed"):
        reference.report(spec)


@pytest.fixture
def case(tmp_path):
    return pipeline.load_config(create_case(tmp_path / "source", "0" * 64))


def test_zero_added_slr_preserves_raw_levels_and_still_validates_ar6(case):
    case["references"]["event_slr_reference_year"] = "1995-2014"
    case["experiment_purpose"] = "reference_sensitivity"
    projected = pipeline.validate(case)
    assert projected["slr_increment_m"] == pytest.approx(0.3)
    case["sea_level_mode"] = "no_added_slr"
    reference_values = pipeline.validate(case)
    assert reference_values["slr_increment_m"] == 0
    np.testing.assert_allclose(
        projected["hydrograph"].to_numpy() - reference_values["hydrograph"].to_numpy(),
        0.3,
        rtol=0,
        atol=1e-14,
    )
    assert "NO_ADDED_SLR_1995_2014_REFERENCE" in pipeline.quality_flags(case)
    case["scenario"]["year"] = 2030
    assert pipeline.validate(case)["slr_increment_m"] == 0
    case["scenario"]["year"] = 2060
    with pytest.raises(ValueError, match="Supported scenarios"):
        pipeline.validate(case)


@pytest.mark.parametrize(
    "key,value",
    [
        ("sea_level_mode", "present_day"),
        ("experiment_purpose", "pilot"),
        ("reference", 2020),
    ],
)
def test_reference_mode_cannot_silently_change_baseline(case, key, value):
    case.update(
        sea_level_mode="no_added_slr", experiment_purpose="reference_sensitivity"
    )
    case["references"]["event_slr_reference_year"] = "1995-2014"
    if key == "reference":
        case["references"]["event_slr_reference_year"] = value
    else:
        case[key] = value
    with pytest.raises(ValueError, match="sea_level_mode|No-added-SLR"):
        pipeline.validate(case)


def test_tide_only_has_no_return_period_in_admin_rows(case):
    case.update(
        sea_level_mode="no_added_slr", experiment_purpose="reference_sensitivity"
    )
    case["references"]["event_slr_reference_year"] = "1995-2014"
    case["event"].update(kind="tide_only", return_period_years=None)
    case["scenario"]["return_period_years"] = None
    v = pipeline.validate(case)
    frame = pipeline.administrative_statistics(
        np.where(v["active"] & (v["arrays"]["marine"] == 0), 0, np.nan),
        v["arrays"]["marine"],
        v["transform"],
        v["admins"]["blocks"],
        case,
        "block",
    )
    assert frame.return_period_years.isna().all()
    assert (frame.forcing_kind == "tide_only").all()
    assert (frame.sea_level_mode == "no_added_slr").all()
    assert frame.quality_flags.str.contains("NO_RETURN_PERIOD").all()
    for section in ("event", "scenario"):
        invalid = deepcopy(case)
        invalid[section]["return_period_years"] = 1
        with pytest.raises(ValueError, match="null return periods"):
            pipeline.validate(invalid)
    case["sea_level_mode"] = "projected"
    with pytest.raises(ValueError, match="no_added_slr"):
        pipeline.validate(case)


@pytest.mark.parametrize("bad", ["unknown", "surge_only", None])
def test_unknown_forcing_kind_fails(case, bad):
    case["event"]["kind"] = bad
    with pytest.raises(ValueError, match="event kind"):
        pipeline.validate(case)


def test_reference_waveforms_keep_tide_offset_and_total_rp1_peak():
    tide = 0.8 * np.sin(np.arange(721) * 600 * 2 * np.pi / (12.4 * 3600))
    baseline, _ = real_pilot.cosine_design(tide, 600, 1.534, 18)
    baseline += 0.65
    waves, offset = reference.reference_waveforms(tide, baseline, 1.534, 1.271, 18)
    assert offset == pytest.approx(0.65)
    np.testing.assert_array_equal(waves["rp100_no_slr"], baseline)
    np.testing.assert_allclose(waves["tide_only_no_slr"] - offset, tide, atol=1e-15)
    assert waves["rp1_no_slr"].max() == pytest.approx(1.271 + offset)
    assert waves["rp100_no_slr"].max() - waves["rp1_no_slr"].max() == pytest.approx(
        0.263
    )
    np.testing.assert_allclose(waves["rp1_no_slr"][:30], tide[:30] + offset)


@pytest.mark.parametrize(
    "tide,baseline,rp100,rp1",
    [
        ([], [], 1.534, 1.271),
        ([np.nan] * 721, [0] * 721, 1.534, 1.271),
        ([0], [0], 1.534, 1.271),
        ([0] * 721, [np.nan] * 721, 1.534, 1.271),
        ([0] * 721, [0] * 720, 1.534, 1.271),
        ([0] * 721, [0] * 721, np.inf, 1.271),
        ([0] * 721, [0] * 721, 1.534, np.nan),
    ],
)
def test_invalid_reference_waveforms_rejected(tide, baseline, rp100, rp1):
    with pytest.raises(ValueError):
        reference.reference_waveforms(tide, baseline, rp100, rp1, 18)


def test_shifted_or_mismatched_parent_design_is_rejected():
    tide = np.zeros(721)
    baseline, _ = real_pilot.cosine_design(tide, 600, 1.534, 18)
    baseline[500] += 0.001
    with pytest.raises(ValueError, match="Parent waveform differs"):
        reference.reference_waveforms(tide, baseline, 1.534, 1.271, 18)


def test_comparison_distinguishes_added_flooding_from_missing_support():
    before = np.array([[0.05, 0.2, np.nan, 0.4]])
    after = np.array([[0.15, 0.1, 0.3, np.nan]])
    weights = np.array([[1.0, 2.0, 3.0, 4.0]])
    result = reference.compare_depths(before, after, weights, 0.1)
    assert result["common_became_wet_m2"] == 1
    assert result["common_became_dry_m2"] == 0  # exactly 0.10 remains flooded
    assert result["lost_support_before_wet_m2"] == 4
    assert result["gained_support_after_wet_m2"] == 3
    assert result["common_land_mean_depth_change_m"] == pytest.approx(-0.1 / 3)
    assert result["accounting_residual_m2"] == 0


def test_empty_nan_single_extreme_comparison_support():
    with pytest.raises(ValueError):
        reference.compare_depths(np.array([[]]), np.array([[]]), np.array([[]]), 0.1)
    result = reference.compare_depths(
        np.array([[np.nan]]), np.array([[np.nan]]), np.array([[1.0]]), 0.1
    )
    assert result["common_land_mean_depth_change_m"] is None
    assert result["common_wet_land_mean_depth_change_m"] is None
    result = reference.compare_depths(
        np.array([[0.0]]), np.array([[1e6]]), np.array([[0.25]]), 0.1
    )
    assert result["common_land_mean_depth_change_m"] == 1e6
    assert result["common_became_wet_m2"] == 0.25


def test_build_freezes_geometry_and_resume_rejects_mutations(
    case, tmp_path, monkeypatch
):
    source_path = Path(case["_config_path"])
    tide = np.sin(np.arange(721) * 600 * 2 * np.pi / (12.4 * 3600)) * 0.8
    water, _ = real_pilot.cosine_design(tide, 600, 1.534, 18)
    water += 0.65
    times = pd.date_range("2020-01-01", periods=721, freq="600s", tz="UTC")
    ids = pd.read_csv(case["inputs"]["hydrograph"]["path"]).columns[1:]
    hydro = pd.DataFrame(
        {"time": times.strftime("%Y-%m-%dT%H:%M:%SZ"), **{i: water for i in ids}}
    )
    hydro.to_csv(case["inputs"]["hydrograph"]["path"], index=False)
    case["references"]["event_slr_reference_year"] = "1995-2014"
    case["event"].update(
        stop=times[-1].isoformat(),
        duration_seconds=432000,
        return_level_m=float(water.max()),
    )
    case.update(
        initial_water_level_m=float(water[0]),
        maximum_forcing_gap_seconds=600,
        experiment_purpose="reference_sensitivity",
    )
    for key in ("_config_path", "_config_sha256"):
        case.pop(key)
    pipeline.save_json(source_path, case)
    loaded = pipeline.load_config(source_path)
    output = Path(loaded["work_dir"]) / "outputs"
    output.mkdir(parents=True)
    (output / "provenance.json").write_text("{}")
    spec_path = tmp_path / "spec.yml"
    spec_path.write_text("change_id: CHG-0803\n")
    levels = tmp_path / "levels.csv"
    levels.write_text("coast_rp_index,lon,lat,1,100\n1,86.7,20.3,1.271,1.534\n")
    parent = {
        "work_dir": str(source_path.parent.parent),
        "station_id": 1,
        "station_lonlat": [86.7, 20.3],
        "surge_half_duration_hours": 18,
        "coast_rp_revision": "test",
        "mapping": {10: 0.12},
        "sources": {
            "return_levels": {"path": str(levels), "sha256": pipeline.digest(levels)}
        },
    }
    spec = {
        "parent": parent,
        "parent_case": "source",
        "work_dir": str(tmp_path / "comparison"),
        "_spec_path": str(spec_path),
    }
    monkeypatch.setattr(
        reference,
        "_verified_case",
        lambda p: (pipeline.load_config(p), pipeline.validate(pipeline.load_config(p))),
    )
    monkeypatch.setattr(real_pilot, "source_tide", lambda p: (times, tide, {}))
    reference.build(spec)
    manifest = reference._manifest(spec)
    assert all(manifest["control_checks"].values())
    configs = [pipeline.load_config(Path(p)) for p in manifest["configs"]]
    for c in configs:
        assert pipeline.validate(c)["slr_increment_m"] == 0
        assert c["inputs"]["terrain"]["path"] == loaded["inputs"]["terrain"]["path"]
        assert "GRID_NOT_CONVERGED" in pipeline.quality_flags(c)
    assert configs[1]["event"]["return_period_years"] is None
    assert configs[2]["event"]["return_period_years"] == 1
    with pytest.raises(FileExistsError):
        reference.build(spec)
    with pytest.raises(ValueError, match="specification changed"):
        reference._manifest({**spec, "extra": "mutation"})
    path = Path(manifest["configs"][0])
    original = path.read_text()
    changed = json.loads(original)
    changed["initial_water_level_m"] += 0.01
    pipeline.save_json(path, changed)
    with pytest.raises(ValueError, match="Reference case changed"):
        reference._manifest(spec)
    path.write_text(original)
    levels.write_text(levels.read_text() + "2,86.7,20.3,1.3,1.6\n")
    with pytest.raises(ValueError, match="changed source SHA256"):
        reference._manifest(spec)
