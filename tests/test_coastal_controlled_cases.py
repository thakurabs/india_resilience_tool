"""Scientific contracts for one-factor coastal sensitivity experiments."""
# ruff: noqa: E402 -- optional dependency guards precede imports.

import pytest
from pathlib import Path
import json

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pytest.importorskip("hydromt_sfincs")
from tools.coastal import pipeline, controlled_cases as controlled
from tools.coastal.synthetic import create_case


def test_build_freezes_unselected_ingredients_and_detects_mutations(
    tmp_path, monkeypatch
):
    path = create_case(tmp_path / "parent", "0" * 64)
    c = pipeline.load_config(path)
    tide = 0.8 * np.sin(np.arange(721) * 600 * 2 * np.pi / (12.4 * 3600))
    water, _ = controlled.real_pilot.cosine_design(tide, 600, 1.534, 18)
    water += 0.65
    times = pd.date_range("2020-01-01", periods=721, freq="600s", tz="UTC")
    hydro = pd.read_csv(c["inputs"]["hydrograph"]["path"])
    pd.DataFrame(
        {
            "time": times.strftime("%Y-%m-%dT%H:%M:%SZ"),
            **{i: water for i in hydro.columns[1:]},
        }
    ).to_csv(c["inputs"]["hydrograph"]["path"], index=False)
    c.update(
        sea_level_mode="no_added_slr",
        experiment_purpose="reference_sensitivity",
        initial_water_level_m=float(water[0]),
        maximum_forcing_gap_seconds=600,
    )
    c["references"]["event_slr_reference_year"] = "1995-2014"
    c["event"].update(
        stop=times[-1].isoformat(),
        duration_seconds=432000,
        return_level_m=float(water.max()),
    )
    for key in ("_config_path", "_config_sha256"):
        c.pop(key)
    pipeline.save_json(path, c)
    c = pipeline.load_config(path)
    v = pipeline.validate(c)
    spec_path = tmp_path / "spec.yml"
    spec_path.write_text("change_id: test\n")
    spec = {
        "change_id": "test",
        "parent_config": str(path),
        "work_dir": str(tmp_path / "runs"),
        "_spec_path": str(spec_path),
        "parent": {
            "surge_half_duration_hours": 18,
            "channel_depth_m": 5,
            "mapping": {10: 0.12},
        },
        "cases": [
            {"name": "level_200", "kind": "level", "peak_above_reference_msl_m": 2.0},
            {"name": "channel_2m", "kind": "channel_bed", "depth_m": 2},
        ],
    }
    monkeypatch.setattr(
        controlled,
        "_verified_case",
        lambda p: (pipeline.load_config(p), pipeline.validate(pipeline.load_config(p))),
    )
    monkeypatch.setattr(controlled.real_pilot, "check_sources", lambda s: {})
    monkeypatch.setattr(
        controlled.real_pilot, "source_tide", lambda s: (times, tide, {})
    )
    monkeypatch.setattr(
        controlled.real_pilot,
        "spatial_inputs",
        lambda s, r: (
            {},
            {
                "marine": v["arrays"]["marine"] == 1,
                "support": np.zeros(v["active"].shape, bool),
            },
            {},
        ),
    )
    controlled.build(spec)
    manifest = controlled._manifest(spec)
    assert all(manifest["control_checks"].values())
    configs = [pipeline.load_config(Path(p)) for p in manifest["configs"]]
    assert configs[0]["scenario"]["return_period_years"] is None
    assert configs[0]["event"]["kind"] == "water_level_sensitivity"
    assert pipeline.validate(configs[0])[
        "hydrograph"
    ].to_numpy().max() == pytest.approx(2.65)
    np.testing.assert_array_equal(
        pipeline.validate(configs[1])["hydrograph"].to_numpy(),
        v["hydrograph"].to_numpy(),
    )
    assert manifest["details"]["channel_2m"]["land_beds_unchanged"]
    with pytest.raises(FileExistsError):
        controlled.build(spec)
    altered = json.loads(Path(manifest["configs"][0]).read_text())
    altered["depth_threshold_m"] = 0.2
    pipeline.save_json(Path(manifest["configs"][0]), altered)
    with pytest.raises(ValueError, match="case inputs changed"):
        controlled._manifest(spec)


def test_numerical_level_has_no_frequency_and_propagates_labels(tmp_path):
    c = pipeline.load_config(create_case(tmp_path / "case", "0" * 64))
    c.update(sea_level_mode="no_added_slr", experiment_purpose="reference_sensitivity")
    c["references"]["event_slr_reference_year"] = "1995-2014"
    c["scenario"]["return_period_years"] = None
    c["event"].update(kind="water_level_sensitivity", return_period_years=None)
    v = pipeline.validate(c)
    assert v["slr_increment_m"] == 0
    assert "WATER_LEVEL_SENSITIVITY_NO_RETURN_PERIOD" in pipeline.quality_flags(c)
    c["scenario"]["return_period_years"] = 100
    with pytest.raises(ValueError, match="Water-level sensitivity"):
        pipeline.validate(c)


def test_channel_change_preserves_every_other_cell_and_nan():
    bed = np.array([[-4.0, 0.0, 2.0], [np.nan, -6.0, -20.0]])
    mask = np.array([[True, False, False], [False, True, False]])
    after = controlled.channel_bed(bed, mask, 5, 2)
    np.testing.assert_array_equal(after[mask], [-1.0, -3.0])
    np.testing.assert_array_equal(after[~mask], bed[~mask])
    assert np.isnan(after[1, 0])
    assert bed[0, 0] == -4  # no mutation of parent


@pytest.mark.parametrize(
    "bed,mask,old,new",
    [
        ([[]], [[]], 5, 2),
        ([[np.nan]], [[True]], 5, 2),
        ([[0]], [[False]], 5, 2),
        ([[0]], [[True]], 0, 2),
        ([[0]], [[True]], 5, np.inf),
        ([[0]], [[True]], 5, -1),
        ([[0]], [[True, False]], 5, 2),
    ],
)
def test_invalid_channel_inputs_fail(bed, mask, old, new):
    with pytest.raises(ValueError):
        controlled.channel_bed(np.array(bed, float), np.array(mask, bool), old, new)


def test_withheld_connectivity_threshold_can_fail_area_screen():
    low = np.array([[0.0, 0.0, 0.0]])
    high = np.array([[0.4, 0.4, 0.4]])
    withheld = np.array([[0.0, 0.0, 0.2]])
    result = controlled.interpolation_check(
        low, high, withheld, np.ones((1, 3)), 0.1, 0.5
    )
    assert result["absolute_area_error_pct"] == 200
    assert result["wet_union_p90_absolute_depth_error_m"] == pytest.approx(0.2)
    assert not result["screen_met"]
    perfect = controlled.interpolation_check(
        low, high, high / 2, np.ones((1, 3)), 0.1, 0.5
    )
    assert perfect["screen_met"]
    assert perfect["absolute_area_error_pct"] == 0


def test_interpolation_missing_support_does_not_become_dry():
    a = np.array([[0.0, np.nan, 0.2]])
    b = np.array([[1.0, 0.5, 0.4]])
    observed = np.array([[0.5, 0.5, np.nan]])
    result = controlled.interpolation_check(a, b, observed, np.ones((1, 3)), 0.1, 0.5)
    assert result["common_valid_land_m2"] == 1
    assert result["observed_wet_m2"] == 1
    assert result["screen_met"]


def test_interpolation_nan_single_extreme_and_invalid_inputs():
    a = np.array([[np.nan]])
    result = controlled.interpolation_check(a, a, a, np.ones((1, 1)), 0.1, 0.5)
    assert result["absolute_area_error_pct"] is None
    assert result["wet_union_p90_absolute_depth_error_m"] is None
    assert not result["screen_met"]
    low, high = np.array([[0.0]]), np.array([[1e6]])
    assert controlled.interpolation_check(
        low, high, high / 2, np.ones((1, 1)), 0.1, 0.5
    )["screen_met"]
    for fraction in (0, 1, np.nan):
        with pytest.raises(ValueError):
            controlled.interpolation_check(
                low, high, high, np.ones((1, 1)), 0.1, fraction
            )
    with pytest.raises(ValueError):
        controlled.interpolation_check(
            np.array([[]]), np.array([[]]), np.array([[]]), np.array([[]]), 0.1, 0.5
        )


def test_terrain_mask_excludes_water_and_retains_small_documented_gap(tmp_path):
    import rasterio
    from rasterio.transform import from_origin

    profile = dict(
        width=5, height=5, transform=from_origin(86, 21, 0.001, 0.001), crs="EPSG:4326"
    )
    values = np.full((5, 5), 2.0, dtype="float32")
    mask = np.zeros((5, 5), dtype="uint8")
    mask[0, 0] = 3  # river water, not terrain
    values[0, 0] = -20
    sources = {}
    for key, data in (("terrain", values), ("mask", mask)):
        path = tmp_path / f"{key}.tif"
        with rasterio.open(
            path,
            "w",
            driver="GTiff",
            **{**profile, "crs": "EPSG:9518"},
            count=1,
            dtype=data.dtype,
        ) as d:
            d.write(data, 1)
        sources[key] = {"path": str(path), "sha256": pipeline.digest(path)}
    baseline = np.ones((5, 5))
    result, stats = controlled.terrain_surface(
        sources, profile, baseline, np.ones((5, 5), bool)
    )
    assert result[0, 0] == 1
    assert (result[1:] == 2).all()
    assert stats["baseline_retained_gap_cells"] == 1
    assert stats["covered_model_land_fraction"] == 0.96
    assert stats["common_land_mean_signed_elevation_change_m"] == 1
    sources["terrain"]["sha256"] = "0" * 64
    with pytest.raises(ValueError, match="SHA256"):
        controlled.terrain_surface(sources, profile, baseline, np.ones((5, 5), bool))


@pytest.mark.parametrize(
    "case",
    [
        "- {name: ../bad, kind: level}",
        "- {name: first, kind: wrong}",
        "- {name: first, kind: level}\n- {name: first, kind: level}",
    ],
)
def test_spec_rejects_unsafe_ambiguous_cases(tmp_path, case, monkeypatch):
    monkeypatch.setattr(controlled.real_pilot, "read_spec", lambda p: {})
    path = tmp_path / "case.yml"
    path.write_text(
        "parent_spec: parent.yml\nparent_config: config.json\nwork_dir: runs\ncases:\n"
        + case
    )
    with pytest.raises(ValueError):
        controlled.read_spec(path)
