"""Contract and real-solver tests for the isolated offline coastal pipeline."""
# ruff: noqa: E402 -- optional dependency guards precede package imports.

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

# The core IRT environment intentionally need not install HydroMT-SFINCS.
gpd = pytest.importorskip("geopandas")
np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
rasterio = pytest.importorskip("rasterio")
pytest.importorskip("hydromt_sfincs")
from rasterio.transform import from_origin
from shapely.geometry import box

from tools.coastal.pipeline import (
    administrative_statistics,
    connected_domain,
    digest,
    load_config,
    postprocess,
    prepare,
    run,
    validate,
)
from tools.coastal.synthetic import create_case


@pytest.fixture
def case(tmp_path):
    path = create_case(tmp_path / "case", "0" * 64)
    return load_config(path)


def test_baseline_subtraction_and_scenario_support(case):
    for scenario in ("ssp245", "ssp585"):
        for year, expected in ((2030, 0.05), (2050, 0.2), (2070, 0.4)):
            case["scenario"].update(ssp=scenario, year=year)
            v = validate(case)
            assert v["slr_increment_m"] == pytest.approx(expected)
            assert v["hydrograph"].iloc[0, 0] == pytest.approx(expected)
            assert not v["active"][3, 9]


@pytest.mark.parametrize(
    "section,key,value,match",
    [
        ("references", "terrain_datum", "unknown", "Unresolved"),
        ("references", "water_level_datum", "EGM96", "Incompatible vertical"),
        ("references", "slr_baseline", "2000", "baseline"),
        ("references", "event_slr_reference_year", 2019, "Missing exact AR6"),
        ("scenario", "year", 2060, "Supported scenarios"),
        ("scenario", "slr_quantile", 2, "quantile"),
        ("scenario", "return_period_years", 10, "return periods"),
        ("event", "units", "cm", "metres"),
        ("event", "shape_source", "", "Incomplete forcing"),
        ("event", "duration_seconds", 60, "duration"),
        ("event", "return_level_m", 20, "peak"),
        ("event", "future_storm_assumption", "unknown", "stationary"),
    ],
)
def test_invalid_metadata(case, section, key, value, match):
    case[section][key] = value
    with pytest.raises(ValueError, match=match):
        validate(case)


@pytest.mark.parametrize(
    "value", [None, "", "  ", 0, False, [], {}, float("nan"), "null", "None"]
)
def test_unresolved_shared_datums_are_rejected(case, value):
    # Even four matching declarations must explicitly identify a resolved datum.
    for key in ("terrain_datum", "water_level_datum", "initial_datum", "model_datum"):
        case["references"][key] = value
    with pytest.raises(ValueError, match="Unresolved vertical datum"):
        validate(case)


@pytest.mark.parametrize(
    "section,key,match",
    [
        ("references", "terrain_datum", "Unresolved vertical datum"),
        ("references", "water_level_datum", "Unresolved vertical datum"),
        ("references", "initial_datum", "Unresolved vertical datum"),
        ("references", "model_datum", "Unresolved vertical datum"),
        ("references", "datum_evidence", "Datum evidence"),
        ("event", "return_level_source", "Incomplete forcing metadata"),
        ("event", "shape_source", "Incomplete forcing metadata"),
        ("event", "shape_description", "Incomplete forcing metadata"),
        ("event", "future_storm_assumption", "Incomplete forcing metadata"),
    ],
)
@pytest.mark.parametrize("value", [None, "  ", 123])
def test_required_reference_and_event_metadata_are_text(
    case, section, key, match, value
):
    case[section][key] = value
    with pytest.raises(ValueError, match=match):
        validate(case)


@pytest.mark.parametrize(
    "name",
    [
        "terrain",
        "roughness",
        "marine",
        "domain",
        "boundary",
        "hydrograph",
        "slr",
        "blocks",
        "districts",
    ],
)
def test_null_source_citation_is_rejected(case, name):
    case["inputs"][name]["source"] = None
    with pytest.raises(ValueError, match="source citation required"):
        validate(case)


@pytest.mark.parametrize("value", [None, "  ", 123])
def test_connectivity_rationale_requires_text(case, value):
    case["connectivity_rationale"] = value
    with pytest.raises(ValueError, match="physical domain"):
        validate(case)


def test_missing_file(case):
    case["inputs"]["terrain"]["path"] = "/nonexistent/coastal.tif"
    with pytest.raises(FileNotFoundError, match="terrain"):
        validate(case)


@pytest.mark.parametrize(
    "name,value,match",
    [
        ("depth_threshold_m", -1, "threshold"),
        ("initial_water_level_m", float("nan"), "initial"),
        ("minimum_coverage", 2, "coverage"),
    ],
)
def test_invalid_values(case, name, value, match):
    case[name] = value
    with pytest.raises(ValueError, match=match):
        validate(case)


@pytest.mark.parametrize("interval", [700, 1000, 3599])
def test_output_interval_must_divide_duration_before_preparation(case, interval):
    case["map_interval_seconds"] = interval
    with pytest.raises(ValueError, match="divide event duration"):
        prepare(case)
    assert not Path(case["work_dir"]).exists()


@pytest.mark.parametrize("interval", [300, 900, 3600])
def test_output_intervals_with_a_final_event_sample_are_valid(case, interval):
    case["map_interval_seconds"] = interval
    assert validate(case)["active"].sum() == 239


@pytest.mark.parametrize(
    "fault", ["short", "gap", "nan", "column", "time", "magnitude_only"]
)
def test_incomplete_hydrograph(case, fault):
    path = Path(case["inputs"]["hydrograph"]["path"])
    f = pd.read_csv(path)
    if fault == "short":
        f = f.iloc[1:]
    elif fault == "gap":
        f = f.drop(index=4)
    elif fault == "nan":
        f.iloc[3, 1] = np.nan
    elif fault == "column":
        f = f.drop(columns=f.columns[-1])
    elif fault == "time":
        f.loc[1, "time"] = f.loc[0, "time"]
    else:
        f = f.iloc[:1]
    f.to_csv(path, index=False)
    with pytest.raises(ValueError, match="forcing|Forcing"):
        validate(case)


@pytest.mark.parametrize(
    "fault", ["shifted", "all_nan", "bad_marine", "roughness", "empty_admin"]
)
def test_invalid_geospatial_inputs(case, fault):
    name = (
        "marine"
        if fault == "bad_marine"
        else "roughness"
        if fault == "roughness"
        else "terrain"
    )
    if fault == "empty_admin":
        gpd.GeoDataFrame({"admin_id": []}, geometry=[], crs=32645).to_file(
            case["inputs"]["blocks"]["path"], driver="GeoJSON"
        )
    else:
        path = case["inputs"][name]["path"]
        with rasterio.open(path, "r+") as dst:
            a = dst.read(1)
            if fault == "shifted":
                dst.crs = 4326
            elif fault == "all_nan":
                a[:] = -9999
            elif fault == "bad_marine":
                a[0, 0] = 2
            else:
                a[0, 0] = 0
            dst.write(a, 1)
    with pytest.raises(ValueError):
        validate(case)


def test_connectivity_does_not_cross_diagonal_or_missing_cells():
    candidate = np.array([[1, 0, 0], [1, 0, 1], [0, 1, 1]], bool)
    seeds = np.zeros_like(candidate)
    seeds[0, 0] = True
    result = connected_domain(candidate, seeds)
    assert result.sum() == 2
    assert not result[2, 1]


def test_incompatible_grid_and_roughness_units(case):
    case["inputs"]["roughness"]["units"] = "dimensionless"
    with pytest.raises(ValueError, match="Manning"):
        validate(case)
    case["inputs"]["roughness"]["units"] = "s m-1/3"
    with rasterio.open(case["inputs"]["roughness"]["path"], "r+") as dst:
        dst.transform = from_origin(430010, 2251200, 100, 100)
    with pytest.raises(ValueError, match="incompatible CRS/grid"):
        validate(case)


@pytest.mark.parametrize(
    "name,unit",
    [("terrain", "ft"), ("terrain", "cm"), ("roughness", "m"), ("roughness", "1")],
)
@pytest.mark.parametrize("location", ["band_unit", "dataset_tag", "band_tag"])
def test_conflicting_raster_units_are_rejected(case, name, unit, location):
    with rasterio.open(case["inputs"][name]["path"], "r+") as dst:
        if location == "band_unit":
            dst.set_band_unit(1, unit)
        elif location == "dataset_tag":
            dst.update_tags(units=unit)
        else:
            dst.update_tags(1, UNITTYPE=unit)
    with pytest.raises(ValueError, match=f"{name}: raster units"):
        validate(case)


@pytest.mark.parametrize(
    "name,unit",
    [
        ("terrain", "m"),
        ("terrain", "metres"),
        ("terrain", "meters"),
        ("roughness", "s m-1/3"),
        ("roughness", "s m^-1/3"),
    ],
)
def test_compatible_raster_unit_metadata_is_accepted(case, name, unit):
    with rasterio.open(case["inputs"][name]["path"], "r+") as dst:
        dst.set_band_unit(1, unit)
    assert validate(case)["slr_increment_m"] == pytest.approx(0.2)


def test_all_raster_unit_declarations_must_agree(case):
    with rasterio.open(case["inputs"]["terrain"]["path"], "r+") as dst:
        dst.set_band_unit(1, "m")
        dst.update_tags(units="ft")
    with pytest.raises(ValueError, match="terrain: raster units"):
        validate(case)


def test_exact_area_quantiles_threshold_and_direct_district(case):
    transform = from_origin(0, 200, 100, 100)
    depth = np.array([[0, 0.1, 2], [np.nan, 0.5, 4.0]])
    marine = np.array([[1, 0, 0], [0, 0, 0]])
    blocks = gpd.GeoDataFrame(
        {"admin_id": ["a", "b"], "district_id": ["d", "d"]},
        geometry=[box(0, 0, 150, 200), box(150, 0, 300, 200)],
        crs=32645,
    )
    districts = gpd.GeoDataFrame(
        {"admin_id": ["d"]}, geometry=[box(0, 0, 300, 200)], crs=32645
    )
    b = administrative_statistics(depth, marine, transform, blocks, case, "block")
    d = administrative_statistics(
        depth, marine, transform, districts, case, "district"
    ).iloc[0]
    assert d.valid_land_area_m2 == pytest.approx(40000)
    assert d.inundated_area_m2 == pytest.approx(40000)
    assert d.coverage_fraction == pytest.approx(0.8)
    assert d.mean_depth_m == pytest.approx(1.65)
    assert d.median_depth_m == 0.5
    assert d.p90_depth_m == 4
    assert b.valid_land_area_m2.sum() == pytest.approx(d.valid_land_area_m2)
    assert b.inundated_area_m2.sum() == pytest.approx(d.inundated_area_m2)
    case["depth_threshold_m"] = 0.5
    d2 = administrative_statistics(
        depth, marine, transform, districts, case, "district"
    ).iloc[0]
    assert d2.inundated_area_m2 == pytest.approx(30000)
    assert d2.inundated_land_pct == 75
    case["depth_threshold_m"] = 10
    dry = administrative_statistics(
        depth, marine, transform, districts, case, "district"
    ).iloc[0]
    assert dry.inundated_area_m2 == 0 and np.isnan(dry.mean_depth_m)


def test_no_valid_land_and_single_wet_pixel(case):
    admins = gpd.GeoDataFrame(
        {"admin_id": ["d"]}, geometry=[box(0, 0, 100, 100)], crs=32645
    )
    t = from_origin(0, 100, 100, 100)
    for depth in (np.array([[np.nan]]), np.array([[0.0]]), np.array([[100.0]])):
        d = administrative_statistics(
            depth, np.zeros((1, 1)), t, admins, case, "district"
        ).iloc[0]
        if np.isnan(depth[0, 0]):
            assert np.isnan(d.inundated_land_pct) and "NO_VALID_LAND" in d.quality_flags
        elif depth[0, 0] == 0:
            assert d.inundated_land_pct == 0 and np.isnan(d.p90_depth_m)
        else:
            assert (
                d.mean_depth_m
                == d.median_depth_m
                == d.p90_depth_m
                == d.max_depth_m
                == 100
            )


def test_ar6_normalization_and_invalid_units(tmp_path):
    import xarray as xr
    from tools.coastal.ar6 import normalize

    source = tmp_path / "ar6.nc"
    ds = xr.Dataset(
        {
            "sea_level_change": (
                ("quantiles", "years", "locations"),
                np.array([[[100.0], [300.0]]]),
                {"units": "mm"},
            ),
            "lon": ("locations", [86.6]),
            "lat": ("locations", [20.3]),
        },
        coords={"quantiles": [0.5], "years": [2020, 2050], "locations": [1234]},
    )
    ds.to_netcdf(source)
    out = tmp_path / "ar6.csv"
    normalize(source, out, "ssp585", 1234, "synthetic total RSL fixture", "1995-2014")
    table = pd.read_csv(out)
    assert table.relative_sea_level_mm.tolist() == [100, 300]
    assert json.loads(out.with_suffix(".provenance.json").read_text())[
        "source_sha256"
    ] == digest(source)
    with pytest.raises(ValueError, match="location ID"):
        normalize(source, tmp_path / "bad.csv", "ssp585", -1, "fixture", "1995-2014")
    ds.sea_level_change.attrs["units"] = "m"
    ds.to_netcdf(source, mode="w")
    with pytest.raises(ValueError, match="units"):
        normalize(source, tmp_path / "bad.csv", "ssp585", 1234, "fixture", "1995-2014")


@pytest.mark.parametrize(
    "map_interval_seconds,initial_condition_mode",
    [(300, "uniform"), (900, "uniform"), (900, "coast_connected")],
)
def test_real_sfincs_end_to_end(tmp_path, map_interval_seconds, initial_condition_mode):
    executable = os.environ.get("IRT_SFINCS_EXECUTABLE")
    if not executable:
        pytest.skip(
            "Set IRT_SFINCS_EXECUTABLE to run mandatory release-acceptance solver test"
        )
    executable = Path(executable)
    config = create_case(tmp_path / "actual_solver", digest(executable))
    raw = json.loads(config.read_text())
    raw["map_interval_seconds"] = map_interval_seconds
    raw["initial_condition_mode"] = initial_condition_mode
    config.write_text(json.dumps(raw))
    c = load_config(config)
    prepare(c)
    work = run(c, executable)
    out = postprocess(c)
    assert "Simulation finished" in (work / "solver.log").read_text()
    with rasterio.open(out / "max_depth_m.tif") as src:
        depth = src.read(1, masked=True)
        assert src.crs.to_epsg() == 32645
        assert src.transform == from_origin(430000, 2251200, 100, 100)
        assert src.units == ("m",)
        assert src.tags(ns="IMAGE_STRUCTURE")["LAYOUT"] == "COG"
        assert np.all(depth.compressed() >= 0)
        assert np.any(depth.compressed() == 0) and np.any(
            depth.compressed() >= c["depth_threshold_m"]
        )
        assert depth.mask[:, :3].all() and depth.mask[3, 9]
        valid_area = (~depth.mask).sum() * 10000
        wet_area = (
            (depth.filled(-9999) >= c["depth_threshold_m"]) & ~depth.mask
        ).sum() * 10000
    with rasterio.open(out / "inundation_extent.tif") as src:
        extent = src.read(1)
        assert np.all(extent[depth.mask] == 255)
        np.testing.assert_array_equal(
            extent[~depth.mask], depth.compressed() >= c["depth_threshold_m"]
        )
    b = pd.read_csv(out / "blocks.csv")
    d = pd.read_csv(out / "districts.csv").iloc[0]
    assert d.valid_land_area_m2 == valid_area == b.valid_land_area_m2.sum()
    assert d.inundated_area_m2 == wet_area == b.inundated_area_m2.sum()
    assert d.inundated_land_pct == pytest.approx(100 * wet_area / valid_area)
    assert d.inundated_land_pct != pytest.approx(b.inundated_land_pct.mean())
    assert "SYNTHETIC" in d.quality_flags
    assert (
        json.loads((out / "provenance.json").read_text())["scientifically_validated"]
        is False
    )
    with pytest.raises(FileExistsError):
        run(c, executable)
    with pytest.raises(FileExistsError):
        prepare(c)
    # Input changes must invalidate downstream stages even if the path stays the same.
    with Path(c["inputs"]["hydrograph"]["path"]).open("a") as stream:
        stream.write("\n")
    with pytest.raises(ValueError, match="changed since preparation"):
        run(c, executable)
