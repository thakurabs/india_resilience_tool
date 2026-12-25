"""National coastal run v7 (CHG-1254): gulf tide correction, gap overrides, separate columns, partial re-run."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

pytest.importorskip("rasterio")
gpd = pytest.importorskip("geopandas")
from rasterio.transform import from_origin  # noqa: E402
from rasterio.windows import Window  # noqa: E402
from shapely.geometry import box  # noqa: E402

from tools.coastal import bathtub, national_run  # noqa: E402

SPEC = Path("examples/coastal/national_india.yml")
GULF = [{"box": [71.5, 20.4, 73.2, 22.6], "shores": [
    {"lon": [71.5, 72.4], "levels": {21.0: 2.0, 22.0: 5.0}}, {"lon": [72.4, 73.2], "levels": {21.0: 4.0, 22.0: 5.0}}]}]


def test_tide_correction_raises_to_target_and_never_lowers():
    lon = [72.0, 72.0, 72.8, 72.0, 72.0, 70.0]
    lat = [21.5, 21.5, 21.5, 22.5, 20.5, 21.5]
    yearly = [3.0, 4.0, 3.0, 3.0, 1.5, 1.0]
    # west mid 3.5; already above it; east mid 4.5; north and south of the gauges held constant; outside the box
    np.testing.assert_allclose(bathtub.tide_correction(lon, lat, yearly, GULF), [0.5, 0, 1.5, 2.0, 0.5, 0])
    assert not bathtub.tide_correction(lon, lat, yearly, []).any()


def test_override_uplift_changes_only_points_in_the_box():
    gauges = {"A": {"uplift_m": 1.0}, "B": {"uplift_m": 3.0}}
    out = bathtub.override_uplift([70.0, 70.0, 75.0], [20.0, 21.0, 21.0], [9.0, 9.0, 9.0],
                                  [{"box": [69, 19, 71, 23], "gauge_by_lat": {20: "A", 22: "B"}}], gauges)
    np.testing.assert_allclose(out, [1.0, 2.0, 9.0])


def test_wet_open_water_fills_the_whole_connected_body_only():
    labels = np.array([[1, 1, 0, 2, 2], [0, 1, 0, 0, 2]])
    wet = np.zeros(labels.shape, bool)
    wet[1, 0] = True  # flooded land beside body 1; body 2 touches nothing wet
    np.testing.assert_array_equal(bathtub.wet_open_water(labels, wet), labels == 1)


def levels_for(tmp_path, monkeypatch, **extra):
    """point_levels on two points with the offset and sea-level-rise lookups stubbed out."""
    pd.DataFrame({"coast_rp_index": [1, 2], "lon": [72.0, 70.0], "lat": [21.5, 21.5], "state": ["Gujarat"] * 2,
                  "station": ["a", "b"], "1": [3.0, 1.0], "100": [4.0, 2.0]}).to_csv(tmp_path / "p.csv", index=False)
    gauge = {"lat": 21.5, "uplift_m": 2.0}
    (tmp_path / "g.yml").write_text(yaml.safe_dump({"gauges": {n: gauge for n in bathtub.WEST_GAUGES}}))
    monkeypatch.setattr(national_run, "msl_above_geoid", lambda spec, lat, lon: (np.zeros(len(lat)), np.ones(len(lat), int)))
    slr = {f"relative_sea_level_change_mm__ssp585__2040-2060__median": [100.0, 100.0]}
    monkeypatch.setattr(national_run, "point_slr_mm", lambda spec, pts: pd.DataFrame(slr, index=pts.index))
    spec = dict(tiles=["N21E070", "N21E071", "N21E072"], halo_deg=0.1, coast_rp_points=tmp_path / "p.csv",
                incois=tmp_path / "g.yml", ssps=["ssp585"], periods=["2040-2060"],
                comparison_runs=[{"name": "cc", "return_period": 1, "rate_m_per_km": 0}], **extra)
    return national_run.point_levels(spec)


def test_tide_correction_reaches_yearly_lower_and_comparison_but_not_upper(tmp_path, monkeypatch):
    before = levels_for(tmp_path, monkeypatch)
    after = levels_for(tmp_path, monkeypatch, tide_corrections=GULF)
    for run, change in {"yearly_high_water__rp1": 0.5, "baseline__lower": 0.5, "ssp585_2050__lower": 0.5,
                        "cc__comparison": 0.5, "baseline__upper": 0.0, "ssp585_2050__upper": 0.0}.items():
        for kind in ("msl", "egm2008"):
            col = f"level_{kind}_m__{run}"
            np.testing.assert_allclose(after[col] - before[col], [change, 0.0], atol=1e-12, err_msg=col)


def test_correction_above_the_gap_is_refused(tmp_path, monkeypatch):
    high = [{"box": GULF[0]["box"], "shores": [{"lon": [71.5, 73.2], "levels": {21.0: 9.0}}]}]
    with pytest.raises(ValueError, match="exceeds the INCOIS gap"):
        levels_for(tmp_path, monkeypatch, tide_corrections=high)


def test_shipped_spec_uses_the_published_bhavnagar_tide_without_steps():
    spec = yaml.safe_load(SPEC.read_text(encoding="utf-8"))
    gauges = yaml.safe_load((SPEC.parent / spec["incois"]).read_text(encoding="utf-8"))["gauges"]
    shores = spec["tide_corrections"][0]["shores"]
    assert all(s["levels"][21.84] == gauges["Bhavnagar"]["tide"] for s in shores)
    gap = lambda lon, lat: bathtub.override_uplift([lon], [lat], [9.0], spec["gap_overrides"], gauges)[0]  # noqa: E731
    assert gap(70.0, 22.8) == gap(71.49, 20.92) == gap(71.5, 20.92) == gauges["Mumbai"]["uplift_m"]
    assert gap(72.2, 21.9) == gauges["Bhavnagar"]["uplift_m"]
    assert gap(72.8, 21.1) == 9.0  # east shore keeps the latitude interpolation


def test_block_areas_use_an_equal_area_projection():
    cells = gpd.GeoSeries([box(80, 8, 80.1, 8.1), box(80, 22, 80.1, 22.1)], crs="EPSG:4326").to_crs(national_run.AREA_CRS)
    true = [0.1 * 111.303 * np.cos(np.radians(8.05)) * 0.1 * 110.59, 0.1 * 111.37 * np.cos(np.radians(22.05)) * 0.1 * 110.73]
    np.testing.assert_allclose(cells.area / 1e6, true, rtol=0.003)


def test_outside_land_goes_to_nearest_block_unless_abroad_or_too_far(tmp_path):
    h = w = 60
    m = dict(conduit=np.zeros((h, w), bool), transform=from_origin(80.0, 10.0, 0.01, 0.01), core=Window(10, 0, 50, h),
             dx=np.full(h, 1000.0), dy=1000.0)
    blocks = gpd.GeoDataFrame({"n": [0, 1]}, geometry=[box(80.0, 9.4, 80.2, 9.7), box(80.0, 9.7, 80.2, 10.0)], crs="EPSG:4326")
    land = tmp_path / "land.geojson"
    gpd.GeoDataFrame({"ADM0_A3": ["XXX", "IND"]}, geometry=[box(80.4, 9.4, 80.6, 10.0), box(80.2, 9.4, 80.3, 10.0)],
                     crs="EPSG:4326").to_file(land, driver="GeoJSON")
    idx, _ = national_run.admin_raster({}, m, blocks)
    spec = {"outside_blocks": {"foreign_land": land, "max_km": 5}}
    out = national_run.nearest_outside_block(spec, m, blocks, idx)
    assert (out[:, :10] == -1).all()                 # inside blocks
    assert (out[5, 10:15] == 1).all() and (out[50, 10:15] == 0).all()
    assert (out[:, 15:] == -1).all()                 # beyond 5 km
    spec["outside_blocks"]["max_km"] = 50
    out = national_run.nearest_outside_block(spec, m, blocks, idx)
    assert (out[5, 10:19] == 1).all() and (out[:, 21:] == -1).all()  # half-way to the other country


def test_only_tiles_near_changed_points_and_their_neighbours_are_reflooded():
    lon = np.arange(70.5, 90, 1.0)
    base = {"lon": lon, "lat": np.full(len(lon), 20.5), "excluded": False}
    runs = ("yearly_high_water__rp1", "baseline__lower", "baseline__upper")
    old = pd.DataFrame({**base, **{f"level_egm2008_m__{r}": 2.0 for r in runs}})
    new = old.copy()
    new.loc[0, "level_egm2008_m__baseline__lower"] = 3.0
    tiles = [f"N20E{int(x):03d}" for x in lon]
    spec = dict(tiles=tiles, halo_deg=0.1, ssps=[], periods=[], local_level_radii_deg=[1.0, 2.0],
                local_level_weak_weight=0.01, local_level_k=48)
    assert national_run.tiles_to_reflood(spec, old, old) == []
    # the point's level reaches 2 degrees (tiles 70-72); tile 73 is their neighbour
    assert national_run.tiles_to_reflood(spec, new, old) == tiles[:4]
    with pytest.raises(ValueError, match="different water-level points"):
        national_run.tiles_to_reflood(spec, new.iloc[1:], old)


def test_depth_file_note_names_the_blending_method():
    spec = {"flood_mode": "local_level", "local_level_interp": "shepard"}
    assert "smooth blend" in national_run.method_note(spec, 0.0)
    assert "nearest-point" in national_run.method_note({**spec, "local_level_interp": "nearest"}, 0.0)


# --- v8 (CHG-1256): Gulf of Kutch tide profile and level regions ---

def test_tide_shore_can_run_along_longitude_and_split_by_latitude():
    block = [{"box": [68, 22, 71, 24], "shores": [
        {"lon": [68, 71], "lat": [23, 24], "axis": "lon", "levels": {69: 2.0, 70: 4.0}},
        {"lon": [68, 71], "lat": [22, 23], "axis": "lon", "levels": {69: 1.0, 70: 2.0}}]}]
    np.testing.assert_allclose(bathtub.tide_correction([69.5, 69.5, 70.5], [23.5, 22.5, 23.5], [1.0, 1.0, 1.0], block),
                               [2.0, 0.5, 3.0])
    block[0]["shores"][0]["axis"] = "depth"
    with pytest.raises(ValueError, match="axis must be"):
        bathtub.tide_correction([69.5], [23.5], [1.0], block)


def test_upper_estimate_rises_only_where_its_gap_lacks_the_tide(tmp_path, monkeypatch):
    before = levels_for(tmp_path, monkeypatch)
    after = levels_for(tmp_path, monkeypatch, tide_corrections=[{**GULF[0], "in_upper_gap": False}])
    for run in ("baseline__lower", "baseline__upper", "ssp585_2050__upper"):
        np.testing.assert_allclose(after[f"level_msl_m__{run}"] - before[f"level_msl_m__{run}"], [0.5, 0.0], atol=1e-12)


REGION = {"name": "north of the hills", "box": [80.0, 9.5, 81.0, 10.0], "points_box": [80.0, 9.8, 80.2, 10.0]}
BLEND = dict(local_level_radii_deg=[1.0, 2.0], local_level_weak_weight=0.01, local_level_k=48, local_level_step_cells=5)


def test_level_region_uses_only_its_own_points():
    h = w = 100
    t = from_origin(80.0, 10.0, 0.01, 0.01)
    m = dict(ground=np.zeros((h, w)), transform=t, lat=10.0 - (np.arange(h) + 0.5) * 0.01)
    pts = pd.DataFrame({"lon": [80.1, 80.5], "lat": [9.9, 9.1]})
    level = np.array([2.0, 5.0])
    plain = national_run.local_level(national_run.level_weights(m, pts, BLEND), level)
    split = national_run.local_level(national_run.level_weights(m, pts, {**BLEND, "level_regions": [REGION]}), level)
    assert plain[30, 50] > 2.05                          # the far side leaks in without the region
    np.testing.assert_allclose(split[:50], 2.0)          # north: its own point only
    np.testing.assert_allclose(split[50:], plain[50:])   # south: unchanged
    with pytest.raises(ValueError, match="No water-level points"):
        national_run.level_weights(m, pts, {**BLEND, "level_regions": [{**REGION, "points_box": [0, 0, 1, 1]}]})


def test_changed_level_regions_reflood_the_tiles_they_touch():
    lon = np.arange(70.5, 80, 1.0)
    pts = pd.DataFrame({"lon": lon, "lat": 20.5, "excluded": False, **{
        f"level_egm2008_m__{r}": 2.0 for r in ("yearly_high_water__rp1", "baseline__lower", "baseline__upper")}})
    tiles = [f"N20E{int(x):03d}" for x in lon]
    region = {"name": "r", "box": [74.2, 20.2, 74.8, 20.8], "points_box": [70, 20, 80, 21]}
    spec = dict(tiles=tiles, halo_deg=0.1, ssps=[], periods=[], level_regions=[region], **BLEND)
    assert national_run.tiles_to_reflood(spec, pts, pts, []) == ["N20E073", "N20E074", "N20E075"]
    assert national_run.tiles_to_reflood(spec, pts, pts, [region]) == []


def test_shipped_kutch_tide_profile_matches_mundra_and_its_regions_have_points():
    spec = yaml.safe_load(SPEC.read_text(encoding="utf-8"))
    kutch = [b for b in spec["tide_corrections"] if b["name"] == "Gulf of Kutch"]
    mundra = bathtub.tide_correction([69.72], [22.74], [0.0], kutch)[0]
    assert mundra == pytest.approx(3.0, abs=0.1)         # port booklet: HAT 6.4 m, MSL 3.4 m above chart datum
    assert kutch[0]["in_upper_gap"] is False
    points = pd.read_csv(SPEC.parent / spec["coast_rp_points"])
    for region in spec["level_regions"]:
        assert bathtub._in_box(points.lon.to_numpy(), points.lat.to_numpy(), region["points_box"]).sum() >= 3
