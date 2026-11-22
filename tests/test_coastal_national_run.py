"""National static coastal run (CHG-0812): vertical offset, scenarios and source guards."""

import numpy as np
import pytest

pytest.importorskip("rasterio")
import rasterio  # noqa: E402
from rasterio.crs import CRS  # noqa: E402
from rasterio.transform import from_origin  # noqa: E402

from tools.coastal import national_run, national_sources  # noqa: E402

LONLAT = CRS.from_string("+proj=longlat +datum=WGS84 +no_defs")  # no EPSG database lookup


def write_reference(root, mdt, sea, step=1 / 60):
    """Synthetic DTU21 (= mdt + 30 m), flat 30 m geoid and a GEDTM water crop on one grid."""
    ref = root / "reference"
    ref.mkdir(parents=True)
    n, m = mdt.shape
    lat = 20.0 + (np.arange(n) + 0.5) * step
    lon = 86.0 + (np.arange(m) + 0.5) * step
    np.savez_compressed(ref / "dtu21_mss.npz", lat=lat, lon=lon, mss=mdt + 30.0)
    t = from_origin(86.0, 20.0 + n * step, step, step)
    with rasterio.open(ref / "egm2008_geoid.tif", "w", driver="GTiff", height=n, width=m, count=1,
                       dtype="float32", crs=LONLAT, transform=t) as d:
        d.write(np.full((n, m), 30.0, dtype="float32"), 1)
    (root / "gedtm_mask").mkdir()
    with rasterio.open(root / "gedtm_mask" / "N20E086.tif", "w", driver="GTiff", height=n, width=m, count=1,
                       dtype="uint8", crs=LONLAT, transform=t) as d:
        d.write(np.where(sea, 2, 1).astype("uint8")[::-1], 1)  # rows north-up
    return lat, lon


def test_msl_offset_uses_offshore_annulus_not_contaminated_shoreline(tmp_path):
    """Regression guard: the shoreline DTU21-EGM2008 value was 0.47 m against ~0.9 m offshore."""
    mdt = np.full((60, 60), 0.9)
    sea = np.zeros((60, 60), dtype=bool)
    sea[:, 30:] = True                      # sea to the east
    mdt[28:33, 28:33] = 0.47                # land-contaminated cells at the coast
    lat, lon = write_reference(tmp_path, mdt, sea)
    spec = {"sources_dir": tmp_path, "epoch_offset_m": 0.004, "mdt_annulus_km": [10, 30], "mdt_min_cells": 20}
    off, used = national_run.msl_above_geoid(spec, np.array([lat[30]]), np.array([lon[30]]), ref=tmp_path / "reference")
    assert used[0] >= 20
    assert off[0] == pytest.approx(0.904, abs=1e-6)


def test_points_without_offshore_sea_take_nearest_good_value(tmp_path):
    mdt = np.full((60, 60), 0.8)
    sea = np.zeros((60, 60), dtype=bool)
    sea[:, 45:] = True
    lat, lon = write_reference(tmp_path, mdt, sea)
    spec = {"sources_dir": tmp_path, "epoch_offset_m": 0.0, "mdt_annulus_km": [10, 30], "mdt_min_cells": 20}
    # first point near the sea; second far inland (no sea cells within 30 km)
    off, used = national_run.msl_above_geoid(spec, np.array([lat[30], lat[30]]), np.array([lon[45], lon[1]]),
                                           ref=tmp_path / "reference")
    assert used[1] == 0
    np.testing.assert_allclose(off, [0.8, 0.8])


def test_scenarios_are_baseline_plus_each_ssp_and_period():
    spec = {"ssps": ["ssp245", "ssp585"], "periods": ["2020-2040", "2040-2060", "2060-2080"]}
    names = [s["name"] for s in national_run.scenarios(spec)]
    assert names == ["baseline", "ssp245_2030", "ssp245_2050", "ssp245_2070",
                     "ssp585_2030", "ssp585_2050", "ssp585_2070"]
    assert national_run.scenarios(spec)[0]["ssp"] is None


def test_tile_bounds_and_window_check():
    assert national_sources.tile_bounds("N20E086", 0.15) == [85.85, 19.85, 87.15, 21.15]
    check = national_sources.window_check(1.31)
    check([85.85, 19.85, 87.15, 21.15])
    with pytest.raises(ValueError, match="exceed"):
        check([80.0, 15.0, 90.0, 25.0])
    with pytest.raises(ValueError, match="outside"):
        check([10.0, 50.0, 11.0, 51.0])


def test_reference_windows_are_kept_per_region(tmp_path):
    """Regression guard: a second state must not reuse the first state's geoid/MSS windows."""
    base = {"sources_dir": tmp_path, "halo_deg": 0.15, "point_margin_deg": 0.5}
    odisha = national_run.reference_dir({**base, "tiles": ["N20E086"]})
    kerala = national_run.reference_dir({**base, "tiles": ["N09E076"]})
    assert odisha != kerala and odisha.parent == kerala.parent == tmp_path / "reference"


# --- CHG-0813: national spec, Lakshadweep proxies, per-tile block filter -------------

def test_proxy_points_copy_source_levels_to_island_sites(tmp_path):
    """Lakshadweep has no COAST-RP point: island sites copy a named point's levels, flagged."""
    import pandas as pd

    src = tmp_path / "global.csv"
    pd.DataFrame({"coast_rp_index": [9804.0, 1.0], "lon": [72.935, 80.0], "lat": [6.958, 13.0],
                  "station": ["id_9804", "id_1"], "1": [0.55, 0.9], "100": [0.619, 1.2]}).to_csv(src, index=False)
    spec = {"proxy_points": {"source": src, "groups": [
        {"state": "Lakshadweep", "coast_rp_index": 9804,
         "sites": {"Minicoy": [8.28, 73.05], "Kavaratti": [10.57, 72.64]}}]}}
    p = national_run.proxy_points(spec)
    assert list(p.proxy_site) == ["Minicoy", "Kavaratti"]
    assert (p["100"] == 0.619).all() and (p["1"] == 0.55).all()
    assert (p.state == "Lakshadweep").all() and (p.proxy_of == 9804).all()
    np.testing.assert_allclose(p.lat, [8.28, 10.57])
    assert 140 < p.proxy_distance_km.iloc[0] < 155       # Minicoy is ~147 km from 9804
    assert national_run.proxy_points({}).empty
    bad = {"proxy_points": {"source": src, "groups": [{"state": "X", "coast_rp_index": 5, "sites": {"a": [1, 2]}}]}}
    with pytest.raises(ValueError, match="not found"):
        national_run.proxy_points(bad)


def test_national_spec_covers_islands_and_fits_reference_window():
    """The all-India spec must pass the region window guard and keep every island tile."""
    import csv
    from pathlib import Path

    spec = national_run.read_spec(Path("examples/coastal/national_india.yml"))
    region = national_run.region_bounds(spec)
    national_sources.window_check(national_sources.MAX_WINDOW_DEG)(region)
    rows = list(csv.DictReader(open("docs/coastal/evidence/national_phase0_20261106/deltadtm_india_tiles.csv")))
    islands = {r["tile"].split("_")[-1][:-4] for r in rows
               if r["states"] in ("Lakshadweep", "Andaman & Nicobar Islands")}
    assert islands <= set(spec["tiles"])
    assert len(spec["tiles"]) == len(set(spec["tiles"])) == 96
    sites = spec["proxy_points"]["groups"][0]["sites"].values()
    assert all(region[1] <= la <= region[3] and region[0] <= lo <= region[2] for la, lo in sites)


def test_admin_raster_burns_only_nearby_blocks_and_keeps_global_indices():
    gpd = pytest.importorskip("geopandas")
    from rasterio.windows import Window
    from shapely.geometry import box

    blocks = gpd.GeoDataFrame({"name": ["far", "near"]},
                              geometry=[box(80.0, 15.0, 80.5, 15.5), box(86.2, 20.2, 86.6, 20.6)], crs="EPSG:4326")
    t = from_origin(86.0, 21.0, 0.01, 0.01)
    m = {"core": Window(0, 0, 100, 100), "transform": t,
         "dx": np.full(100, 1000.0), "dy": 1100.0}
    idx, area = national_run.admin_raster({}, m, blocks)
    assert set(np.unique(idx)) == {-1, 1}                 # "near" keeps its position 1
    assert (idx == 1).sum() == 40 * 40
    assert area.shape == (100, 100) and area[0, 0] == pytest.approx(1.1e6)


# --- CHG-0813c: MSL-offset outliers -------------------------------------------------

def _coast(n=12, step_km=20.0):
    """Points along a north-south coast, ``step_km`` apart."""
    lat = 10.0 + np.arange(n) * step_km / 110.574
    return lat, np.full(n, 80.0)


def test_offset_outlier_replaced_by_neighbour_median():
    lat, lon = _coast()
    off = np.full(len(lat), 0.70)
    off[5] = -0.03                                    # Palk Bay-like bad value
    new, bad = national_run.replace_offset_outliers(lat, lon, off, radius_km=60, tol_m=0.25)
    assert bad.tolist() == [i == 5 for i in range(len(lat))]
    assert new[5] == pytest.approx(0.70)
    np.testing.assert_array_equal(new[~bad], off[~bad])


def test_offset_outlier_cluster_cannot_hide_itself():
    """Regression guard: adjacent bad points must not prop up each other's medians."""
    lat, lon = _coast()
    off = np.full(len(lat), 0.70)
    off[5], off[6] = 0.10, -0.03
    new, bad = national_run.replace_offset_outliers(lat, lon, off, radius_km=60, tol_m=0.25)
    assert bad[5] and bad[6] and bad.sum() == 2
    np.testing.assert_allclose(new[[5, 6]], 0.70)


def test_offset_smooth_gradient_and_isolated_points_are_kept():
    lat, lon = _coast()
    off = np.linspace(0.5, 1.0, len(lat))            # real along-coast gradient, ~0.045 m per step
    new, bad = national_run.replace_offset_outliers(lat, lon, off, radius_km=60, tol_m=0.25)
    assert not bad.any()
    far_lat, far_lon = np.array([10.0, 12.0, 14.0]), np.array([80.0, 80.0, 80.0])   # >200 km apart
    new, bad = national_run.replace_offset_outliers(far_lat, far_lon, np.array([0.7, -0.5, 0.7]), 60, 0.25)
    assert not bad.any() and new[1] == -0.5


def test_slugify_separate_area_names():
    assert national_run.slugify("Rann of Kutch") == "rann_of_kutch"


def test_surface_encoding_floors_and_marks_sentinels():
    from rasterio.windows import Window

    surface = np.array([[1.239, np.nan, np.nan], [2.0, 0.5, -0.004]])
    passable = np.array([[True, True, False], [True, True, True]])
    enc = national_run.encode_surface(surface, passable, Window(0, 0, 3, 2), band=5)
    assert enc.dtype == np.int16
    assert enc[0, 0] == 123 and enc[1, 2] == -1             # floored: never overstates water
    assert enc[0, 1] == national_run.SURF_UNREACHED and enc[0, 2] == national_run.SURF_BLOCKED
    big = national_run.encode_surface(np.zeros((20, 20)), np.ones((20, 20), bool), Window(2, 2, 16, 16), band=3)
    assert (big[5:15, 5:15] == national_run.SURF_INTERIOR).all() and big[3, 3] == 0


def test_neighbours_lists_only_requested_adjacent_tiles():
    tiles = {"N20E086", "N21E086", "N21E087", "N19E085", "N22E086"}
    assert sorted(national_run.neighbours("N20E086", tiles)) == ["N19E085", "N21E086", "N21E087"]


def test_boundary_improvements_respects_floor_tolerance_and_blocked(tmp_path):
    """Regression guard (2026-11-09): river water far below any land must not be exchanged."""
    res, halo = 0.05, 0.1                                   # coarse synthetic grid: 20 cells per degree
    spec = {"work_dir": tmp_path, "exchange_min_level_m": -5.0}
    key = ("annual", "comparison")
    tiles = {"N20E086", "N20E087"}

    def mosaic(tile, fill):
        lon = int(tile[4:7])
        t = from_origin(lon - halo, 21 + halo, res, res)
        n = int(round((1 + 2 * halo) / res))
        a = np.full((n, n), fill, dtype=np.int16)
        return a, t

    west, tw = mosaic("N20E086", 50)                        # both tiles: 0.50 m everywhere
    east, te = mosaic("N20E087", 50)
    h = int(round(halo / res))
    # West tile's core cells that sit inside the east tile's halo (its last h columns of core):
    core_cols = slice(west.shape[1] - 2 * h, west.shape[1] - h)
    west[2, core_cols] = -1861                              # deep river water: below the floor
    west[3, core_cols] = 51                                 # within 1 cm of east's 0.50 m
    west[4, core_cols] = 300                                # clearly higher: must pass
    east[4, 0] = national_run.SURF_BLOCKED                  # impassable on the receiving side
    east[2, :] = national_run.SURF_UNREACHED                # east never reached row 2 on its own
    for tile, a, t in (("N20E086", west, tw), ("N20E087", east, te)):
        national_run.write_surface(national_run.surface_path(spec, key, tile), a, {"crs": LONLAT, "transform": t})
    rows, cols, vals, improved = national_run.boundary_improvements(spec, "N20E087", key, tiles)
    got = set(zip(rows[improved].tolist(), cols[improved].tolist()))
    assert all(r == 4 for r, _ in got) and len(got) == h - 1          # row 4 only, minus the blocked cell
    assert (4, 0) not in set(zip(rows.tolist(), cols.tolist()))       # blocked cells are never seeded
    np.testing.assert_allclose(vals[improved], 3.0)
    assert 2 not in rows.tolist()                            # deep river water is not even seeded
    # Every other shared wet cell is still seeded (keeps earlier water), at the higher level:
    row3 = rows == 3
    assert row3.any() and not improved[row3].any()
    np.testing.assert_allclose(vals[row3], 0.51)             # max(their 0.51, mine 0.50)
    rows_all, _, _, imp_all = national_run.boundary_improvements({**spec, "exchange_min_level_m": -50},
                                                                 "N20E087", key, tiles)
    assert 2 in rows_all[imp_all].tolist()                   # with a lower floor the river water would pass


def test_national_spec_uses_local_level_mode():
    """CHG-0956 ruling: the national spec floods against each cell's own level, no drop."""
    from pathlib import Path

    spec = national_run.read_spec(Path("examples/coastal/national_india.yml"))
    assert spec["flood_mode"] == "local_level"
    assert spec["rate_m_per_km"] == 0.0


@pytest.mark.parametrize("mode,rate,ok", [("local_level", 0.0, True), ("local_level", 0.2, False),
                                          ("max_surface", 0.2, True), ("bogus", 0.0, False)])
def test_flood_mode_validation(tmp_path, mode, rate, ok):
    import yaml

    spec = {k: "x" for k in ("work_dir", "sources_dir", "admin_dir", "coast_rp_points", "incois",
                             "slr_master_dir", "riverine_extent_dir")}
    spec.update(tiles=["N20E086"], rate_m_per_km=rate, halo_deg=0.15, flood_mode=mode)
    p = tmp_path / "s.yml"
    p.write_text(yaml.safe_dump(spec))
    if ok:
        assert national_run.read_spec(p)["flood_mode"] == mode
    else:
        with pytest.raises(ValueError):
            national_run.read_spec(p)


def test_flood_mode_defaults_to_max_surface(tmp_path):
    import yaml

    spec = {k: "x" for k in ("work_dir", "sources_dir", "admin_dir", "coast_rp_points", "incois",
                             "slr_master_dir", "riverine_extent_dir")}
    spec.update(tiles=["N20E086"], rate_m_per_km=0.2, halo_deg=0.15)
    p = tmp_path / "s.yml"
    p.write_text(yaml.safe_dump(spec))
    assert national_run.read_spec(p)["flood_mode"] == "max_surface"
