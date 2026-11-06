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
