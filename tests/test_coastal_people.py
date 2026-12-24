"""People on flooded coastal land: placed on land cells, never lost on water (CHG-1253)."""

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("rasterio")
import rasterio  # noqa: E402
from rasterio.crs import CRS  # noqa: E402
from rasterio.transform import from_origin  # noqa: E402
from rasterio.windows import Window  # noqa: E402

from tools.coastal import national_run, recount_people  # noqa: E402

LONLAT = CRS.from_string("+proj=longlat +datum=WGS84 +no_defs")  # no EPSG database lookup
FINE, COARSE = 0.001, 0.01  # 10 x 10 fine cells per population cell


def setup(tmp_path, pop, conduit, core=None):
    """Population raster plus a mosaic of matching extent, with equal-area cells."""
    path = tmp_path / "pop.tif"
    with rasterio.open(path, "w", driver="GTiff", height=pop.shape[0], width=pop.shape[1], count=1,
                       dtype="float32", crs=LONLAT, transform=from_origin(80.0, 10.0, COARSE, COARSE),
                       nodata=-99999.0) as d:
        d.write(pop.astype("float32"), 1)
    h, w = conduit.shape
    core = core or Window(0, 0, w, h)
    m = dict(conduit=conduit, transform=from_origin(80.0, 10.0, FINE, FINE), crs=LONLAT,
             dx=np.full(h, 100.0), dy=100.0, core=core)
    return {"population": path}, m, np.full((int(core.height), int(core.width)), 1e4)


def test_people_move_from_water_to_land_within_their_own_cell(tmp_path):
    conduit = np.zeros((10, 20), dtype=bool)
    conduit[:, :5] = True  # left half of the first population cell is water
    people = national_run.people_grid(*setup(tmp_path, np.array([[1000.0, 300.0]]), conduit))
    assert people[:, :5].sum() == 0
    np.testing.assert_allclose(people[:, 5:10], 20.0)  # 1000 people on 50 land cells
    np.testing.assert_allclose(people[:, 10:], 3.0)    # the all-land neighbour is untouched
    assert people.sum() == pytest.approx(1300.0)


def test_cell_without_land_keeps_people_on_water_and_nodata_is_zero(tmp_path):
    conduit = np.zeros((10, 20), dtype=bool)
    conduit[:, :10] = True
    people = national_run.people_grid(*setup(tmp_path, np.array([[500.0, -99999.0]]), conduit))
    assert people[:, :10].sum() == pytest.approx(500.0)
    assert people[:, 10:].sum() == 0


def test_land_share_uses_the_halo_so_split_cells_agree_between_tiles(tmp_path):
    conduit = np.zeros((10, 10), dtype=bool)
    conduit[:, 5:] = True
    pop = np.array([[1000.0]])
    left = national_run.people_grid(*setup(tmp_path, pop, conduit, Window(0, 0, 3, 10)))
    right = national_run.people_grid(*setup(tmp_path, pop, conduit, Window(3, 0, 7, 10)))
    assert left.sum() == pytest.approx(600.0)
    assert left.sum() + right.sum() == pytest.approx(1000.0)


def test_replace_people_changes_only_people_and_resums_districts():
    keys = dict(state_name=["S"] * 3, district_name=["A", "A", "B"], dist_lgd_code=[1, 1, 2])
    b = pd.DataFrame({**keys, "flooded_km2__x__lower": [1.0, 2.0, 3.0], "flooded_people__x__lower": [1.0, 1.0, 1.0]})
    d = pd.DataFrame(dict(state_name=["S", "S"], district_name=["A", "B"], dist_lgd_code=[1, 2],
                          flooded_km2__x__lower=[3.0, 3.0], flooded_people__x__lower=[2.0, 1.0]))
    nb, nd = recount_people.replace_people(b, d, {"flooded_people__x__lower": np.array([5.0, 6.0, 7.0])})
    assert nd.flooded_people__x__lower.tolist() == [11.0, 7.0]
    assert nd.flooded_km2__x__lower.tolist() == [3.0, 3.0]
    assert nb.flooded_km2__x__lower.tolist() == [1.0, 2.0, 3.0]
    with pytest.raises(ValueError, match="People columns differ"):
        recount_people.replace_people(b, d, {})
