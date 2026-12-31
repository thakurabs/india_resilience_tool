"""Tests for tools.cyclone.iris_hazard (CHG-0998): wind profile, return periods, chance, Knutson scaling."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from tools.cyclone import iris_hazard as ih


def test_wind_profile_anchors() -> None:
    """V(RMW) = Vmax, V(R18) = 18 m/s, linear inside RMW, decreasing outside."""
    vmax, rmw, r18 = np.array(60.0), np.array(30.0), np.array(200.0)
    r = np.array([0.0, 15.0, 30.0, 100.0, 200.0, 400.0])
    v = ih.wind_profile(r, vmax, rmw, r18)
    assert v[0] == 0.0
    assert v[1] == pytest.approx(30.0)
    assert v[2] == pytest.approx(60.0)
    assert v[4] == pytest.approx(18.0)
    assert v[2] > v[3] > v[4] > v[5] > 0


def test_wind_profile_degenerate_inputs_give_zero_outside_rmw() -> None:
    """A storm weaker than gale force or with R18 <= RMW has no defined outer profile."""
    v = ih.wind_profile(np.array([50.0]), np.array(15.0), np.array(30.0), np.array(200.0))
    assert v[0] == 0.0
    v = ih.wind_profile(np.array([50.0]), np.array(40.0), np.array(30.0), np.array(20.0))
    assert v[0] == 0.0


def test_rp_wind_ranks_and_scaling() -> None:
    """With 10 storms in 100 years, the 1-in-10 wind is the 10th largest and 1-in-100 the largest."""
    w = np.arange(10, 0, -1, dtype=float)[:, None] * np.ones((1, 2))  # 10..1 at two cells
    assert ih.rp_wind(w, 100, 100)[0] == pytest.approx(10.0)
    assert ih.rp_wind(w, 10, 100)[0] == pytest.approx(1.0)
    assert ih.rp_wind(w, 50, 100)[0] == pytest.approx(9.0)
    # intensity scales the value; a frequency increase moves the RP wind to a higher rank
    assert ih.rp_wind(w, 50, 100, d_int=0.1)[0] == pytest.approx(9.9)
    assert ih.rp_wind(w, 50, 100, d_freq=1.0)[0] == pytest.approx(10.0)


def test_rp_wind_empty_and_sparse_cells_are_zero() -> None:
    """No storms, or fewer exceedances than the return period needs, gives 0 (below gale), not NaN."""
    assert np.all(ih.rp_wind(np.zeros((0, 3)), 100, 10000) == 0)
    w = np.array([[30.0, 0.0]])  # one storm in 10,000 years at cell 0 only
    out = ih.rp_wind(w, 100, 10000)  # needs 100 exceedances
    assert np.all(out == 0)


def test_chance_at_least_one_poisson() -> None:
    """Rate 1 per 20 years at threshold gives 1 - e^-1 over 20 years; intensity lowers the bar."""
    w = np.zeros((1000, 1)); w[:500, 0] = 40.0  # 500 storms >= 40 in 10,000 years
    p = ih.chance_at_least_one(w, 40.0, 20, 10000)
    assert p[0] == pytest.approx(1 - np.exp(-1.0))
    assert ih.chance_at_least_one(w, 41.0, 20, 10000)[0] == 0.0
    assert ih.chance_at_least_one(w, 41.0, 20, 10000, d_int=0.05)[0] == pytest.approx(1 - np.exp(-1.0))
    assert ih.chance_at_least_one(w, 40.0, 20, 10000, d_freq=1.0)[0] == pytest.approx(1 - np.exp(-2.0))


def test_knutson_change_hits_k_at_two_degrees() -> None:
    """Log-linear GMST scaling returns exactly K percent for a 2 C rise and 0 for no change."""
    years = np.arange(1880, 2101)
    gmst = np.tile(np.where(years >= 2050, 2.0, 0.0), (4, 1))
    assert ih.knutson_change(gmst, 13.0, (1990, 2010), (2060, 2080))[0] == pytest.approx(13.0)
    assert ih.knutson_change(gmst, 13.0, (1990, 2010), (1995, 2005))[0] == pytest.approx(0.0)
    assert ih.knutson_change(gmst, -4.5, (1990, 2010), (2060, 2080))[3] == pytest.approx(-4.5)


def test_imd_conversion_and_classes() -> None:
    """1-min 33 m/s ~ 113 km/h IMD 3-min; class thresholds follow IMD (62/89/118/167/222 km/h)."""
    assert ih.to_imd_kmh(33.0) == pytest.approx(33.0 / 1.05 * 3.6)
    assert ih.imd_class_from_kmh(61.9) is None
    assert ih.imd_class_from_kmh(62) == "CS"
    assert ih.imd_class_from_kmh(118) == "VSCS"
    assert ih.imd_class_from_kmh(222) == "SuCS"
    assert ih.imd_class_from_kt(48) == "SCS"
    assert ih.imd_class_from_kt(140) == "SuCS"


def test_storm_max_winds_single_storm_hits_only_nearby_cells() -> None:
    """A stationary storm reaches a cell 20 km away at near Vmax and leaves a cell 1,000 km away at 0."""
    iris = pd.DataFrame(dict(tcid=[1, 1], ts=[0, 1], lon=[85.0, 85.0], lat=[20.0, 20.0],
                             vmax=[60.0, 60.0], rmw=[25.0, 25.0], r18=[250.0, 250.0]))
    lon = np.array([85.0, 85.0 + 20 / (111 * np.cos(np.radians(20))), 95.0])
    lat = np.array([20.0, 20.0, 20.0])
    w = ih.storm_max_winds(iris, lon, lat)
    assert w.shape == (1, 3)
    assert w[0, 0] == 0.0  # at the eye, r = 0
    assert w[0, 1] == pytest.approx(60.0 * 20 / 25, rel=0.02)
    assert w[0, 2] == 0.0


def test_district_cells_keeps_districts_that_share_an_lgd_code() -> None:
    """Regression (CHG-0998): LGD codes repeat (e.g. new Rajasthan districts); cells must key by row id."""
    import geopandas as gpd
    from shapely.geometry import box

    from tools.cyclone.build_mockup import district_cells

    dist = gpd.GeoDataFrame({"uid": ["d0000", "d0001"], "district_lgd_code": [86, 86]},
                            geometry=[box(74.0, 26.0, 74.5, 26.5), box(74.5, 26.0, 75.0, 26.5)], crs=4326)
    cells = district_cells(dist)
    assert set(cells.uid) == {"d0000", "d0001"}
    assert (cells.groupby("uid").size() > 10).all()


def test_observed_passages_ignore_weak_remnants(tmp_path) -> None:
    """Regression (CHG-0998): a storm counts only where it was >= 34 kt within 50 nm, classed by that strength.

    Classing by lifetime peak painted cyclones up to Uttarakhand from weak inland remnants.
    """
    import geopandas as gpd
    from shapely.geometry import box

    from tools.cyclone.build_mockup import observed_passages

    head = "SID,SEASON,NAME,ISO_TIME,LAT,LON,WMO_WIND,WMO_AGENCY,TRACK_TYPE\n"
    units = " ,Year, , , , ,kts, , \n"
    rows = [
        # A: 120 kt far out at sea, then a 20 kt remnant crosses the district -> not counted
        "A,2000,REMNANT,2000-10-01 00:00:00,15.0,88.0,120,newdelhi,main",
        "A,2000,REMNANT,2000-10-03 00:00:00,30.0,80.0,20,newdelhi,main",
        # B: 50 kt (SCS) passing 20 km from the district -> counted as SCS
        "B,2010,PASSER,2010-05-01 00:00:00,30.0,80.6,50,newdelhi,main",
    ]
    csv = tmp_path / "ib.csv"
    csv.write_text(head + units + "\n".join(rows) + "\n")
    dist = gpd.GeoDataFrame({"uid": ["d0000"]}, geometry=[box(79.8, 29.8, 80.4, 30.2)], crs=4326)
    obs = observed_passages(csv, dist)["d0000"]
    assert [s["name"] for s in obs] == ["Passer"]
    assert obs[0]["cls"] == "SCS"
