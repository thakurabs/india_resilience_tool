"""National coastal run at several return periods, lower estimate only (CHG-1267)."""

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

pytest.importorskip("rasterio")

from tools.coastal import bathtub, national_run  # noqa: E402

MAIN, RP = (Path("examples/coastal") / f for f in ("national_india.yml", "national_india_return_periods.yml"))
SCEN = dict(ssps=["ssp585"], periods=["2040-2060"])


def levels_for(tmp_path, monkeypatch, **extra):
    """point_levels on two points; offset 0.5 m and 0.1 m of sea-level rise stubbed in."""
    pd.DataFrame({"coast_rp_index": [1, 2], "lon": [72.0, 70.0], "lat": [21.5, 21.5], "state": ["Gujarat"] * 2,
                  "station": ["a", "b"], "1": [3.0, 1.0], "10": [3.5, 1.2], "100": [4.0, 2.0],
                  "500": [4.5, np.nan]}).to_csv(tmp_path / "p.csv", index=False)
    (tmp_path / "g.yml").write_text(yaml.safe_dump(
        {"gauges": {n: {"lat": 21.5, "uplift_m": 2.0} for n in bathtub.WEST_GAUGES}}))
    monkeypatch.setattr(national_run, "msl_above_geoid",
                        lambda spec, lat, lon: (np.full(len(lat), 0.5), np.ones(len(lat), int)))
    slr = {"relative_sea_level_change_mm__ssp585__2040-2060__median": [100.0, 100.0]}
    monkeypatch.setattr(national_run, "point_slr_mm", lambda spec, pts: pd.DataFrame(slr, index=pts.index))
    tides = [{"box": [71.5, 20.4, 73.2, 22.6], "shores": [{"lon": [71.5, 73.2], "levels": {21.0: 3.3}}]}]
    return national_run.point_levels(dict(
        tiles=["N21E070", "N21E071", "N21E072"], halo_deg=0.1, coast_rp_points=tmp_path / "p.csv",
        incois=tmp_path / "g.yml", tide_corrections=tides, **SCEN, **extra))


def test_default_runs_and_names_are_unchanged():
    assert national_run.run_keys(SCEN) == [
        ("yearly_high_water", "rp1"), ("baseline", "lower"), ("baseline", "upper"),
        ("ssp585_2050", "lower"), ("ssp585_2050", "upper")]


def test_every_return_period_gets_every_scenario():
    keys = national_run.run_keys(dict(SCEN, return_periods=[1, 500], bounds=["lower"]))
    assert keys == [("yearly_high_water", "rp1"), ("baseline_rp1", "lower"), ("ssp585_2050_rp1", "lower"),
                    ("baseline_rp500", "lower"), ("ssp585_2050_rp500", "lower")]


def test_level_is_return_period_plus_tide_correction_rise_and_offset(tmp_path, monkeypatch):
    lv = levels_for(tmp_path, monkeypatch, return_periods=[1, 10, 100], bounds=["lower"])
    # point 1: +0.3 m tide correction at every return period; point 2 lies outside the box
    for rp, level in {1: [3.3, 1.0], 10: [3.8, 1.2], 100: [4.3, 2.0]}.items():
        np.testing.assert_allclose(lv[f"level_egm2008_m__baseline_rp{rp}__lower"], np.add(level, 0.5))
        np.testing.assert_allclose(lv[f"level_egm2008_m__ssp585_2050_rp{rp}__lower"], np.add(level, 0.6))
    assert not [c for c in lv if c.endswith("__upper")]


def test_hundred_years_equals_the_default_run_and_one_year_the_yearly_high_water(tmp_path, monkeypatch):
    old = levels_for(tmp_path, monkeypatch)
    new = levels_for(tmp_path, monkeypatch, return_periods=[1, 100], bounds=["lower"])
    for sc in ("baseline", "ssp585_2050"):
        np.testing.assert_array_equal(new[f"level_egm2008_m__{sc}_rp100__lower"], old[f"level_egm2008_m__{sc}__lower"])
    np.testing.assert_array_equal(new["level_egm2008_m__baseline_rp1__lower"], old["level_egm2008_m__yearly_high_water__rp1"])


@pytest.mark.parametrize("rp", [500, 25])
def test_missing_levels_are_refused(tmp_path, monkeypatch, rp):
    """Regression guard: the first India table held only 1, 10, 100 and 1,000 years."""
    with pytest.raises(ValueError, match=f"lacks {rp}-year levels"):
        levels_for(tmp_path, monkeypatch, return_periods=[rp], bounds=["lower"])


@pytest.mark.parametrize("extra,message", [
    ({"return_periods": [10, 100]}, "100-year level only"), ({"return_periods": []}, "distinct whole years"),
    ({"return_periods": [10, 10], "bounds": ["lower"]}, "distinct whole years"),
    ({"return_periods": [0.5], "bounds": ["lower"]}, "distinct whole years"), ({"bounds": ["middle"]}, "bounds must be")])
def test_bad_settings_are_refused(tmp_path, extra, message):
    spec = {k: "x" for k in ("work_dir", "sources_dir", "admin_dir", "coast_rp_points", "incois",
                             "slr_master_dir", "riverine_extent_dir")}
    p = tmp_path / "s.yml"
    p.write_text(yaml.safe_dump({**spec, "tiles": ["N20E086"], "rate_m_per_km": 0, "halo_deg": 0.15, **extra}))
    with pytest.raises(ValueError, match=message):
        national_run.read_spec(p)


def test_shipped_spec_differs_from_the_main_run_only_where_intended():
    a, b = national_run.read_spec(MAIN), national_run.read_spec(RP)
    assert {k for k in set(a) | set(b) if str(a.get(k)) != str(b.get(k))} == {
        "change_id", "work_dir", "reuse_run", "return_periods", "bounds", "coast_rp_points", "comparison_runs"}
    assert b["return_periods"] == [1, 10, 100, 500] and b["bounds"] == ["lower"]
    assert len(national_run.run_keys(b)) == 1 + 4 * 7


def test_shipped_points_hold_every_return_period_and_match_the_first_table():
    new = pd.read_csv(national_run.read_spec(RP)["coast_rp_points"])
    old = pd.read_csv(national_run.read_spec(MAIN)["coast_rp_points"])
    levels = new[["1", "2", "5", "10", "25", "50", "100", "250", "500", "1000"]].to_numpy()
    assert np.isfinite(levels).all() and (np.diff(levels, axis=1) >= -1e-9).all()
    pd.testing.assert_frame_equal(new[list(old)], old)


def test_boundary_water_is_packed_without_loss_and_small():
    """Regression guard: raw boundary water reached 3.6 GB per tile and broke the pipe between processes."""
    rng = np.random.default_rng(0)
    rows, cols = np.nonzero(rng.random((300, 400)) < 0.3)
    vals = rng.integers(-500, 900, len(rows)).astype(np.int32) / 100.0
    for a, b in zip((rows, cols, vals), national_run.unpack_seeds(national_run.pack_seeds(rows, cols, vals))):
        np.testing.assert_array_equal(a, b)
    rows, cols = (x.ravel() for x in np.indices((1000, 1000)))
    packed = national_run.pack_seeds(rows, cols, np.full(rows.size, 2.34))
    assert len(packed[1]) + len(packed[2]) < 24 * rows.size / 100  # raw: 24 bytes a cell


def test_resume_needs_a_complete_first_pass_with_the_same_settings_and_levels(tmp_path):
    spec = dict(SCEN, work_dir=tmp_path, tiles=["N20E086"], return_periods=[1], bounds=["lower"])
    keys = national_run.run_keys(spec)
    lv = pd.DataFrame({f"level_egm2008_m__{n}__{b}": [1.0, 2.0] for n, b in keys})
    with pytest.raises(FileNotFoundError, match="no started run"):
        national_run.check_resumable(spec, lv)
    lv.to_csv(tmp_path / "levels.csv", index=False)
    (tmp_path / "started.json").write_text(json.dumps({k: str(v) for k, v in spec.items()}))
    with pytest.raises(FileNotFoundError, match="not complete"):
        national_run.check_resumable(spec, lv)
    for key in keys:
        for p in (tmp_path / "depth" / f"{key[0]}__{key[1]}" / "N20E086.tif", national_run.surface_path(spec, key, "N20E086")):
            p.parent.mkdir(parents=True, exist_ok=True)
            p.touch()
    national_run.check_resumable(spec, lv)
    with pytest.raises(ValueError, match="different water levels"):
        national_run.check_resumable(spec, lv + 0.01)
    with pytest.raises(ValueError, match="different settings"):
        national_run.check_resumable(dict(spec, halo_deg=0.2), lv)
