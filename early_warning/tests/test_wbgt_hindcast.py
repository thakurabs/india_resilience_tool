"""Tests for early_warning.wbgt_hindcast (CHG-1061): request building, ERA5 reshaping, scoring."""
from __future__ import annotations

from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("thermofeel")

from early_warning import wbgt, wbgt_hindcast as hc  # noqa: E402

LAT, LON = 13.0, 80.2


def test_runs_between_are_12utc_inclusive():
    runs = hc.runs_between("2025-03-30", "2025-04-01")
    assert [f"{r:%Y%m%d%H}" for r in runs] == ["2025033012", "2025033112", "2025040112"]


def test_era5_request_one_month_grib_and_area_snaps_outward():
    req = hc.era5_request(pd.Timestamp("2025-07-01"), [33.25, 71.5, 11.0, 95.5], last_day=7)
    assert req["month"] == ["07"] and req["year"] == ["2025"] and req["day"][-1] == "07" and len(req["time"]) == 24
    assert req["data_format"] == "grib" and "total_sky_direct_solar_radiation_at_surface" in req["variable"]
    assert len(hc.era5_request(pd.Timestamp("2025-02-01"), [0, 0, 0, 0])["day"]) == 28
    sites = [SimpleNamespace(latitude=12.9, longitude=77.6), SimpleNamespace(latitude=30.1, longitude=88.3)]
    n, w, s, e = hc.era5_area(sites)
    assert (n, w, s, e) == (30.75, 77.0, 12.25, 89.0) and all((x * 4) % 1 == 0 for x in (n, w, s, e))


def _era5(days=4, kt=0.7, fdir_share=0.6, t_c=34.0, td_c=24.0, sid="X"):
    """Synthetic hourly ERA5 rows: constant weather; ssrd = kt x TOA over each hour; fdir a fixed share."""
    times = pd.date_range("2025-04-14 00:00", periods=days * 24, freq="h", tz="UTC")
    rows = []
    for t in times:
        toa = wbgt.toa_interval_mean_w_m2(LAT, LON, t - pd.Timedelta(hours=1), t)
        for name, v in (("2t", t_c + 273.15), ("2d", td_c + 273.15), ("10u", 3.0), ("10v", 0.0), ("sp", 100_500.0),
                        ("ssrd", kt * toa * 3600.0), ("fdir", fdir_share * kt * toa * 3600.0)):
            rows.append((sid, name, t, v))
    return pd.DataFrame(rows, columns=["site_id", "short_name", "valid_time", "value"])


def test_era5_as_forecast_makes_one_hour_accumulations():
    f = hc.era5_as_forecast(_era5(days=1))
    acc = f[f["short_name"] == "ssrd"]
    assert (acc["end_step"] - acc["start_step"] == 1).all() and (acc["step_type"] == "accum").all()
    inst = f[f["short_name"] == "2t"]
    assert (inst["start_step"] == inst["end_step"]).all() and inst["end_step"].min() == 0


def test_reference_daily_three_variants_agree_on_constant_weather():
    ref = hc.reference_daily(_era5(), {"X": (LAT, LON)})
    full = ref.dropna(subset=["ref_erbs"])
    assert len(full) >= 2 and full[["ref_erbs", "ref_fdir", "ref_3h"]].notna().all().all()
    # 3-hourly thinning of constant weather costs little
    assert (full["ref_3h"] - full["ref_erbs"]).abs().max() < 0.6
    # Liljegren geometry: with the same total sunshine and a high sun, a smaller direct share RAISES
    # WBGT (the globe takes diffuse light over the whole sphere, direct only over its cross-section)
    low_direct = hc.reference_daily(_era5(fdir_share=0.2), {"X": (LAT, LON)}).dropna(subset=["ref_fdir"])
    assert (low_direct["ref_fdir"].to_numpy() > full["ref_fdir"].to_numpy()[:len(low_direct)]).all()
    assert np.allclose(low_direct["ref_erbs"].to_numpy(), full["ref_erbs"].to_numpy()[:len(low_direct)])


def test_score_bias_bands_and_detection():
    rng = np.random.default_rng(0)
    ref = rng.uniform(25, 34, 400)
    paired = pd.DataFrame({"lead": np.repeat([1, 2], 200), "ref_erbs": ref, "wbgt_max_c": ref + 0.5})
    s = hc.score(paired).set_index("lead")
    assert s.loc[1, "bias"] == pytest.approx(0.5) and s.loc[1, "mae"] == pytest.approx(0.5)
    assert s.loc[1, "pod_ge30"] == 1.0 and 0 < s.loc[1, "far_ge30"] < 0.2  # +0.5 only adds false alarms
    assert 0.5 < s.loc[1, "band_agree"] < 1.0 and s.loc[1, "band_within_one"] == 1.0
    assert s.loc[2, "q50_diff"] == pytest.approx(0.5, abs=0.05)
    empty = hc.score(paired.assign(ref_erbs=np.nan))
    assert empty.empty


def test_markdown_helper():
    md = hc._md(pd.DataFrame({"a": [1], "b": ["x"]}))
    assert md.splitlines() == ["| a | b |", "|---|---|", "| 1 | x |"]
