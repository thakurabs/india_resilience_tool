"""Tests for early_warning.wbgt (CHG-1060): daily peak outdoor WBGT from forecast tables."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("thermofeel")

from early_warning import wbgt as w  # noqa: E402

LAT, LON = 13.0, 80.2  # Chennai area
RUN = pd.Timestamp("2026-04-14 12:00", tz="UTC")


def _frame(t_c=34.0, td_c=24.0, wind=3.0, sp_pa=100_500.0, kt=0.7, last_h=240, run=RUN, member=0,
           drop: set[str] = frozenset(), mx6: float | None = None) -> pd.DataFrame:
    """A 12 UTC ECMWF-like long table: 3-hourly to 144 h, 6-hourly to ``last_h``; constant
    weather and ssrd accumulating at ``kt`` times the TOA flux. ``mx6`` adds a 6 h maximum
    temperature (deg C) at every 6-hourly step after 144 h."""
    steps = list(range(3, 145, 3)) + list(range(150, last_h + 1, 6))
    rows, acc = [], 0.0
    prev = 0
    for h in steps:
        start, end = run + pd.Timedelta(hours=prev), run + pd.Timedelta(hours=h)
        acc += kt * w.toa_interval_mean_w_m2(LAT, LON, start, end) * (h - prev) * 3600.0
        valid = run + pd.Timedelta(hours=h)
        for name, value, stype, s0 in (("2t", t_c + 273.15, "instant", h), ("2d", td_c + 273.15, "instant", h),
                                       ("10u", wind, "instant", h), ("10v", 0.0, "instant", h),
                                       ("sp", sp_pa, "instant", h), ("ssrd", acc, "accum", 0)):
            if name not in drop:
                rows.append({"short_name": name, "step_type": stype, "start_step": s0, "end_step": h,
                             "valid_time": valid, "value": value, "site_id": "X", "member": member})
        if mx6 is not None and h > 144:
            rows.append({"short_name": "mx2t6", "step_type": "max", "start_step": h - 6, "end_step": h,
                         "valid_time": valid, "value": mx6 + 273.15, "site_id": "X", "member": member})
        prev = h
    return pd.DataFrame(rows)


def test_liljegren_matches_recorded_reference_values():
    # values recorded for thermofeel 2.3.0 in the outdoor WBGT work (1013 hPa)
    got = w.liljegren_wbgt_c([40.0, 33.0, 28.0], [20.0, 75.0, 80.0], [1013.0] * 3, [2.0, 2.0, 1.5],
                             [900.0, 800.0, 0.0], [0.78, 0.70, 0.0], [0.95, 0.90, 0.0])
    assert got == pytest.approx([32.15, 34.73, 25.88], abs=0.01)
    assert got[0] < 40.0 and got[1] > 33.0  # dry heat below Ta, humid sun above Ta


def test_band_edges_and_missing():
    # five bands, revised 2026-12-02 (ISO 7243 / US military heat categories): 25 / 28 / 30 / 32
    assert [w.wbgt_band(v) for v in (24.99, 25.0, 27.99, 28.0, 29.99, 30.0, 31.99, 32.0, 40.0)] == \
        ["Low", "Moderate", "Moderate", "High", "High", "Very high", "Very high", "Extreme", "Extreme"]
    assert w.wbgt_band(float("nan")) is None and w.wbgt_band(None) is None


def test_solar_geometry_and_erbs():
    night = pd.DatetimeIndex(["2026-04-14 18:30"], tz="UTC")  # midnight IST
    noon = pd.DatetimeIndex(["2026-04-14 06:50"], tz="UTC")   # near local solar noon at 80.2 E
    assert w.cos_solar_zenith(LAT, LON, night)[0] == 0.0
    assert w.cos_solar_zenith(LAT, LON, noon)[0] > 0.99  # sun nearly overhead in mid-April at 13 N
    k = np.linspace(0.0, 1.0, 201)
    d = w.erbs_diffuse_fraction(k)
    assert ((d >= 0) & (d <= 1)).all() and d[0] == 1.0 and d[-1] == 0.165


def test_interval_shaping_keeps_the_interval_energy():
    start, end = pd.Timestamp("2026-04-15 03:00", tz="UTC"), pd.Timestamp("2026-04-15 06:00", tz="UTC")
    mean_flux, mean_toa = 600.0, w.toa_interval_mean_w_m2(LAT, LON, start, end)
    fine = pd.date_range(start + pd.Timedelta(seconds=30), end, freq="min")
    shaped = mean_flux * w.toa_w_m2(w.cos_solar_zenith(LAT, LON, fine), fine) / mean_toa
    assert shaped.mean() == pytest.approx(mean_flux, rel=2e-3)


def test_days_one_to_six_reported_later_days_dropped():
    d = w.daily_wbgt(w.hourly_wbgt(_frame(), LAT, LON))
    ok = d[d["wbgt_max_c"].notna()]
    # 12 UTC run: day ending 15 Apr 00 UTC is partial; the next six days are complete and 3-hourly
    assert list(ok["day_end"].dt.strftime("%d")) == ["16", "17", "18", "19", "20", "21"]
    later = d[d["day_end"] > ok["day_end"].max()]
    assert later["wbgt_max_c"].isna().all()
    assert set(later["wbgt_reason"]) <= {"forecast steps more than 3 h apart in daytime", "partial day"}
    assert d.iloc[0]["wbgt_reason"] == "partial day"
    # constant weather: the peak follows the sun, around midday IST, and sits above the shade value
    assert set(ok["wbgt_peak_ist"]) <= {"11:00", "12:00", "13:00", "14:00"}
    assert ok["wbgt_max_c"].between(31.0, 37.0).all() and ok["wbgt_band"].isin(["High", "Very high", "Extreme"]).all()


def test_more_sun_and_humidity_raise_wbgt_wind_lowers_it():
    peak = lambda **kw: w.daily_wbgt(w.hourly_wbgt(_frame(last_h=60, **kw), LAT, LON))["wbgt_max_c"].max()
    base = peak()
    assert peak(kt=0.3) < base < peak(kt=0.75)
    assert peak(td_c=18.0) < base < peak(td_c=27.0)
    assert peak(wind=6.0) < base


def test_night_hours_have_no_sun_and_humidity_capped():
    h = w.hourly_wbgt(_frame(last_h=36, td_c=40.0), LAT, LON)  # dew point above T -> RH capped
    night = h[h["cossza"] == 0.0]
    assert len(night) and (night["ssrd_w_m2"] == 0.0).all() and (night["fdir"] == 0.0).all()
    assert (h["rh_pct"] <= 100.0).all()
    assert pd.to_datetime(h["time"]).dt.minute.eq(30).all()  # whole IST hours


def test_wrong_units_are_caught_not_silent():
    # sp in hPa instead of Pa -> ~10 hPa: thermofeel returns a finite, wrong WBGT, so the input range check must stop it
    with pytest.raises(w.WbgtError, match="pressure_hpa outside"):
        w.hourly_wbgt(_frame(last_h=36, sp_pa=1005.0), LAT, LON)
    with pytest.raises(w.WbgtError, match="t_c outside"):  # temperature already in deg C, not K
        w.hourly_wbgt(_frame(last_h=36, t_c=34.0 - 273.15, td_c=24.0 - 273.15), LAT, LON)


def test_solver_nan_rate_guard(monkeypatch):
    monkeypatch.setattr(w, "liljegren_wbgt_c", lambda *a: np.full(len(a[0]), np.nan))
    with pytest.raises(w.WbgtError, match="non-finite"):
        w.hourly_wbgt(_frame(last_h=36), LAT, LON)


def test_missing_inputs_give_nan_days_not_fills():
    no_rad = w.daily_wbgt(w.hourly_wbgt(_frame(last_h=60, drop={"ssrd"}), LAT, LON))
    assert no_rad["wbgt_max_c"].isna().all() and set(no_rad["wbgt_reason"]) <= {"missing inputs in daylight", "partial day"}
    assert w.hourly_wbgt(_frame(drop={"2t"}), LAT, LON).empty
    assert w.daily_wbgt(pd.DataFrame()).empty
    assert w.site_daily_wbgt(pd.DataFrame(), {"X": (LAT, LON)}).empty


def test_site_daily_wbgt_per_site_and_member():
    f = pd.concat([_frame(last_h=60, member=0), _frame(last_h=60, member=1, td_c=26.0)], ignore_index=True)
    d = w.site_daily_wbgt(f, {"X": (LAT, LON)})
    assert list(d.columns) == w.DAILY_COLUMNS and set(d["member"]) == {0, 1}
    by = d.dropna(subset=["wbgt_max_c"]).groupby("member")["wbgt_max_c"].max()
    assert by[1] > by[0]
    assert w.site_daily_wbgt(f, {"OTHER": (LAT, LON)}).empty  # unknown site skipped


def test_day7_reported_only_with_six_hour_max_and_flagged():
    # without mx2t6 day 7 (6-hourly) stays blank; with it, day 7 gets a value and a note
    plain = w.daily_wbgt(w.hourly_wbgt(_frame(last_h=186), LAT, LON))
    d7 = plain[plain["day_end"].dt.strftime("%d") == "22"].iloc[0]
    assert np.isnan(d7["wbgt_max_c"]) and "apart in daytime" in d7["wbgt_reason"]
    pinned = w.daily_wbgt(w.hourly_wbgt(_frame(last_h=186, mx6=36.0), LAT, LON))
    p7 = pinned[pinned["day_end"].dt.strftime("%d") == "22"].iloc[0]
    assert np.isfinite(p7["wbgt_max_c"]) and p7["wbgt_note"] == w.PINNED_NOTE and p7["wbgt_band"]
    # days 1-6 unchanged and unflagged
    first6 = pinned[pinned["day_end"].dt.strftime("%d").isin(["16", "17", "18", "19", "20", "21"])]
    assert first6["wbgt_note"].isna().all()
    assert np.allclose(first6["wbgt_max_c"], plain[plain["day_end"].isin(first6["day_end"])]["wbgt_max_c"])


def test_pin_raises_the_afternoon_and_never_lowers_it():
    base = w.hourly_inputs(_frame(last_h=186), LAT, LON)
    hot = w.hourly_inputs(_frame(last_h=186, mx6=38.0), LAT, LON)
    cool = w.hourly_inputs(_frame(last_h=186, mx6=30.0), LAT, LON)  # below the straight line: no pin point
    t = pd.to_datetime(base["time"])
    at = (t.dt.strftime("%d %H:%M") == "21 07:30").to_numpy()  # 13:00 IST on day 7
    assert hot.loc[at, "t_c"].iloc[0] > base.loc[at, "t_c"].iloc[0] + 2.0
    assert cool.loc[at, "t_c"].iloc[0] == pytest.approx(base.loc[at, "t_c"].iloc[0])
    assert hot.loc[at, "pinned"].iloc[0] and not hot["pinned"].iloc[:100].any()


def test_six_hour_max_accepted_under_either_eccodes_name():
    f = _frame(last_h=186, mx6=36.0)
    f.loc[f["short_name"] == "mx2t6", "short_name"] = "max_2t"  # name from another eccodes version
    d = w.daily_wbgt(w.hourly_wbgt(f, LAT, LON))
    assert np.isfinite(d[d["day_end"].dt.strftime("%d") == "22"]["wbgt_max_c"].iloc[0])
