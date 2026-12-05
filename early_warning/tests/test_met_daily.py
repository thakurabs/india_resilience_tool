"""Daily weather products and the 15-day fetch plan (CHG-1015, CHG-1016)."""
from __future__ import annotations

import math
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import pytest

from early_warning import fetch_current
from early_warning.ecmwf_open import parse_steps
from early_warning.met_daily import (bulletin_weather, compass16, daily_weather, deaccumulate, drying_class, et0_fao56, member_summary,
                                     rh_from_dewpoint, sat_vapour_pressure_kpa, wind_2m, wind_from_components)


def test_et0_matches_fao56_example_18():
    """Brussels, 6 July (FAO-56 Example 18): ET0 = 3.9 mm/day."""
    ea = (sat_vapour_pressure_kpa(12.3) * 0.84 + sat_vapour_pressure_kpa(21.5) * 0.63) / 2
    assert ea == pytest.approx(1.409, abs=0.002)
    u2 = float(wind_2m(10 / 3.6))
    assert u2 == pytest.approx(2.078, abs=0.005)
    et0 = et0_fao56(21.5, 12.3, float(ea), u2, 22.07, 50 + 48 / 60, 187, 100.1, elevation_m=100)
    assert et0 == pytest.approx(3.9, abs=0.05)
    # elevation derived from the pressure gives the same answer
    assert et0_fao56(21.5, 12.3, float(ea), u2, 22.07, 50.8, 187, 100.1) == pytest.approx(et0, abs=0.01)


def test_et0_nan_input_gives_nan():
    assert math.isnan(et0_fao56(30, 20, float("nan"), 2, 20, 17, 100, 100))


def test_humidity_and_wind_helpers():
    assert float(rh_from_dewpoint(25.0, 25.0)) == pytest.approx(100.0)
    assert float(rh_from_dewpoint(30.0, 20.0)) == pytest.approx(55.2, abs=0.3)
    speed, direction = wind_from_components([0.0, -5.0, 3.0], [-5.0, 0.0, 3.0])
    assert speed[0] == pytest.approx(5.0)
    assert direction[0] == pytest.approx(0.0)    # blowing toward south = from north
    assert direction[1] == pytest.approx(90.0)   # blowing toward west = from east
    assert direction[2] == pytest.approx(225.0)  # toward north-east = from south-west
    assert [compass16(d) for d in (0, 11.2, 11.3, 90, 225, 359)] == ["N", "N", "NNE", "E", "SW", "N"]
    assert compass16(float("nan")) is None


def test_deaccumulate_noaa_buckets_and_ecmwf_running_total():
    noaa = pd.DataFrame({"start_step": [0, 0, 6, 6], "end_step": [3, 6, 9, 12], "step_type": "avg",
                         "value": [100.0, 200.0, 50.0, 50.0]})
    parts = deaccumulate(noaa)
    assert parts[["start_step", "end_step"]].values.tolist() == [[0, 3], [3, 6], [6, 9], [9, 12]]
    assert parts["total"].tolist() == pytest.approx([1.08e6, 3.24e6, 0.54e6, 0.54e6])
    ecmwf = pd.DataFrame({"start_step": 0, "end_step": [3, 6, 12], "step_type": "accum", "value": [1e6, 3e6, 8e6]})
    assert deaccumulate(ecmwf)["total"].tolist() == pytest.approx([1e6, 2e6, 5e6])


def _synthetic(run: pd.Timestamp, last_h: int = 48, radiation: bool = True) -> pd.DataFrame:
    rows = []

    def add(name, step_type, start, end, value):
        rows.append({"model": "ifs_oper_sfc", "site_id": "S1", "member": 0, "run_time": run, "short_name": name,
                     "type_of_level": "heightAboveGround", "step_type": step_type, "start_step": start,
                     "end_step": end, "value": value, "valid_time": run + pd.Timedelta(hours=end)})

    for h in range(3, last_h + 1, 3):
        add("2t", "instant", h, h, 300.0)
        add("2d", "instant", h, h, 290.0)
        add("10u", "instant", h, h, -5.0)
        add("10v", "instant", h, h, 0.0)
        add("sp", "instant", h, h, 100000.0)
        add("mx2t3", "max", h - 3, h, 305.0 if h == 9 else 301.0)
        add("mn2t3", "min", h - 3, h, 293.0 if h == 21 else 299.0)
        add("10fg", "max", h - 1, h, 9.0)
        if radiation:
            add("ssrd", "accum", 0, h, 20e6 * h / 24)
    return pd.DataFrame(rows)


def test_daily_weather_full_day_values():
    run = pd.Timestamp("2026-11-25T00:00Z")
    out = daily_weather(_synthetic(run), {"S1": 17.4})
    assert len(out) == 2
    d1 = out.iloc[0]
    assert d1["day_end"] == run + pd.Timedelta(days=1)
    assert d1["tmax_c"] == pytest.approx(305 - 273.15)
    assert d1["tmin_c"] == pytest.approx(293 - 273.15)
    assert d1["rh_mean_pct"] == pytest.approx(float(rh_from_dewpoint(26.85, 16.85)))
    assert d1["ea_kpa"] == pytest.approx(float(sat_vapour_pressure_kpa(16.85)))
    assert d1["wind_mean_ms"] == pytest.approx(5.0)
    assert d1["wind_dir_deg"] == pytest.approx(90.0) and d1["wind_dir_compass"] == "E"
    assert d1["gust_max_ms"] == pytest.approx(9.0)
    assert d1["rs_mj_m2"] == pytest.approx(20.0) and d1["rs_hours"] == 24
    assert d1["pressure_kpa"] == pytest.approx(100.0)
    assert 2.0 < d1["et0_mm"] < 8.0


def test_daily_weather_incomplete_days_have_no_et0():
    run = pd.Timestamp("2026-11-25T12:00Z")  # 12 UTC run: the first day holds only 12 h
    out = daily_weather(_synthetic(run, last_h=36), {"S1": 17.4})
    assert out.iloc[0]["rs_hours"] == 12 and math.isnan(out.iloc[0]["et0_mm"])
    assert not math.isnan(out.iloc[1]["et0_mm"])
    no_rad = daily_weather(_synthetic(pd.Timestamp("2026-11-25T00:00Z"), radiation=False), {"S1": 17.4})
    assert no_rad["et0_mm"].isna().all() and no_rad["tmax_c"].notna().all()
    unknown_site = daily_weather(_synthetic(run, last_h=36), {})
    assert unknown_site["et0_mm"].isna().all()


def test_daily_weather_empty_and_all_nan():
    assert daily_weather(pd.DataFrame(), {}).empty
    f = _synthetic(pd.Timestamp("2026-11-25T00:00Z"))
    f["value"] = np.nan
    out = daily_weather(f, {"S1": 17.4})
    assert out[["tmax_c", "rh_mean_pct", "wind_mean_ms", "et0_mm"]].isna().all().all()


def test_member_summary_quantiles():
    run = pd.Timestamp("2026-11-25T00:00Z")
    frames = []
    for m, t in enumerate([300.0, 302.0, 304.0]):
        f = _synthetic(run)
        f["model"], f["member"] = "gefs", m
        f.loc[f["short_name"] == "mx2t3", "value"] = t
        frames.append(f)
    s = member_summary(daily_weather(pd.concat(frames), {"S1": 17.4}), ["tmax_c"])
    d1 = s.iloc[0]
    assert d1["members"] == 3
    assert d1["tmax_c_p50"] == pytest.approx(302 - 273.15)
    assert d1["tmax_c_p10"] < d1["tmax_c_p50"] < d1["tmax_c_p90"]


def test_fetch_plan_reaches_15_days_and_gefs_switches_grid():
    steps = parse_steps(fetch_current.STEPS)
    assert steps[-1] == 360 and steps[:48] == list(range(3, 145, 3)) and len(steps) == 84
    jobs = fetch_current.noaa_jobs(datetime(2026, 11, 25, 12, tzinfo=timezone.utc), steps)
    gefs = [j for j in jobs if j[0] == "gefs"]
    assert len(gefs) == 31 * 84 and sum(j[0] == "gfs" for j in jobs) == 84
    for model, member, script, file, dir_, h, variables in gefs:
        if h <= fetch_current.GEFS_0P25_LAST_H:
            assert "0p25s" in script and "pgrb2sp25" in dir_ and "var_GUST" in variables
        else:
            assert "0p50a" in script and file.endswith(f"pgrb2a.0p50.f{h:03d}") and "var_GUST" not in variables
    assert {"var_TMP", "var_RH", "var_DSWRF", "var_PRES", "lev_2_m_above_ground"} <= set(fetch_current.NOAA_VARS)
    assert {"2t", "2d", "ssrd", "sp", "10u", "10v"} <= fetch_current.SFC_PARAMS["oper"][0]


def test_drying_class_bands_and_rain_does_not_override():
    """CHG-1057: Low < 2, Moderate 2-4, High 4-6, Very high >= 6 mm/day; a boundary takes the upper class."""
    assert [drying_class(x) for x in (0.0, 1.99, 2.0, 3.99, 4.0, 5.99, 6.0, 9.0)] == [
        "Low", "Low", "Moderate", "Moderate", "High", "High", "Very high", "Very high"]
    assert drying_class(float("nan")) is None and drying_class(float("nan"), rain_chance=0.8) is None
    assert drying_class(6.0, rain_chance=0.9) == "Very high"            # rain no longer forces a class
    assert drying_class(1.0, rain_chance=0.9) == "Low"


def test_ecmwf_step_falls_back_to_the_other_mirror(monkeypatch):
    """CHG-1020/1021: both streams start on Google; a failure there retries the step on AWS."""
    from early_warning.ecmwf_open import FetchError

    assert fetch_current.MIRROR == {"oper": "google", "enfo": "google"}
    calls = []

    def fake_from(run, stream, h, params, suffix, mirror):
        calls.append(mirror)
        if mirror == "google":
            raise FetchError("HTTP 503")
        return [], {"step_h": h, "host": mirror, "last_modified": "Tue, 24 Nov 2026 19:40:00 GMT"}

    monkeypatch.setattr(fetch_current, "_ecmwf_step_from", fake_from)
    run = datetime(2026, 11, 24, 12, tzinfo=timezone.utc)
    _, info = fetch_current._ecmwf_step(run, "oper", 114, {"tp"}, "")
    assert calls == ["google", "aws"] and info["host"] == "aws"

    calls.clear()
    monkeypatch.setattr(fetch_current, "_ecmwf_step_from",
                        lambda *a: (_ for _ in ()).throw(FetchError("down")) if not calls.append(a[-1]) else None)
    with pytest.raises(FetchError):
        fetch_current._ecmwf_step(run, "enfo", 6, {"tp"}, "")  # both mirrors tried, then the step fails
    assert calls == ["google", "aws"]


def test_publication_time_reads_aws_and_gives_up_quietly(monkeypatch):
    class R:
        def __init__(self, code):
            self.status_code, self.headers = code, {"Last-Modified": "Tue, 24 Nov 2026 19:40:00 GMT"}

    answers = iter([R(503), R(200)])
    monkeypatch.setattr(fetch_current.requests, "head", lambda url, timeout: next(answers))
    monkeypatch.setattr(fetch_current.time, "sleep", lambda s: None)
    run = datetime(2026, 11, 24, 12, tzinfo=timezone.utc)
    assert fetch_current.publication_time(run, "oper", 360) == "Tue, 24 Nov 2026 19:40:00 GMT"
    monkeypatch.setattr(fetch_current.requests, "head", lambda url, timeout: R(503))
    assert fetch_current.publication_time(run, "oper", 360, tries=2) is None


def test_bulletin_weather_takes_humidity_and_et0_from_ecmwf_only():
    """CHG-1022 regression guard: GEFS (GFS-based, too dry in the north) never feeds humidity or ET0."""
    run = pd.Timestamp("2026-11-25T00:00Z")
    ifs = daily_weather(_synthetic(run), {"S1": 28.6})
    frames = []
    for m in range(3):
        f = _synthetic(run)
        f["model"], f["member"] = "gefs", m
        f.loc[f["short_name"] == "2d", "value"] = 250.0  # absurdly dry members
        frames.append(f)
    gefs = daily_weather(pd.concat(frames), {"S1": 28.6})
    chance = pd.DataFrame({"site_id": "S1", "day_end": [run + pd.Timedelta(days=2)], "rain_chance": [0.8]})
    b = bulletin_weather(ifs, gefs, chance)
    assert b["rh_mean_pct"].tolist() == pytest.approx(ifs["rh_mean_pct"].tolist())
    assert b["et0_mm"].tolist() == pytest.approx(ifs["et0_mm"].tolist(), nan_ok=True)
    assert not any(c.startswith("gefs_rh") or c.startswith("gefs_et0") or c.startswith("gefs_ea") for c in b.columns)
    assert b["gefs_members"].iloc[0] == 3 and "gefs_tmax_c_p90" in b
    assert b["drying"].iloc[1] == drying_class(b["et0_mm"].iloc[1])     # CHG-1057: rain does not override
    with pytest.raises(ValueError):
        bulletin_weather(gefs.assign(model="gefs"))



def test_cloud_pct_is_the_daytime_mean_of_total_cloud_cover():
    """CHG-1035: tcc (0-1) at 03, 06, 09, 12 UTC averaged as %, other hours ignored."""
    run = pd.Timestamp("2026-11-27T12:00Z")
    rows = []
    # steps 15-24 from a 12 UTC run = 03-12 UTC on the 28th (daytime); 27-36 = evening and night
    for h, v in ((15, 0.2), (18, 0.4), (21, 0.6), (24, 0.8), (27, 1.0), (30, 1.0), (33, 1.0), (36, 1.0)):
        rows.append({"model": "ifs_oper_sfc", "site_id": "S1", "member": 0, "run_time": run, "short_name": "tcc",
                     "units": "(0 - 1)", "step_type": "instant", "start_step": h, "end_step": h,
                     "valid_time": run + pd.Timedelta(hours=h), "value": v})
    out = daily_weather(pd.DataFrame(rows), {"S1": 13.0})
    day = out[out["day_end"] == pd.Timestamp("2026-11-29T00:00Z")]
    assert day["cloud_pct"].iloc[0] == pytest.approx(50.0)   # mean of 0.2, 0.4, 0.6, 0.8; night cloud ignored
    no_tcc = daily_weather(pd.DataFrame(rows).assign(short_name="2t"), {"S1": 13.0})
    assert no_tcc["cloud_pct"].isna().all()
