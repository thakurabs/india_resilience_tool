"""Source identity, temporal semantics and missing-data checks for new providers."""
import json
from datetime import datetime, timezone

import eccodes
import pandas as pd
import pytest

from early_warning import build_page, cmorph_subset, fetch_observations, gfs, replay, tigge
from early_warning.sites import Site

SITE = Site("GUM", "Gummidipoondi", "Tamil Nadu", 13.417504, 80.109967)
RUN = datetime(2026, 11, 11, tzinfo=timezone.utc)


def _point(value="18.57", units="mm/hr", stamp="2024-11-30T04:00:00Z", lat="13.375"):
    return (f'time,latitude[unit="degrees_north"],longitude[unit="degrees_east"],cmorph[unit="{units}"]\n'
            f'{stamp},{lat},80.125,{value}\n')


def test_cmorph_point_keeps_units_time_cell_and_missing_values():
    when = datetime(2024, 11, 30, 4, tzinfo=timezone.utc)
    row = cmorph_subset.parse_point_csv(_point(), when, SITE)
    assert row["rain_mm"] == 18.57 and row["grid_lat"] == 13.375
    assert row["interval_end"] - row["interval_start"] == pd.Timedelta(hours=1)
    assert pd.isna(cmorph_subset.parse_point_csv(_point("NaN"), when, SITE)["rain_mm"])
    assert pd.isna(cmorph_subset.parse_point_csv(_point("-999"), when, SITE)["rain_mm"])
    for text in [_point(units="mm/day"), _point(stamp="2024-11-30T05:00:00Z"), _point(lat="14.875"), ""]:
        with pytest.raises(ValueError):
            cmorph_subset.parse_point_csv(text, when, SITE)


def _message(param, value, start=0, end=24):
    gid = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
    try:
        for key, val in {"centre": "kwbc", "paramId": param, "dataDate": 20261111, "dataTime": 0,
                         "Ni": 2, "Nj": 2, "latitudeOfFirstGridPointInDegrees": 13.5,
                         "longitudeOfFirstGridPointInDegrees": 80., "latitudeOfLastGridPointInDegrees": 13.25,
                         "longitudeOfLastGridPointInDegrees": 80.25, "iDirectionIncrementInDegrees": .25,
                         "jDirectionIncrementInDegrees": .25}.items():
            eccodes.codes_set(gid, key, val)
        if param == 228228:
            eccodes.codes_set(gid, "stepType", "accum")
            eccodes.codes_set(gid, "startStep", start)
        eccodes.codes_set(gid, "endStep", end)
        eccodes.codes_set_values(gid, [value] * 4)
        return eccodes.codes_get_message(gid)
    finally:
        eccodes.codes_release(gid)


def _payload(rain=12.):
    return b"".join([_message(228228, 999., start=18), _message(228228, rain),
                     _message(165, 3.), _message(166, 4.), _message(260065, 6.)])


def test_gfs_uses_run_accumulation_not_shorter_precipitation_interval():
    row = gfs.decode_subset(_payload(), RUN, 24, [SITE])[0]
    assert row["tp_mm_since_run_start"] == 12.
    assert row["wind_speed_ms"] == 5. and row["gust_ms"] == 6.
    with pytest.raises(ValueError, match="requested forecast run"):
        gfs.decode_subset(_payload(), RUN, 36, [SITE])
    with pytest.raises(ValueError, match="Truncated"):
        gfs.decode_subset(_payload()[:-1], RUN, 24, [SITE])
    with pytest.raises(ValueError, match="Duplicate"):
        gfs.decode_subset(_payload() + _message(165, 1.), RUN, 24, [SITE])
    with pytest.raises(ValueError, match="lacks fields"):
        gfs.decode_subset(b"", RUN, 24, [SITE])


def test_gfs_box_and_snapshot_respect_scope_and_absent_sites():
    with pytest.raises(ValueError):
        gfs.request_params(RUN, 24, [])
    params = gfs.request_params(RUN, 24, [SITE])
    assert params["leftlon"] <= SITE.longitude <= params["rightlon"]
    assert params["bottomlat"] <= SITE.latitude <= params["toplat"]
    frame = pd.DataFrame(gfs.decode_subset(_payload(), RUN, 24, [SITE]))
    missing = Site("MISSING", "Missing site", "State", 13.5, 80.25)
    result = gfs.build_snapshot(frame, [SITE, missing], RUN)
    assert result["sites"][0]["peak_mm_24h"] == 12.
    assert result["sites"][1]["peak_mm_24h"] is None
    assert result["issues_notices"] is False
    with pytest.raises(ValueError, match="nonempty"):
        gfs.build_snapshot(frame.iloc[:0], [SITE], RUN)
    frame["tp_mm_since_run_start"] = float("nan")
    result = gfs.build_snapshot(frame, [SITE], RUN)
    assert result["sites"][0]["peak_mm_24h"] is None


def test_cmorph_extension_preserves_complete_old_sites(monkeypatch, tmp_path):
    day = pd.Timestamp("2024-11-30", tz="UTC")
    original = pd.DataFrame([{"site_id": "OLD", "interval_start": day + pd.Timedelta(hours=h),
                              "interval_end": day + pd.Timedelta(hours=h + 1), "rain_mm": float("nan")} for h in range(24)])
    folder = tmp_path / "source=cmorph"
    folder.mkdir()
    path = folder / "day=20241130.parquet"
    original.to_parquet(path, index=False)
    calls = []

    def hourly(when, sites, provider):
        calls.extend(s.site_id for s in sites)
        return [{"site_id": s.site_id, "interval_start": when, "interval_end": when + pd.Timedelta(hours=1),
                 "rain_mm": 1.} for s in sites]

    monkeypatch.setattr(fetch_observations, "OBS_DIR", tmp_path)
    monkeypatch.setattr(fetch_observations, "load_sites", lambda: [Site(s, s, "State", 13., 80.) for s in ["OLD", "NEW"]])
    monkeypatch.setattr(fetch_observations, "cmorph_hour", hourly)
    assert fetch_observations.fetch_cmorph("2024-11-30", "2024-11-30") == 0
    saved = pd.read_parquet(path)
    assert calls == ["NEW"] * 24
    assert len(saved) == 48 and saved.loc[saved.site_id == "OLD", "rain_mm"].isna().all()
    assert fetch_observations.fetch_cmorph("2024-11-30", "2024-11-30") == 0
    assert len(calls) == 24


def test_failed_cmorph_extension_keeps_old_archive(monkeypatch, tmp_path):
    folder = tmp_path / "source=cmorph"
    folder.mkdir()
    path = folder / "day=20241130.parquet"
    pd.DataFrame({"site_id": ["OLD"], "interval_start": [pd.Timestamp("2024-11-30", tz="UTC")],
                  "interval_end": [pd.Timestamp("2024-11-30T01:00", tz="UTC")], "rain_mm": [2.]}).to_parquet(path)
    before = path.read_bytes()
    monkeypatch.setattr(fetch_observations, "OBS_DIR", tmp_path)
    monkeypatch.setattr(fetch_observations, "load_sites", lambda: [SITE])

    def fail(*_args):
        raise RuntimeError("source unavailable")

    monkeypatch.setattr(fetch_observations, "cmorph_hour", fail)
    assert fetch_observations.fetch_cmorph("2024-11-30", "2024-11-30") == 1
    assert path.read_bytes() == before


def test_cmorph_rejects_invalid_fetch_scope():
    for kwargs in [{"threads": 0}, {"provider": "unknown"}]:
        with pytest.raises(ValueError):
            fetch_observations.fetch_cmorph("2024-11-30", "2024-11-30", **kwargs)
    with pytest.raises(ValueError, match="precedes"):
        fetch_observations.fetch_cmorph("2024-12-01", "2024-11-30")


def test_tigge_preparation_does_not_claim_access_or_replay_adoption(tmp_path):
    result = tigge.prepare(tmp_path)
    assert result["status"] == "awaiting_ecds_account_and_licence_acceptance"
    assert result["access_delay_hours"] == 48 and result["adopted_for_replay"] is False
    request = json.loads((tmp_path / "perturbed_forecast.json").read_text())
    assert request["origin"] == "ecmwf" and request["leadtime_hour"] == ["12", "24", "36", "48"]
    assert "area" in request and request["forecast_type"] == "perturbed_forecast"


def test_tigge_sample_gate_requires_all_members_and_matching_grid(monkeypatch, tmp_path):
    blobs, reference = [], []
    for member in range(51):
        for step in tigge.STEPS:
            gid = eccodes.codes_new_from_message(_message(228228, 12., end=step))
            try:
                eccodes.codes_set(gid, "centre", "ecmf")
                eccodes.codes_set(gid, "productDefinitionTemplateNumber", 11)
                eccodes.codes_set(gid, "number", member)
                eccodes.codes_set(gid, "paramId", 228)
                eccodes.codes_set(gid, "dataDate", 20241130)
                eccodes.codes_set(gid, "startStep", 0)
                eccodes.codes_set(gid, "endStep", step)
                eccodes.codes_set_values(gid, [.012] * 4)
                blobs.append(eccodes.codes_get_message(gid))
            finally:
                eccodes.codes_release(gid)
            reference.append({"site_id": "GUM", "member": member, "step_h": step,
                              "tp_mm_since_run_start": 12., "grid_lat": 13.5, "grid_lon": 80.})
    sample = tmp_path / "sample.grib2"
    sample.write_bytes(b"".join(blobs))
    frame = pd.DataFrame(reference)
    monkeypatch.setattr(tigge.pd, "read_parquet", lambda _path: frame)
    result = tigge.validate([sample], tmp_path / "result")
    assert result["status"] == "sample_parity_passed" and result["points_checked"] == 204
    assert result["adopted_for_replay"] is False
    frame.loc[0, "grid_lat"] = 13.25
    assert tigge.validate([sample], tmp_path / "result")["status"] == "sample_parity_failed"
    sample.write_bytes(b"".join(blobs[:-1]))
    with pytest.raises(ValueError, match="exactly all 51"):
        tigge.validate([sample], tmp_path / "result")


def test_gfs_page_loader_keeps_nulls_and_converts_times(monkeypatch, tmp_path):
    (tmp_path / "gfs").mkdir()
    frame = pd.DataFrame(gfs.decode_subset(_payload(), RUN, 24, [SITE]))
    snapshot = gfs.build_snapshot(frame, [SITE], RUN)
    (tmp_path / "gfs" / "status.json").write_text(json.dumps(snapshot))
    monkeypatch.setattr(build_page, "DATA_DIR", tmp_path)
    result = build_page.build_gfs()
    assert result["run_ms"] == int(pd.Timestamp(RUN).timestamp() * 1000)
    assert result["sites"][0]["rain"][0][1] == 12.


def test_replay_excludes_absent_partial_and_all_nan_forecast_sites():
    second = pd.Timestamp(RUN) + pd.Timedelta(hours=12)
    runs = pd.DataFrame({"run_time": [RUN, second]})
    forecast = pd.DataFrame({"site_id": ["A", "A", "PARTIAL", "NAN", "NAN"],
                             "run_time": [RUN, second, RUN, RUN, second],
                             "tp_mm_since_run_start": [0., 1000., 1., float("nan"), float("nan")]})
    assert replay.eligible_replay_sites(forecast, runs, ["A", "PARTIAL", "NAN", "ABSENT"]) == ["A"]
    assert replay.eligible_replay_sites(forecast.iloc[:0], runs, ["A"]) == []
    assert replay.eligible_replay_sites(forecast, runs.iloc[:0], ["A"]) == []
