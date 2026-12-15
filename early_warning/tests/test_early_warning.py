"""Tests for the rainfall, event and scoring logic of the early warning pilot."""
import pandas as pd
import pytest

from early_warning.events import merge_spells, replay, stage_for, events_frame
from early_warning.rainfall import forecast_rolling_24h, observed_rolling_24h
from early_warning.verify import ensemble_support, make_gate, score, summarise

T0 = pd.Timestamp("2024-11-01 00:00", tz="UTC")
H = lambda h: T0 + pd.Timedelta(hours=h)  # noqa: E731


def _forecast(steps, cumulative, run=T0, site="A", member=0):
    return pd.DataFrame({"site_id": site, "model": "m", "member": member, "run_time": run,
                         "step_h": steps, "tp_mm_since_run_start": cumulative})


def test_forecast_rolling_uses_difference_of_accumulations():
    out = forecast_rolling_24h(_forecast([12, 24, 36, 48], [10.0, 30.0, 70.0, 100.0]))
    got = dict(zip(out["window_end"], out["rain_mm_24h"]))
    # window ending at +24 h starts at step 0, which is zero by definition
    assert got == {H(24): 30.0, H(36): 60.0, H(48): 70.0}
    assert (out["window_end"] - out["window_start"] == pd.Timedelta(hours=24)).all()


def test_forecast_rolling_mixed_three_and_six_hour_steps():
    steps = list(range(3, 145, 3)) + [150, 156]
    out = forecast_rolling_24h(_forecast(steps, [float(s) for s in steps]))  # 1 mm per hour
    assert out["rain_mm_24h"].eq(24.0).all()
    assert H(150) in set(out["window_end"]) and H(156) in set(out["window_end"])


def test_forecast_rolling_drops_windows_with_a_missing_end():
    out = forecast_rolling_24h(_forecast([12, 24, 48], [10.0, 30.0, None]))
    assert list(out["window_end"]) == [H(24)]  # +36 has no start, +48 is missing


def test_forecast_rolling_clips_decoding_noise():
    out = forecast_rolling_24h(_forecast([24, 48], [5.0, 4.99]))
    assert out.loc[out["window_end"] == H(48), "rain_mm_24h"].item() == 0.0


def _hourly(values, site="A"):
    starts = [H(i) for i in range(len(values))]
    return pd.DataFrame({"site_id": site, "interval_start": starts,
                         "interval_end": [s + pd.Timedelta(hours=1) for s in starts], "rain_mm": values})


def test_observed_rolling_sums_24_hours_and_skips_gaps():
    out = observed_rolling_24h(_hourly([1.0] * 30))
    assert out["rain_mm_24h"].eq(24.0).all() and len(out) == 7
    gappy = _hourly([1.0] * 30)
    gappy.loc[10, "rain_mm"] = None
    assert len(observed_rolling_24h(gappy)) == 0  # every 24 h window in 30 h contains hour 10
    dropped = _hourly([1.0] * 60).drop(index=30)  # an absent hour is a gap too
    assert len(observed_rolling_24h(dropped)) == 7 + 6


def test_observed_rolling_rejects_non_hourly_input():
    bad = _hourly([1.0, 1.0])
    bad["interval_end"] = bad["interval_start"] + pd.Timedelta(hours=3)
    with pytest.raises(ValueError):
        observed_rolling_24h(bad)


def _windows(ends_and_mm, site="A", run=T0):
    return pd.DataFrame({"site_id": site, "run_time": run,
                         "window_start": [H(e - 24) for e, _ in ends_and_mm],
                         "window_end": [H(e) for e, _ in ends_and_mm],
                         "rain_mm_24h": [mm for _, mm in ends_and_mm]})


def test_merge_spells_joins_overlaps_and_splits_separate_spells():
    w = _windows([(24, 70), (27, 90), (30, 66), (33, 10), (96, 80), (120, 65)])
    spells = merge_spells(w, 65, by=["site_id", "run_time"])
    assert len(spells) == 2
    first, second = spells.iloc[0], spells.iloc[1]
    assert (first["start"], first["end"], first["peak_mm_24h"], first["n_windows"]) == (H(0), H(30), 90.0, 3)
    assert first["first_window_end"] == H(24) and first["peak_window_start"] == H(3)
    assert (second["start"], second["end"]) == (H(72), H(120))  # touching windows merge; 65 qualifies
    assert merge_spells(_windows([(24, 64.9)]), 65, by=["site_id", "run_time"]).empty


@pytest.mark.parametrize("lead,expected", [(0, "preparation"), (48, "preparation"), (48.1, "outlook"),
                                           (168, "outlook"), (168.1, None)])
def test_stage_boundaries(lead, expected):
    assert stage_for(lead) == expected


def _run_spells(rows):
    return pd.DataFrame(rows, columns=["site_id", "run_time", "start", "end", "peak_mm_24h", "peak_window_start",
                                       "first_window_end", "n_windows"])


def _runs(hours):
    return pd.DataFrame({"run_time": [H(h) for h in hours], "available_time": [H(h + 8) for h in hours]})


def test_replay_one_event_two_notices_and_duplicate_suppression():
    # A spell 5 days out, seen again (shifted 6 h), then within 48 h, then repeated.
    spells = _run_spells([
        ("A", H(0), H(120), H(150), 80.0, H(120), H(144), 3),
        ("A", H(12), H(126), H(156), 90.0, H(126), H(150), 3),
        ("A", H(72), H(120), H(150), 85.0, H(120), H(144), 3),
        ("A", H(84), H(120), H(150), 70.0, H(120), H(144), 3),
    ])
    events, notices = replay(spells, _runs([0, 12, 24, 72, 84]))
    assert len(events) == 1
    assert list(notices["action"]) == ["outlook_flag", "preparation_email"]
    assert list(notices["issued_at"]) == [H(8), H(80)]
    event = events[0]
    assert event.event_id == "A-20241106-1"  # IST date of the first forecast start
    assert (event.runs_flagged, event.runs_not_flagged) == (4, 1)  # the +24 h run dropped it
    assert event.peak_mm_24h == 90.0 and event.preparation_start == H(120)


def test_replay_late_detection_goes_straight_to_preparation_and_separate_events_stay_separate():
    spells = _run_spells([
        ("A", H(0), H(20), H(50), 100.0, H(20), H(44), 3),     # first seen 12 h ahead; starts 01:30 IST on 2 Nov
        ("A", H(0), H(150), H(180), 70.0, H(150), H(174), 3),  # unrelated later spell, same run
        ("B", H(0), H(20), H(50), 100.0, H(20), H(44), 3),     # other site
        ("A", H(0), H(-40), H(4), 99.0, H(-40), H(-16), 3),    # already over when the run arrived
        ("A", H(0), H(200), H(230), 99.0, H(200), H(224), 3),  # starts beyond seven days
    ])
    events, notices = replay(spells, _runs([0]))
    assert sorted(e.event_id for e in events) == ["A-20241102-1", "A-20241107-1", "B-20241102-1"]
    by_event = dict(zip(notices["event_id"], notices["action"]))
    assert by_event == {"A-20241102-1": "preparation_email", "A-20241107-1": "outlook_flag",
                        "B-20241102-1": "preparation_email"}


def test_score_hit_late_miss_and_false_alarm():
    spells = _run_spells([
        ("A", H(0), H(30), H(60), 100.0, H(30), H(54), 3),     # verified, issued H(8)
        ("A", H(0), H(100), H(130), 100.0, H(100), H(124), 3),  # outlook only at H(8)
        ("A", H(96), H(100), H(130), 100.0, H(100), H(124), 3),  # preparation at H(104): after rain reached
        ("A", H(240), H(250), H(280), 100.0, H(250), H(274), 3),  # nothing observed -> false alarm
    ])
    events, _ = replay(spells, _runs([0, 96, 240]))
    ev = events_frame(events)
    observed = pd.DataFrame({"site_id": "A", "start": [H(28), H(98), H(400)], "end": [H(58), H(128), H(430)],
                             "peak_mm_24h": [120.0, 80.0, 70.0],
                             "first_window_end": [H(52), H(103), H(424)]})
    obs_windows = pd.DataFrame({"site_id": "A", "window_start": [H(250)], "window_end": [H(274)], "rain_mm_24h": [12.0]})
    o, n = score(ev, observed, obs_windows, "preparation")
    assert list(o["outcome"]) == ["hit", "late", "miss"]
    assert o.loc[0, "notice_hours"] == 44.0 and o.loc[1, "notice_hours"] == -1.0
    assert dict(zip(n["event_id"], n["outcome"]))["A-20241111-1"] == "false alarm"
    assert n.loc[n["outcome"] == "false alarm", "obs_max_mm_24h"].item() == 12.0
    card = summarise(o, n, ["A"]).iloc[0]
    assert (card["observed_spells"], card["hits"], card["late"], card["misses"], card["notices"], card["false_alarms"]) == (3, 1, 1, 1, 3, 1)
    # scored on any notice, the second spell was flagged in the outlook 95 h ahead
    o_any, _ = score(ev, observed, obs_windows, "any")
    assert list(o_any["outcome"]) == ["hit", "hit", "miss"] and o_any.loc[1, "notice_hours"] == 95.0


def test_ensemble_support_counts_members_inside_event_span():
    ens = pd.DataFrame({"site_id": "A", "run_time": T0, "member": [0, 0, 1, 2, 2],
                        "window_start": [H(24), H(200), H(24), H(36), H(48)],
                        "window_end": [H(48), H(224), H(48), H(60), H(72)],
                        "rain_mm_24h": [70.0, 500.0, 10.0, 64.0, 65.0]})
    events = pd.DataFrame({"event_id": ["E"], "site_id": ["A"], "span_start": [H(30)], "span_end": [H(80)]})
    row = ensemble_support(ens, events, 65).iloc[0]
    assert (row["members_assessed"], row["members_reaching"]) == (3, 2)  # the 500 mm window is outside the span


def _ens(run_hour, member_mm, start=120, site="A"):
    """One 24 h ensemble window per member, starting at ``start``."""
    return pd.DataFrame({"site_id": site, "run_time": H(run_hour), "member": list(range(len(member_mm))),
                         "window_start": H(start), "window_end": H(start + 24), "rain_mm_24h": member_mm})


def test_gate_holds_a_notice_until_enough_members_agree():
    spells = _run_spells([
        ("A", H(0), H(120), H(150), 80.0, H(120), H(144), 3),   # 1 of 4 members: screened out
        ("A", H(12), H(120), H(150), 80.0, H(120), H(144), 3),  # 3 of 4 members: passes
        ("A", H(84), H(120), H(150), 80.0, H(120), H(144), 3),  # no ensemble for this cycle: passes unscreened
    ])
    ens = pd.concat([_ens(0, [70.0, 1.0, 2.0, 3.0]), _ens(12, [70.0, 66.0, 65.0, 3.0])])
    ens_runs = pd.DataFrame({"run_time": [H(0), H(12)], "available_time": [H(9), H(21)]})
    gate = make_gate(ens, ens_runs, threshold_mm=65, min_members=2)
    events, notices = replay(spells, _runs([0, 12, 84]), gate=gate)
    assert len(events) == 1 and events[0].runs_flagged == 3  # tracked from the first run
    assert list(notices["action"]) == ["outlook_flag", "preparation_email"]
    # the outlook flag waits for the second run and for its ensemble (H(21), later than the forecast at H(20))
    assert list(notices["issued_at"]) == [H(21), H(92)]
    assert events[0].first_flag_at == H(21)
    history = pd.DataFrame(events[0].history)
    assert list(history["screened_out"]) == [True, False, False]
    assert list(history["members_reaching"].iloc[:2]) == [1, 3] and pd.isna(history["members_reaching"].iloc[2])


def test_gate_counts_only_windows_near_the_spell():
    ens = pd.concat([_ens(0, [90.0, 90.0], start=120), _ens(0, [90.0, 90.0], start=300)])
    gate = make_gate(ens, pd.DataFrame({"run_time": [H(0)], "available_time": [H(9)]}), 65, 1)
    assert gate("A", H(0), H(126), H(150))["members_reaching"] == 2
    far = gate("A", H(0), H(200), H(224))
    assert (far["members_reaching"], far["members_assessed"], far["passed"]) == (0, 0, False)
    assert gate("B", H(0), H(126), H(150))["passed"] is True  # no ensemble for this site/cycle
