"""Tests for the current-forecast priority tiers and ranking (CHG-0846)."""
from __future__ import annotations

import pandas as pd

from early_warning.priority import assess, daily_totals, members_needed

RUN = pd.Timestamp("2026-11-12 00:00", tz="UTC")
AVAILABLE = RUN + pd.Timedelta(hours=8)
STEPS = list(range(3, 193, 3))


def accumulation(site: str, member: int, model: str, bursts: list[tuple[int, float]]) -> list[dict]:
    """Rows of run-accumulated rain: each burst puts ``mm`` evenly into the 24 h ending at step ``end``."""
    rows, total = [], 0.0
    for step in STEPS:
        for end, mm in bursts:
            if end - 24 < step <= end:
                total += mm / 8.0
        rows.append({"site_id": site, "model": model, "member": member, "run_time": RUN, "step_h": step,
                     "tp_mm_since_run_start": total})
    return rows


def frames(spec: dict[str, dict]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """spec[site] = {"main": bursts, "wet_members": n, "wet": bursts, "members": total}."""
    oper, ens = [], []
    for site, s in spec.items():
        oper += accumulation(site, 0, "ifs_oper", s.get("main", []))
        for m in range(1, s.get("members", 50) + 1):
            ens += accumulation(site, m, "ifs_ens", s.get("wet", []) if m <= s.get("wet_members", 0) else [])
    return pd.DataFrame(oper), pd.DataFrame(ens)


def by_site(result):
    return {p.site_id: p for p in result}


def test_members_needed_scales_the_replay_screen():
    assert members_needed(51) == 10
    assert members_needed(50) == 10
    assert members_needed(31) == 7
    assert members_needed(0) == 1


def test_tiers_follow_lead_time_screen_and_watch_fraction():
    spec = {
        "PREP": {"main": [(48, 90.0)], "wet_members": 20, "wet": [(48, 90.0)]},      # window starts 24 h after run
        "HEAD": {"main": [(120, 80.0)], "wet_members": 15, "wet": [(120, 80.0)]},    # starts ~4 days ahead
        "HELD": {"main": [(48, 90.0)], "wet_members": 3, "wet": [(48, 90.0)]},       # screen fails -> watch
        "ENSW": {"main": [], "wet_members": 6, "wet": [(144, 100.0)]},               # 6/50 >= 10 % -> watch
        "LOW": {"main": [], "wet_members": 4, "wet": [(144, 100.0)]},                # 4/50 < 10 % -> clear
        "DRY": {"main": [], "wet_members": 0},
    }
    oper, ens = frames(spec)
    r = by_site(assess(oper, ens, AVAILABLE, list(spec)))
    assert r["PREP"].tier == "prepare" and r["PREP"].screen_members == 20
    assert r["HEAD"].tier == "headsup"
    assert r["HELD"].tier == "watch" and "no email" in r["HELD"].reason
    assert r["ENSW"].tier == "watch" and r["ENSW"].members_reaching == 6
    assert r["LOW"].tier == "clear" and r["LOW"].members_reaching == 4
    assert r["DRY"].tier == "clear" and r["DRY"].window_start is None


def test_ranking_orders_tier_then_agreement_then_time_then_peak():
    spec = {
        "W_FEW_SOON": {"wet_members": 5, "wet": [(72, 90.0)]},
        "W_MANY_LATE": {"wet_members": 9, "wet": [(168, 90.0)]},
        "W_FEW_LATE": {"wet_members": 5, "wet": [(168, 90.0)]},
        "CLEAR_WETTER": {"main": [(72, 40.0)]},
        "CLEAR_DRIER": {"main": [(72, 10.0)]},
        "PREP": {"main": [(48, 90.0)], "wet_members": 20, "wet": [(48, 90.0)]},
    }
    oper, ens = frames(spec)
    order = [p.site_id for p in assess(oper, ens, AVAILABLE, list(spec))]
    assert order == ["PREP", "W_MANY_LATE", "W_FEW_SOON", "W_FEW_LATE", "CLEAR_WETTER", "CLEAR_DRIER"]


def test_windows_before_availability_do_not_count():
    # rain in the 24 h ending at step 6 started before the forecast was available (step 8)
    oper, ens = frames({"PAST": {"main": [(6, 120.0)], "wet_members": 30, "wet": [(6, 120.0)]}})
    (p,) = assess(oper, ens, AVAILABLE, ["PAST"])
    assert p.tier == "clear"


def test_main_forecast_alone_decides_without_ensemble():
    oper, _ = frames({"SOLO": {"main": [(48, 90.0)]}})
    empty = pd.DataFrame(columns=["site_id", "model", "member", "run_time", "step_h", "tp_mm_since_run_start"])
    empty = empty.astype({"run_time": "datetime64[us, UTC]", "step_h": int, "member": int, "tp_mm_since_run_start": float})
    (p,) = assess(oper, empty, AVAILABLE, ["SOLO"])
    assert p.tier == "prepare" and p.members_assessed == 0


def test_daily_totals_use_days_ending_at_00_utc():
    oper, ens = frames({"S": {"main": [(48, 72.0)], "wet_members": 7, "wet": [(48, 80.0)]}})
    days = daily_totals(oper, ens, "S")
    assert [d["end"].hour for d in days] == [0] * len(days)
    day2 = next(d for d in days if d["end"] == RUN + pd.Timedelta(hours=48))
    assert day2["main_mm"] == 72.0 and day2["members"] == 7 and day2["assessed"] == 50


def test_accumulation_from_gfs_and_gefs_style_messages():
    from early_warning.rainfall import accumulation_from_messages

    base = {"site_id": "S", "run_time": RUN}
    gfs = [  # run-accumulated messages, plus a redundant interval message that must not double count
        {**base, "model": "gfs", "member": 0, "start_step": 0, "end_step": 3, "value": 1.0},
        {**base, "model": "gfs", "member": 0, "start_step": 0, "end_step": 6, "value": 4.0},
        {**base, "model": "gfs", "member": 0, "start_step": 6, "end_step": 9, "value": 2.0},
        {**base, "model": "gfs", "member": 0, "start_step": 0, "end_step": 9, "value": 6.0},
    ]
    gefs = [  # 6-hourly resetting buckets: (0,3], (0,6], (6,9], (6,12]; (12,15] is missing its chain start
        {**base, "model": "gefs", "member": 1, "start_step": 0, "end_step": 3, "value": 1.0},
        {**base, "model": "gefs", "member": 1, "start_step": 0, "end_step": 6, "value": 3.0},
        {**base, "model": "gefs", "member": 1, "start_step": 6, "end_step": 9, "value": 2.0},
        {**base, "model": "gefs", "member": 1, "start_step": 6, "end_step": 12, "value": 5.0},
        {**base, "model": "gefs", "member": 1, "start_step": 13, "end_step": 15, "value": 9.0},
    ]
    acc = accumulation_from_messages(pd.DataFrame(gfs + gefs))
    g = acc[acc["model"] == "gfs"].set_index("step_h")["tp_mm_since_run_start"].to_dict()
    e = acc[acc["model"] == "gefs"].set_index("step_h")["tp_mm_since_run_start"].to_dict()
    assert g == {3: 1.0, 6: 4.0, 9: 6.0}
    assert e == {3: 1.0, 6: 3.0, 9: 5.0, 12: 8.0}
