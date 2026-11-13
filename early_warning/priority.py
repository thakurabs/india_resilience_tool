"""Rank sites for the current-forecast page (CHG-0846).

Tiers, most urgent first:

* ``prepare``  - the main forecast has a qualifying 24-hour window (>= threshold) that
  starts within ``PREPARATION_HOURS`` of the forecast being available, and enough
  ensemble members agree (the same screen as the replay).
* ``headsup``  - as above, but the window starts within ``OUTLOOK_HOURS``.
* ``watch``    - display only, no email: either a main-forecast window that the ensemble
  screen holds back, or at least ``WATCH_MIN_FRACTION`` of ensemble members reach the
  threshold in some window starting within ``OUTLOOK_HOURS``.
* ``clear``    - none of the above.

Within a tier, sites with more agreeing ensemble members come first, then the earlier
window, then the heavier main-forecast peak. Day-by-day totals (24 hours ending at each
00 UTC, i.e. 05:30 IST) are produced for display only; tiers use rolling 24-hour windows
exactly as the replay does.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field

import pandas as pd

from .config import OPERATING_MIN_MEMBERS, THRESHOLD_MM_24H, WATCH_MIN_FRACTION
from .events import MATCH_TOLERANCE, OUTLOOK_HOURS, PREPARATION_HOURS
from .rainfall import forecast_rolling_24h

TIER_ORDER = {"prepare": 0, "headsup": 1, "watch": 2, "clear": 3}
#: Members of the 2024 ensemble the replay screen was tuned on.
SCREEN_REFERENCE_MEMBERS = 51


@dataclass
class SitePriority:
    """Assessment of one site for one forecast."""

    site_id: str
    tier: str
    reason: str
    members_reaching: int          # members with any qualifying window starting within OUTLOOK_HOURS
    members_assessed: int
    screen_members: int            # members agreeing near the main-forecast window (0 if none)
    window_start: pd.Timestamp | None   # earliest relevant qualifying window (main, else ensemble)
    peak_main_mm: float            # highest main-forecast 24-hour total within OUTLOOK_HOURS + 24 h
    days: list[dict] = field(default_factory=list)
    rank: int = 0


def members_needed(assessed: int, reference_needed: int = OPERATING_MIN_MEMBERS,
                   reference_total: int = SCREEN_REFERENCE_MEMBERS) -> int:
    """Scale the replay's screening level (10 of 51) to the members actually available."""
    return max(1, math.ceil(reference_needed / reference_total * assessed - 1e-9))


def daily_totals(oper: pd.DataFrame, ens: pd.DataFrame, site_id: str, threshold: float = THRESHOLD_MM_24H) -> list[dict]:
    """Rain per day (24 h ending at each 00 UTC) for display: main forecast, wet end, members at threshold."""
    def per_day(frame: pd.DataFrame) -> pd.DataFrame:
        w = forecast_rolling_24h(frame)
        return w[w["window_end"].dt.hour == 0]

    main = per_day(oper[oper["site_id"] == site_id]).set_index("window_end")["rain_mm_24h"]
    e = per_day(ens[ens["site_id"] == site_id])
    days = []
    for end, grp in e.groupby("window_end"):
        days.append({"start": end - pd.Timedelta(hours=24), "end": end,
                     "main_mm": round(float(main.get(end, float("nan"))), 1),
                     "wet_end_mm": round(float(grp["rain_mm_24h"].quantile(0.9)), 1),
                     "members": int((grp["rain_mm_24h"] >= threshold).sum()),
                     "assessed": int(grp["rain_mm_24h"].notna().sum())})
    return days


def assess(oper: pd.DataFrame, ens: pd.DataFrame, available_at: pd.Timestamp, site_ids: list[str],
           threshold: float = THRESHOLD_MM_24H, watch_fraction: float = WATCH_MIN_FRACTION) -> list[SitePriority]:
    """Assess and rank sites from one main forecast and one ensemble of the same cycle.

    Args:
        oper, ens: archive rows (``site_id, model, member, run_time, step_h, tp_mm_since_run_start``).
        available_at: when the forecast could first be used (UTC); leads are measured from it.
        site_ids: sites to assess; a site with no ensemble rows is assessed on the main forecast alone.

    Returns:
        Ranked list, rank 1 first.
    """
    ow = forecast_rolling_24h(oper)
    ew = forecast_rolling_24h(ens)
    horizon = available_at + pd.Timedelta(hours=OUTLOOK_HOURS)
    out = []
    for site in site_ids:
        o = ow[ow["site_id"] == site]
        e = ew[ew["site_id"] == site]
        assessed = int(e["member"].nunique())
        in_range_o = o[(o["window_start"] >= available_at) & (o["window_start"] <= horizon)]
        in_range_e = e[(e["window_start"] >= available_at) & (e["window_start"] <= horizon)]
        peak = float(in_range_o["rain_mm_24h"].max()) if len(in_range_o) else 0.0
        q_e = in_range_e[in_range_e["rain_mm_24h"] >= threshold]
        reaching = int(q_e["member"].nunique())
        q_o = in_range_o[in_range_o["rain_mm_24h"] >= threshold]
        screen, start = 0, None
        if len(q_o):
            first = q_o.iloc[0]
            start = first["window_start"]
            last_end = q_o["window_end"].max()
            near = e[(e["rain_mm_24h"] >= threshold) & (e["window_end"] >= start - MATCH_TOLERANCE)
                     & (e["window_start"] <= last_end + MATCH_TOLERANCE)]
            screen = int(near["member"].nunique())
            lead_h = (start - available_at) / pd.Timedelta(hours=1)
            passes = assessed == 0 or screen >= members_needed(assessed)
            if passes:
                tier = "prepare" if lead_h <= PREPARATION_HOURS else "headsup"
                reason = f"main forecast reaches {threshold:.0f} mm in 24 h; {screen} of {assessed} ensemble forecasts agree"
            else:
                tier = "watch"
                reason = (f"main forecast reaches {threshold:.0f} mm in 24 h, but only {screen} of {assessed} "
                          "ensemble forecasts agree, so no email is sent")
        elif assessed and reaching / assessed >= watch_fraction - 1e-9:
            tier = "watch"
            start = q_e.groupby("member")["window_start"].min().median()
            reason = f"{reaching} of {assessed} ensemble forecasts reach {threshold:.0f} mm in 24 h; the main forecast stays below"
        else:
            tier = "clear"
            reason = "no heavy rain expected in the next 7 days"
        out.append(SitePriority(site, tier, reason, reaching, assessed, screen, start, round(peak, 1),
                                daily_totals(oper, ens, site, threshold)))
    far = pd.Timestamp.max.tz_localize("UTC")
    out.sort(key=lambda p: (TIER_ORDER[p.tier], -(p.members_reaching / p.members_assessed if p.members_assessed else 0),
                            p.window_start if p.window_start is not None else far, -p.peak_main_mm))
    for i, p in enumerate(out, 1):
        p.rank = i
    return out
