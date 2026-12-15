"""Score replayed events against observed rainfall spells.

Definitions used in the scorecard:
    observed spell - overlapping observed 24-hour windows at or above the threshold.
        ``reached_at`` is the end of the first such window: the moment the
        24-hour total first reached the threshold.
    hit   - an observed spell overlapped by an event's notice interval, where the
            notice was issued before ``reached_at``. Notice hours = ``reached_at``
            minus issue time.
    late  - overlapped, but the notice was issued at or after ``reached_at``.
    miss  - an observed spell with no overlapping notice at all.
    false alarm - a notice whose interval overlaps no observed spell.
"""
from __future__ import annotations

import pandas as pd


def _overlaps(a_start, a_end, b_start, b_end) -> bool:
    return a_start < b_end and b_start < a_end


def score(events: pd.DataFrame, observed: pd.DataFrame, obs_windows: pd.DataFrame, stage: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Match notices of one stage to observed spells.

    Args:
        events: table from :func:`early_warning.events.events_frame`.
        observed: observed spells (``site_id, start, end, peak_mm_24h, first_window_end``).
        obs_windows: observed 24-hour windows, used to report what actually fell
            during a false alarm.
        stage: ``"preparation"`` scores preparation emails over the interval they
            covered; ``"any"`` scores the first notice of any kind over the whole
            interval the event was ever forecast for.

    Returns:
        (observed_scored, notices_scored)
    """
    if stage == "preparation":
        issued, start, end = "first_preparation_at", "preparation_start", "preparation_end"
    elif stage == "any":
        issued, start, end = "first_flag_at", "span_start", "span_end"
    else:
        raise ValueError(f"Unknown stage {stage!r}")
    alerts = events.dropna(subset=[issued])

    obs_rows = []
    for o in observed.itertuples():
        matches = [a for a in alerts[alerts["site_id"] == o.site_id].itertuples()
                   if _overlaps(getattr(a, start), getattr(a, end), o.start, o.end)]
        row = {"site_id": o.site_id, "obs_start": o.start, "obs_end": o.end, "reached_at": o.first_window_end,
               "obs_peak_mm_24h": round(o.peak_mm_24h, 1), "outcome": "miss", "event_id": None,
               "issued_at": None, "notice_hours": None}
        if matches:
            first = min(matches, key=lambda a: getattr(a, issued))
            notice = (o.first_window_end - getattr(first, issued)).total_seconds() / 3600
            row.update(outcome="hit" if notice > 0 else "late", event_id=first.event_id,
                       issued_at=getattr(first, issued), notice_hours=round(notice, 1))
        obs_rows.append(row)

    alert_rows = []
    for a in alerts.itertuples():
        a_start, a_end = getattr(a, start), getattr(a, end)
        hit = any(_overlaps(a_start, a_end, o.start, o.end) for o in observed[observed["site_id"] == a.site_id].itertuples())
        inside = obs_windows[(obs_windows["site_id"] == a.site_id) & (obs_windows["window_end"] > a_start)
                             & (obs_windows["window_start"] < a_end)]
        alert_rows.append({"event_id": a.event_id, "site_id": a.site_id, "issued_at": getattr(a, issued),
                           "interval_start": a_start, "interval_end": a_end,
                           "forecast_peak_mm_24h": round(a.peak_mm_24h, 1),
                           "obs_max_mm_24h": round(float(inside["rain_mm_24h"].max()), 1) if len(inside) else None,
                           "outcome": "verified" if hit else ("false alarm" if len(inside) else "no observed data")})
    cols_o = ["site_id", "obs_start", "obs_end", "reached_at", "obs_peak_mm_24h", "outcome", "event_id", "issued_at", "notice_hours"]
    cols_a = ["event_id", "site_id", "issued_at", "interval_start", "interval_end", "forecast_peak_mm_24h", "obs_max_mm_24h", "outcome"]
    return pd.DataFrame(obs_rows, columns=cols_o), pd.DataFrame(alert_rows, columns=cols_a)


def summarise(observed_scored: pd.DataFrame, notices_scored: pd.DataFrame, site_ids: list[str]) -> pd.DataFrame:
    """Counts per site: observed spells, hits, late, misses, notices, false alarms."""
    rows = []
    for site in site_ids:
        o = observed_scored[observed_scored["site_id"] == site]
        n = notices_scored[notices_scored["site_id"] == site]
        hits = o[o["outcome"] == "hit"]
        rows.append({"site_id": site, "observed_spells": len(o), "hits": len(hits),
                     "late": int((o["outcome"] == "late").sum()), "misses": int((o["outcome"] == "miss").sum()),
                     "notices": len(n), "false_alarms": int((n["outcome"] == "false alarm").sum()),
                     "median_notice_hours": float(hits["notice_hours"].astype(float).median()) if len(hits) else None})
    return pd.DataFrame(rows)


def ensemble_support(ens_windows: pd.DataFrame, events: pd.DataFrame, threshold_mm: float) -> pd.DataFrame:
    """Per event and ensemble run: members with a qualifying window inside the event span.

    A member is assessed if it has at least one 24-hour window overlapping the
    span the event was forecast for; it is counted if any such window reaches
    the threshold.
    """
    rows = []
    for e in events.itertuples():
        sub = ens_windows[(ens_windows["site_id"] == e.site_id) & (ens_windows["window_end"] > e.span_start)
                          & (ens_windows["window_start"] < e.span_end)]
        for run_time, group in sub.groupby("run_time"):
            per_member = group.groupby("member")["rain_mm_24h"].max()
            rows.append({"event_id": e.event_id, "site_id": e.site_id, "run_time": run_time,
                         "members_assessed": int(per_member.size),
                         "members_reaching": int((per_member >= threshold_mm).sum()),
                         "median_member_max_mm_24h": round(float(per_member.median()), 1)})
    return pd.DataFrame(rows, columns=["event_id", "site_id", "run_time", "members_assessed", "members_reaching",
                                       "median_member_max_mm_24h"])


def make_gate(ens_windows: pd.DataFrame, ens_runs: pd.DataFrame, threshold_mm: float, min_members: int,
              tolerance: pd.Timedelta = pd.Timedelta(hours=12)):
    """Build the ensemble screen used by :func:`early_warning.events.replay`.

    A spell passes when at least ``min_members`` members of the ensemble run of
    the SAME cycle have a 24-hour window reaching the threshold that overlaps
    the spell (widened by ``tolerance`` each side, because the ensemble archive
    is 12-hourly and timing differs between members).

    If no ensemble run exists for that cycle the spell passes unscreened, with
    member counts left empty: the deterministic forecast still drives notices
    when the ensemble is missing.

    Args:
        ens_windows: ensemble 24-hour windows (``site_id, run_time, member, ...``).
        ens_runs: ``run_time, available_time`` of the ensemble runs.
    """
    by_key = {key: group for key, group in ens_windows.groupby(["site_id", "run_time"])}
    available = dict(zip(ens_runs["run_time"], ens_runs["available_time"]))

    def gate(site_id: str, run_time: pd.Timestamp, start: pd.Timestamp, end: pd.Timestamp) -> dict:
        group = by_key.get((site_id, run_time))
        if group is None:
            return {"passed": True, "members_reaching": None, "members_assessed": None, "available_time": None}
        inside = group[(group["window_end"] > start - tolerance) & (group["window_start"] < end + tolerance)]
        per_member = inside.groupby("member")["rain_mm_24h"].max()
        reaching = int((per_member >= threshold_mm).sum())
        return {"passed": reaching >= min_members, "members_reaching": reaching,
                "members_assessed": int(per_member.size), "available_time": available[run_time]}

    return gate
