"""Turn qualifying 24-hour windows into site events and replay them run by run.

Vocabulary:
    spell  - consecutive/overlapping qualifying windows in ONE forecast run (or in
             the observed record), merged into one interval.
    event  - a spell tracked ACROSS runs under one stable event ID.
    stage  - "preparation" when the spell starts within 48 h of the forecast
             becoming available, "outlook" when it starts 48 h to 7 days ahead.

Not handled here (left out of the demonstration): withdrawal and material-change
notices. A run that no longer shows an open event is counted, not announced.
"""
from __future__ import annotations

from dataclasses import dataclass, field

import pandas as pd

PREPARATION_HOURS = 48
OUTLOOK_HOURS = 168
#: Spells in successive runs are the same event if they overlap after allowing
#: this much shift in timing between runs.
MATCH_TOLERANCE = pd.Timedelta(hours=12)
IST = "Asia/Kolkata"


def merge_spells(windows: pd.DataFrame, threshold_mm: float, by: list[str]) -> pd.DataFrame:
    """Merge qualifying windows that overlap or touch into spells.

    Args:
        windows: rows with ``window_start, window_end, rain_mm_24h`` plus ``by``.
        threshold_mm: a window qualifies when ``rain_mm_24h >= threshold_mm``.
        by: grouping columns (e.g. site and run).

    Returns:
        One row per spell: ``by`` columns, ``start, end, peak_mm_24h,
        peak_window_start, first_window_end, n_windows``.
    """
    cols = by + ["start", "end", "peak_mm_24h", "peak_window_start", "first_window_end", "n_windows"]
    hits = windows[windows["rain_mm_24h"] >= threshold_mm]
    rows = []
    for keys, group in hits.groupby(by, sort=True):
        keys = keys if isinstance(keys, tuple) else (keys,)
        current: list[pd.Series] = []
        end = None
        for _, w in group.sort_values("window_start").iterrows():
            if current and w["window_start"] > end:
                rows.append(_spell(keys, current))
                current = []
            end = w["window_end"] if not current else max(end, w["window_end"])
            current.append(w)
        if current:
            rows.append(_spell(keys, current))
    return pd.DataFrame(rows, columns=cols)


def _spell(keys: tuple, members: list[pd.Series]) -> list:
    peak = max(members, key=lambda w: w["rain_mm_24h"])
    return [*keys, members[0]["window_start"], max(w["window_end"] for w in members), float(peak["rain_mm_24h"]),
            peak["window_start"], members[0]["window_end"], len(members)]


def stage_for(lead_hours: float) -> str | None:
    """Stage for a spell that starts ``lead_hours`` after the forecast is available."""
    if lead_hours <= PREPARATION_HOURS:
        return "preparation"
    if lead_hours <= OUTLOOK_HOURS:
        return "outlook"
    return None


@dataclass
class Event:
    """One site event tracked across forecast runs."""

    event_id: str
    site_id: str
    start: pd.Timestamp
    end: pd.Timestamp
    first_flag_at: pd.Timestamp | None = None
    first_outlook_at: pd.Timestamp | None = None
    first_preparation_at: pd.Timestamp | None = None
    preparation_start: pd.Timestamp | None = None
    preparation_end: pd.Timestamp | None = None
    span_start: pd.Timestamp | None = None
    span_end: pd.Timestamp | None = None
    peak_mm_24h: float = 0.0
    runs_flagged: int = 0
    runs_not_flagged: int = 0
    history: list[dict] = field(default_factory=list)


def replay(run_spells: pd.DataFrame, runs: pd.DataFrame, gate=None) -> tuple[list[Event], pd.DataFrame]:
    """Replay forecast runs in the order they became available.

    Args:
        run_spells: output of :func:`merge_spells` grouped by ``site_id, run_time``.
        runs: one row per run with ``run_time, available_time``; includes runs
            with no spell, so that a disappearing event can be counted.
        gate: optional ensemble screen, ``gate(site_id, run_time, start, end)``
            returning ``{"passed", "members_reaching", "members_assessed",
            "available_time"}``. A spell that fails the screen is still tracked
            under its event but issues no notice; a later run can pass. A notice
            that waits for the ensemble is issued when the ensemble is available.

    Returns:
        (events, notices). ``notices`` has one row per message that would be
        issued: the first outlook flag and the first preparation email of each
        event. Repeat detections of an event issue nothing.
    """
    events: list[Event] = []
    notices: list[dict] = []
    counters: dict[tuple[str, str], int] = {}
    sites = sorted(run_spells["site_id"].unique())
    for run in runs.sort_values("available_time").itertuples():
        now = run.available_time
        spells = run_spells[run_spells["run_time"] == run.run_time]
        for site_id in sites:
            open_events = [e for e in events if e.site_id == site_id and e.end > now]
            seen: set[str] = set()
            for spell in spells[spells["site_id"] == site_id].sort_values("start").itertuples():
                if spell.end <= now:
                    continue  # entirely in the past when the forecast arrived
                lead_h = max(0.0, (spell.start - now).total_seconds() / 3600)
                stage = stage_for(lead_h)
                if stage is None:
                    continue
                event = next((e for e in open_events
                              if spell.start <= e.end + MATCH_TOLERANCE and spell.end >= e.start - MATCH_TOLERANCE), None)
                if event is None:
                    day = spell.start.tz_convert(IST).strftime("%Y%m%d")
                    counters[(site_id, day)] = counters.get((site_id, day), 0) + 1
                    event = Event(f"{site_id}-{day}-{counters[(site_id, day)]}", site_id, spell.start, spell.end,
                                  span_start=spell.start, span_end=spell.end)
                    events.append(event)
                    open_events.append(event)
                event.start, event.end = spell.start, spell.end
                event.span_start, event.span_end = min(event.span_start, spell.start), max(event.span_end, spell.end)
                event.peak_mm_24h = max(event.peak_mm_24h, spell.peak_mm_24h)
                if event.event_id not in seen:
                    event.runs_flagged += 1
                    seen.add(event.event_id)
                support = gate(site_id, run.run_time, spell.start, spell.end) if gate else None
                passed = support is None or support["passed"]
                issue_at = now
                if support is not None and support.get("available_time") is not None:
                    issue_at = max(now, support["available_time"])
                action = None
                if passed and stage == "outlook" and event.first_outlook_at is None and event.first_preparation_at is None:
                    event.first_outlook_at, action = issue_at, "outlook_flag"
                if stage == "preparation" and (passed or event.first_preparation_at is not None):
                    event.preparation_start = min(event.preparation_start or spell.start, spell.start)
                    event.preparation_end = max(event.preparation_end or spell.end, spell.end)
                    if event.first_preparation_at is None:
                        event.first_preparation_at, action = issue_at, "preparation_email"
                if action and event.first_flag_at is None:
                    event.first_flag_at = issue_at
                record = {"event_id": event.event_id, "site_id": site_id, "run_time": run.run_time, "issued_at": issue_at,
                          "stage": stage, "lead_hours": round(lead_h, 1), "window_start": spell.start,
                          "first_window_end": spell.first_window_end, "spell_end": spell.end,
                          "peak_mm_24h": round(spell.peak_mm_24h, 1), "action": action,
                          "screened_out": not passed,
                          "members_reaching": None if support is None else support["members_reaching"],
                          "members_assessed": None if support is None else support["members_assessed"]}
                event.history.append(record)
                if action:
                    notices.append(record)
            for event in open_events:
                if event.event_id not in seen:
                    event.runs_not_flagged += 1
    return events, pd.DataFrame(notices)


def events_frame(events: list[Event]) -> pd.DataFrame:
    """Flatten events (without their per-run history) into a table."""
    cols = ["event_id", "site_id", "span_start", "span_end", "first_flag_at", "first_outlook_at",
            "first_preparation_at", "preparation_start", "preparation_end", "peak_mm_24h", "runs_flagged",
            "runs_not_flagged"]
    return pd.DataFrame([{c: getattr(e, c) for c in cols} for e in events], columns=cols)
