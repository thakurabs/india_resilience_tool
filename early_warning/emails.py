"""Plain-text advisory emails for the pilot's own format.

Nothing is sent from here. Messages are written as ``.eml`` files to
``<EWS_DATA_DIR>/outbox/`` so they can be reviewed or handed to a mail service.
"""
from __future__ import annotations

from email.message import EmailMessage
from pathlib import Path

import pandas as pd

from .config import DATA_DIR, OFFICIAL_LINKS

OUTBOX_DIR = DATA_DIR / "outbox"
IST = "Asia/Kolkata"
DEFAULT_ACTION = "Carry out the first heavy-rain check in your site procedure. (Site action to be agreed.)"


def ist(stamp) -> str:
    """Format a UTC timestamp for readers in India."""
    return pd.Timestamp(stamp).tz_convert(IST).strftime("%a %d %b %Y, %H:%M IST")


def duration(hours: float) -> str:
    """Hours up to three days, then days: 46 -> '46 hours', 142 -> '5.9 days'."""
    return f"{hours / 24:.1f} days" if hours > 72 else f"{hours:.0f} hours"


def _members(notice: dict) -> str:
    if notice.get("members_reaching") is None or pd.isna(notice.get("members_reaching")):
        return "Ensemble support: not available for this forecast."
    return (f"Ensemble support: {int(notice['members_reaching'])} of {int(notice['members_assessed'])} "
            "ECMWF ensemble members reach the threshold around this window.")


def _links() -> str:
    return "\n".join(f"  {name}: {url}" for name, url in OFFICIAL_LINKS.items())


def site_email(notice: dict, site_name: str, threshold_mm: float, first_action: str = "", drill: bool = True) -> tuple[str, str]:
    """Subject and body of a heads-up (outlook) notice or prepare-now (preparation) email for one site.

    Args:
        notice: one row of the replay ``notices`` table.
        drill: mark the message as a drill (always true for hindcast replays).
    """
    prep = notice["action"] == "preparation_email"
    tag = "[DRILL - not a live warning] " if drill else ""
    kind = "Prepare now - heavy rain expected" if prep else "Heads-up - heavy rain possible"
    subject = f"{tag}{kind}: {site_name} ({notice['event_id']})"
    lead = float(notice["lead_hours"])
    when = "under way or starting now" if lead < 1 else f"about {duration(lead)} after this forecast became available"
    lines = [
        ("THIS IS A DRILL using an archived forecast. It is not a live warning.\n" if drill else ""),
        f"To: Site manager, {site_name}",
        f"Site: {site_name}",
        f"Event ID: {notice['event_id']}",
        "",
        f"Forecast rainfall: up to {float(notice['peak_mm_24h']):.0f} mm in 24 hours "
        f"(threshold {threshold_mm:.0f} mm in 24 hours).",
        f"Accumulation window: {ist(notice['window_start'])} to {ist(notice['spell_end'])}.",
        "Rain can start later than the beginning of this window.",
        f"Lead time: the window begins {when}.",
        _members(notice),
        "",
        f"Forecast used: ECMWF IFS, run of {pd.Timestamp(notice['run_time']).strftime('%d %b %Y %H:%M UTC')}, "
        f"issued {ist(notice['issued_at'])}.",
        "",
        ("First action: " + (first_action or DEFAULT_ACTION)) if prep else
        "This is a planning signal. Check staffing, equipment and contractor availability for these dates. "
        "A 'Prepare now' email follows if the forecast holds within 48 hours.",
        "",
        "This is not an official warning. Check official warnings here:",
        _links(),
    ]
    return subject, "\n".join(line for line in lines if line is not None)


def coordinator_email(notices: list[dict], site_names: dict[str, str], threshold_mm: float, drill: bool = True) -> tuple[str, str]:
    """Subject and body of the coordinator message for notices issued together."""
    tag = "[DRILL - not a live warning] " if drill else ""
    ordered = sorted(notices, key=lambda n: pd.Timestamp(n["window_start"]))
    subject = f"{tag}Heavy rain: {len(ordered)} site notice(s) issued"
    lines = ["THIS IS A DRILL using an archived forecast.\n" if drill else "",
             f"Sites flagged at {threshold_mm:.0f} mm in 24 hours, earliest window first:", ""]
    for i, n in enumerate(ordered, 1):
        stage = "PREPARE NOW" if n["action"] == "preparation_email" else "HEADS-UP"
        lines += [f"{i}. {site_names[n['site_id']]} - {stage} ({n['event_id']})",
                  f"   Window: {ist(n['window_start'])} to {ist(n['spell_end'])}; up to {float(n['peak_mm_24h']):.0f} mm in 24 hours.",
                  "   " + _members(n), ""]
    lines += ["Official warnings:", _links()]
    return subject, "\n".join(lines)


def write_eml(name: str, subject: str, body: str, to: str = "test-inbox@example.invalid") -> Path:
    """Write one message to the outbox as an ``.eml`` file and return its path."""
    msg = EmailMessage()
    msg["Subject"], msg["To"], msg["From"] = subject, to, "rain-pilot@example.invalid"
    msg.set_content(body)
    OUTBOX_DIR.mkdir(parents=True, exist_ok=True)
    path = OUTBOX_DIR / f"{name}.eml"
    path.write_bytes(bytes(msg))
    return path
