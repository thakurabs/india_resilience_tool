"""Daily delivery report for the operator: who got each IWM site's forecast, and when (CHG-1207).

Replaces the operator's own copy of every site email (one email per site a day) with one email after
the daily send:

1. **Delivered**: one row per IWM site: the forecast day, each address the site's bulletin went to,
   and the time Gmail accepted it (IST), read from ``outbox/<run>/sent.json``. An address on the
   contact list with no record is shown as *not sent*; a site with no contacts says so.
2. **Forecast, IWM sites**: one row per site: day 1 rain (chance and likely range), high/low, heat
   (WBGT band), wind and gust, rain chance for days 1-7 as coloured cells (dry < 20 %, possible
   20-49 %, likely >= 50 %, the bulletin's classes), a heavy-rain marker, and days 8-14 in one line.

The daily job sends it to ``config.OPERATOR_EMAIL`` straight after the site emails, also when that
send stopped part-way, so the report shows what did and did not go out.

Examples:
    python -m early_warning.delivery_report --run 2026121812            # write the HTML preview, nothing sent
    python -m early_warning.delivery_report --run 2026121812 --send     # email it to the operator
"""
from __future__ import annotations

import argparse
import html
import sys
from email.message import EmailMessage
from pathlib import Path
from typing import Any

import pandas as pd

from .bulletin import OUTBOX_DIR

IST = "Asia/Kolkata"
#: The units covered by the report (``units.csv`` ``unit_type``).
UNIT_TYPE = "IWM"
#: Rain-chance classes, as in the bulletin: (lower bound, label, cell colour, text colour).
CHANCE_CLASSES = ((0.5, "likely", "#185abc", "#ffffff"), (0.2, "possible", "#c9dcf5", "#1b3a66"),
                  (0.0, "dry", "#ffffff", "#8a7a6b"))


def _ist(utc: str) -> pd.Timestamp:
    return pd.Timestamp(utc).tz_convert(IST)


def deliveries(run: str, contacts: dict[str, list[str]], units: list, outbox: Path = OUTBOX_DIR) -> list[dict[str, Any]]:
    """One entry per covered site: ``site_id``, ``label``, ``sent`` [(address, IST time)] for every address in
    the send log, ``missing`` [address] on the contact list with no record."""
    from .mailer import _sent

    log = _sent(outbox / run)
    out = []
    for u in sorted((u for u in units if u.unit_type == UNIT_TYPE), key=lambda u: u.label):
        prefix = f"{u.site_id}|"
        sent = [(k[len(prefix):], _ist(v["utc"])) for k, v in log.items() if k.startswith(prefix)]
        done = {a.lower() for a, _ in sent}
        if u.site_id in log:  # a bare site key from before CHG-1031b: sent to everyone listed
            sent += [(a, _ist(log[u.site_id]["utc"])) for a in contacts.get(u.site_id, []) if a.lower() not in done]
            done = {a.lower() for a, _ in sent}
        missing = [a for a in contacts.get(u.site_id, []) if a.lower() not in done]
        out.append({"site_id": u.site_id, "label": u.label, "sent": sorted(sent, key=lambda s: s[1]),
                    "missing": missing})
    return out


def _chance_cell(chance: float, heavy: bool) -> str:
    if chance != chance:
        return '<td style="padding:4px 2px;text-align:center;color:#8a7a6b">—</td>'
    _, label, bg, fg = next(c for c in CHANCE_CLASSES if chance >= c[0])
    mark = "⚠" if heavy else ""
    return (f'<td bgcolor="{bg}" title="{label}" style="padding:4px 2px;text-align:center;font-size:11.5px;'
            f'color:{fg};border:1px solid #ebe0cf;min-width:30px">{chance * 100:.0f}{mark}</td>')


def report_html(run: str, days: pd.DataFrame, units: list, contacts: dict[str, list[str]],
                outbox: Path = OUTBOX_DIR) -> tuple[str, str]:
    """(subject, HTML) of the delivery report for one run."""
    from .bulletin_html import FONT, HEAD, INK, MUTED, RULE, STRIPE

    rows = deliveries(run, contacts, units, outbox)
    d1 = days[days["day_no"] == 1]
    day1 = pd.Timestamp(d1["day_start"].iloc[0]) if len(d1) else None
    when = f"{day1:%d %b %Y}" if day1 is not None else run
    with_contacts = [r for r in rows if r["sent"] or r["missing"]]
    complete = [r for r in with_contacts if not r["missing"]]
    n_emails = sum(len(r["sent"]) for r in rows)
    n_missing = sum(len(r["missing"]) for r in rows)
    subject = (f"Forecast delivery {when}: {len(complete)}/{len(with_contacts)} IWM sites delivered "
               f"({n_emails} emails)" + (f", ⚠️ {n_missing} not sent" if n_missing else ""))

    h2 = lambda t: f'<h2 style="font-size:15px;margin:22px 0 8px;padding-bottom:4px;border-bottom:2px solid {RULE}">{t}</h2>'  # noqa: E731
    th = lambda t, a="left": f'<th align="{a}" bgcolor="{HEAD}" style="padding:5px 6px;{FONT};font-size:11.5px;color:#514136">{t}</th>'  # noqa: E731
    td = f'padding:6px;border-bottom:1px solid {RULE};{FONT};font-size:12.5px;color:{INK};vertical-align:top'

    # 1. delivered
    drows = []
    for i, r in enumerate(rows):
        bg = "#ffffff" if i % 2 == 0 else STRIPE
        if not r["sent"] and not r["missing"]:
            who, at, state = f'<span style="color:{MUTED}">no contacts</span>', "—", (MUTED, "not sent")
        else:
            lines = [html.escape(a) for a, _ in r["sent"]]
            lines += [f'<span style="color:#a5281f">{html.escape(a)} (not sent)</span>' for a in r["missing"]]
            who = "<br>".join(lines)
            times = [t for _, t in r["sent"]]
            if times:
                first, last = min(times), max(times)
                at = f"{first:%H:%M}" + (f"–{last:%H:%M}" if f"{last:%H:%M}" != f"{first:%H:%M}" else "")
            else:
                at = "—"
            state = ("#1e6b2a", "✅ delivered") if not r["missing"] else (
                ("#a5281f", f"⚠️ {len(r['sent'])} of {len(r['sent']) + len(r['missing'])}"))
        drows.append(f'<tr bgcolor="{bg}"><td style="{td}"><b>{html.escape(r["label"])}</b></td>'
                     f'<td style="{td};white-space:nowrap">{html.escape(when)}</td><td style="{td}">{who}</td>'
                     f'<td style="{td};white-space:nowrap">{at}</td>'
                     f'<td style="{td};color:{state[0]};white-space:nowrap"><b>{state[1]}</b></td></tr>')
    delivered = (h2("Delivered")
                 + '<table cellpadding="0" cellspacing="0" style="border-collapse:collapse;width:100%"><tr>'
                 + th("Site") + th("Forecast for") + th("Delivered to") + th("Time (IST)") + th("Status")
                 + "</tr>" + "".join(drows) + "</table>")

    # 2. consolidated forecast
    labels = {u.site_id: u.label for u in units if u.unit_type == UNIT_TYPE}
    sub = days[days["site_id"].isin(labels)]
    week = sorted(sub.loc[sub["day_no"].between(1, 7), "day_no"].unique())
    heads = {int(r.day_no): str(r.day_label).split(" ")[0][:2] for r in sub.drop_duplicates("day_no").itertuples()}
    frows = []
    for i, sid in enumerate(sorted(labels, key=labels.get)):
        s = sub[sub["site_id"] == sid].set_index("day_no")
        if 1 not in s.index:
            continue
        a = s.loc[1]
        bg = "#ffffff" if i % 2 == 0 else STRIPE
        heavy = lambda n: n in s.index and isinstance(s.loc[n].get("heavy_class"), str)  # noqa: E731
        rain1 = (f"{a.rain_chance * 100:.0f}%" + (f", {a.rain_low_mm:.0f}–{a.rain_high_mm:.0f} mm"
                                                  if a.rain_high_mm >= 0.5 else ""))
        if heavy(1):
            rain1 += f'<br><b style="color:#a5281f">⚠ {html.escape(str(a.heavy_class))} rain'
            rain1 += (" nearby" if str(a.get("heavy_tier")) == "nearby" else "") + "</b>"
        later = s[s["outlook"].astype(bool)] if "outlook" in s else s.iloc[0:0]
        if len(later):
            o = later.iloc[0]
            wk2 = (f"{int(o.wet_days)} wet day{'s' if int(o.wet_days) != 1 else ''}, "
                   f"{o.week_low_mm:.0f}–{o.week_high_mm:.0f} mm")
        else:
            wk2 = "—"
        cells = "".join(_chance_cell(float(s.loc[n].rain_chance) if n in s.index else float("nan"), heavy(n))
                        for n in week)
        frows.append(f'<tr bgcolor="{bg}"><td style="{td}"><b>{html.escape(labels[sid])}</b></td>'
                     f'<td style="{td}">{rain1}</td><td style="{td};white-space:nowrap">{a.tmax_c:.0f}° / {a.tmin_c:.0f}°</td>'
                     f'<td style="{td}">{html.escape(str(a.wbgt_band)) if isinstance(a.wbgt_band, str) else "—"}</td>'
                     f'<td style="{td};white-space:nowrap">{a.wind_kmh:.0f} {html.escape(str(a.wind_from))}, gust {a.gust_kmh:.0f}</td>'
                     f'<td style="{td}"><table cellpadding="0" cellspacing="2"><tr>{cells}</tr></table></td>'
                     f'<td style="{td}">{wk2}</td></tr>')
    day_heads = "".join(f'<td style="width:34px;text-align:center;font-size:10.5px;color:{MUTED}">{heads.get(n, n)}</td>'
                        for n in week)
    forecast = (h2(f"Forecast, IWM sites ({when})")
                + '<table cellpadding="0" cellspacing="0" style="border-collapse:collapse;width:100%"><tr>'
                + th("Site") + th(f"Rain, {heads.get(1, 'day 1')}") + th("High / low") + th("Heat (WBGT)")
                + th("Wind km/h") + th(f'Rain chance %, days 1–{len(week)}<table cellpadding="0" cellspacing="2"><tr>'
                                       f"{day_heads}</tr></table>") + th("Days 8–14")
                + "</tr>" + "".join(frows) + "</table>"
                + f'<p style="margin:6px 0 0;font-size:11px;color:{MUTED}">Cells: white dry (under 20%), light blue '
                  "possible (20–49%), blue likely (50%+); ⚠ heavy rain flagged that day. Rain range is the likely "
                  "amount; days 8–14 is the bulletin's week-2 outlook.</p>")

    issued = f"{day1:%a %d %b %Y}" if day1 is not None else run
    page = (f'<div style="{FONT};color:{INK};max-width:980px">'
            f'<h1 style="font-size:20px;margin:0 0 2px">Forecast delivery: {html.escape(issued)}</h1>'
            f'<p style="margin:0 0 10px;color:{MUTED};font-size:12px">Run {html.escape(run)} (ECMWF/NOAA 12 UTC). '
            f"Private: for the operator only.</p>"
            f'<p style="margin:0 0 4px;font-size:15px">{len(complete)} of {len(with_contacts)} IWM sites delivered, '
            f"{n_emails} emails" + (f'; <b style="color:#a5281f">{n_missing} not sent</b>' if n_missing else "")
            + ".</p>" + delivered + forecast + "</div>")
    return subject, page


def send_report(to: str, run: str, days: pd.DataFrame, units: list, contacts: dict[str, list[str]], sender,
                outbox: Path = OUTBOX_DIR) -> str:
    """Email the report to ``to``; returns the Gmail message id."""
    from .mailer import address

    subject, page = report_html(run, days, units, contacts, outbox)
    msg = EmailMessage()
    msg["Subject"] = subject
    msg.set_content("This report needs an HTML-capable mail client.")
    msg.add_alternative(page, subtype="html")
    return sender.send(address(msg, [to]))


def main(argv: list[str] | None = None) -> int:
    from .bulletin import bulletin_days, load_run
    from .config import OPERATOR_EMAIL, SECRETS_DIR
    from .mailer import default_sender, load_contacts
    from .sites import load_units

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", required=True, help="run id, e.g. 2026121812")
    parser.add_argument("--send", action="store_true", help="email it (default: write the HTML preview only)")
    parser.add_argument("--to", default=OPERATOR_EMAIL, help="recipient (default: the operator)")
    args = parser.parse_args(argv)
    units = load_units()
    days = bulletin_days(load_run(args.run), units)
    contacts = load_contacts(SECRETS_DIR / "contacts.csv")
    if not args.send:
        subject, page = report_html(args.run, days, units, contacts)
        out = OUTBOX_DIR / args.run / "delivery_report.html"
        out.write_text(page, encoding="utf-8")
        print(f"{subject}\n  written {out}; nothing sent")
        return 0
    if not args.to:
        print("no recipient (EWS_OPERATOR_EMAIL unset); not sent")
        return 1
    send_report(args.to, args.run, days, units, contacts, default_sender())
    print(f"sent to {args.to}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
