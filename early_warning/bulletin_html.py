"""Email-safe HTML for the ReEWS site bulletin (CHG-1034).

Layout after the design shared on 27 Nov 2026 (``ReEWS_Bangalore_Forecast.html``), rebuilt so it
survives Gmail and Outlook:

* images are attachments referenced by ``cid:`` (Gmail and Outlook block ``data:`` images);
* no ``<style>`` tricks: no radio-button tabs, ``clip-path``, CSS grid or positioning (Gmail and
  Outlook strip them, which left an empty box); everything is nested tables with inline styles;
* the rain-chance bar in the 7-day strip is a table cell with a height, which every client draws.

Sections: header (site, unit type, state, issue date, logo); day 1 panel (icon, high/low, chance,
likely rain, timing, humidity, wind, drying); days 1-7 strip (icon, high/low, chance bar); days
1-7 table; days 8-14 outlook table; notes and links. Units: deg C, mm, km/h, %; days run 05:30-05:30
IST. A missing value shows "-". Icons: three drops when the chance of at least 2.5 mm is 50 % or
more, one drop from 10 %, a dash below 10 %.
"""
from __future__ import annotations

import html
from pathlib import Path

import numpy as np
import pandas as pd

from .config import ARCGIS_ITEMS, PACKAGE_DIR

ASSETS = PACKAGE_DIR / "assets"
IMAGES = {"logo": "irt_logo.png", "likely": "rain_likely.png", "possible": "rain_possible.png"}
LIKELY, POSSIBLE = 0.5, 0.10
#: Logo display size; the PNG is 3x this (sharp on phones and high-density screens).
LOGO_W, LOGO_H = 40, 64
IST = "Asia/Kolkata"
DASHBOARD_URL = f"https://resilienceaction.maps.arcgis.com/apps/dashboards/{ARCGIS_ITEMS['dashboard']}"
#: FAO Irrigation and Drainage Paper 56 (Allen et al. 1998), the ET0 method behind the drying class.
FAO56_URL = "https://www.fao.org/4/x0490e/x0490e00.htm"
FAO56_TEXT = "FAO-56 reference evaporation"
FAO56_CITE = "Allen et al., 1998"

INK, MUTED, RULE, BLUE, PANEL, HEAD, STRIPE = "#30251c", "#695748", "#ebe0cf", "#185abc", "#fff0c2", "#ffe8ad", "#faf3e8"
FONT = "font-family:Arial,Helvetica,sans-serif"


def images(html_text: str | None = None) -> dict[str, bytes]:
    """cid -> PNG bytes of the logo and rain icons; with ``html_text``, only those it uses
    (an unused image would show as a stray attachment)."""
    return {cid: (ASSETS / name).read_bytes() for cid, name in IMAGES.items()
            if html_text is None or f"cid:{cid}" in html_text}


def _e(s) -> str:
    return html.escape("" if s is None else str(s))


def _num(v, fmt="{:.0f}") -> str:
    return "-" if v is None or (isinstance(v, float) and not np.isfinite(v)) or pd.isna(v) else fmt.format(v)


def _pct(v) -> str:
    return "-" if v is None or pd.isna(v) else f"{v * 100:.0f}%"


def _rain(r) -> str:
    if pd.isna(r.rain_high_mm):
        return "-"
    return "0 mm" if r.rain_high_mm < 0.5 else f"{r.rain_low_mm:.0f}–{r.rain_high_mm:.0f} mm"


def _icon(chance, size: int) -> str:
    if chance is not None and not pd.isna(chance) and chance >= POSSIBLE:
        cid = "likely" if chance >= LIKELY else "possible"
        alt = "rain likely" if chance >= LIKELY else "rain possible"
        return (f'<img src="cid:{cid}" width="{size}" height="{size}" alt="{alt}" '
                f'style="display:block;border:0;margin:0 auto">')
    return f'<div style="height:{size}px;line-height:{size}px;color:#897868;{FONT};font-size:16px">—</div>'


def _bar(chance, height: int = 36) -> str:
    """A vertical bar of the rain chance, drawn with table cells (Outlook-safe)."""
    c = 0.0 if chance is None or pd.isna(chance) else float(chance)
    fill = max(0, min(height, round(c * height)))
    top = f'<tr><td height="{height - fill}" style="font-size:0;line-height:0">&nbsp;</td></tr>' if height - fill else ""
    bottom = (f'<tr><td height="{fill}" bgcolor="#3a83b7" style="font-size:0;line-height:0;border-radius:3px 3px 0 0">&nbsp;</td></tr>'
              if fill else "")
    return (f'<table role="presentation" width="22" cellpadding="0" cellspacing="0" align="center" '
            f'style="border-bottom:1px solid #c8ddeb">{top}{bottom}</table>')


def _th(text: str, align: str = "left") -> str:
    return f'<th scope="col" align="{align}" bgcolor="{HEAD}" style="padding:8px 6px;{FONT};font-size:13px;color:#514136">{_e(text)}</th>'


def _row(cells: list[str], i: int) -> str:
    bg = "#ffffff" if i % 2 == 0 else STRIPE
    first, rest = cells[0], cells[1:]
    tds = "".join(f'<td style="padding:8px 6px;border-bottom:1px solid {RULE};{FONT};font-size:14px;color:{INK}">{c}</td>'
                  for c in rest)
    return (f'<tr bgcolor="{bg}"><th scope="row" align="left" style="padding:8px 6px;border-bottom:1px solid {RULE};'
            f'{FONT};font-size:14px;color:{INK}">{first}</th>{tds}</tr>')


def _table(head: list[str], rows: list[list[str]]) -> str:
    return ('<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="border-collapse:collapse">'
            f'<tr>{"".join(_th(h) for h in head)}</tr>' + "".join(_row(r, i) for i, r in enumerate(rows)) + "</table>")


def _h2(text: str, sub: str) -> str:
    return (f'<h2 style="margin:0 0 2px;{FONT};font-size:16px;line-height:1.3;color:{INK}">{_e(text)}</h2>'
            f'<p style="margin:0 0 10px;{FONT};font-size:13px;color:{MUTED}">{_e(sub)}</p>')


def render_html(site, days: pd.DataFrame, run_time: pd.Timestamp, members: int, notes: list[str]) -> str:
    """The bulletin HTML for one site; images are ``cid:logo``, ``cid:likely``, ``cid:possible``."""
    run_ist = run_time.tz_convert(IST).strftime("%a %d %b %Y, %H:%M IST")
    full, outlook = days[~days["outlook"]], days[days["outlook"]]
    first = days.iloc[0] if len(days) else None
    issued = first["day_start"].tz_convert(IST).strftime("%a %d %b %Y") if first is not None else ""
    sub = " · ".join(_e(x) for x in (site.unit_type, site.state, issued) if x)

    header = (f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr><td valign="top">'
              f'<h1 style="margin:0 0 4px;{FONT};font-size:22px;line-height:1.2;color:{INK}">{_e(site.label)}</h1>'
              f'<p style="margin:0;{FONT};font-size:14px;color:{MUTED}">{sub}</p></td>'
              f'<td width="52" align="right" valign="top"><img src="cid:logo" width="{LOGO_W}" height="{LOGO_H}" alt="IRT" '
              f'style="display:block;border:0;width:{LOGO_W}px;height:{LOGO_H}px"></td></tr></table>')
    if first is None:
        body = (f'<p style="{FONT};font-size:14px;color:{INK}">No forecast could be prepared for this site from the '
                f'forecast run of {_e(run_ist)}.</p>')
        return _page(site, header + body, notes, run_ist)

    timing = (f"Rain most likely in the <b>{_e(first.rain_timing)}</b>" if first.rain_timing
              else "No part of the day stands out for rain")
    panel = (f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" bgcolor="{PANEL}" '
             f'style="background-color:{PANEL};border-radius:10px;margin-top:16px"><tr><td style="padding:14px">'
             f'<p style="margin:0 0 8px;{FONT};font-size:13px;color:{MUTED}">Today, {_e(first.day_label)} (05:30–05:30 IST)</p>'
             f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>'
             f'<td width="70" valign="top">{_icon(first.rain_chance, 62)}</td>'
             f'<td valign="top" style="{FONT};font-size:14px;color:#514136;padding-right:8px">'
             f'<span style="font-size:24px;font-weight:bold;color:{INK}">{_num(first.tmax_c)}°</span> '
             f'<span style="font-size:18px;color:{MUTED}">/ {_num(first.tmin_c)}°C</span><br>high / low</td>'
             f'<td width="48%" valign="top" style="{FONT};font-size:14px;line-height:1.55;color:#514136">'
             f'<b style="color:{BLUE};font-size:18px">{_pct(first.rain_chance)}</b> chance of rain<br>'
             f'<b>{_rain(first)}</b> likely<br>{timing}</td></tr></table>'
             f'<p style="margin:10px 0 0;{FONT};font-size:14px;line-height:1.5;color:#514136">'
             f'<b>Humidity</b> {_num(first.rh_mean_pct, "{:.0f}%")} &nbsp;·&nbsp; <b>Wind</b> '
             f'{_e(first.wind_from or "-")} {_num(first.wind_kmh)} km/h, gusts {_num(first.gust_kmh)} km/h '
             f'&nbsp;·&nbsp; <b>Drying</b> {_e(first.drying or "-")}</p></td></tr></table>')

    cells = []
    for i, r in enumerate(full.itertuples()):
        bg = ' bgcolor="#fff4df"' if i == 0 else ""
        d = r.day_start.tz_convert(IST)
        cells.append(f'<td width="14%" align="center" valign="top"{bg} style="padding:8px 2px;{FONT};font-size:14px;color:{INK}">'
                     f'<b>{d:%a}</b><br><span style="color:{MUTED}">{d:%d}</span>'
                     f'<div style="margin:4px 0">{_icon(r.rain_chance, 30)}</div>'
                     f'<b>{_num(r.tmax_c)}°</b> <span style="color:{MUTED}">{_num(r.tmin_c)}°</span>'
                     f'<div style="margin:6px 0 2px">{_bar(r.rain_chance)}</div>'
                     f'<b style="color:{BLUE}">{_pct(r.rain_chance)}</b></td>')
    strip = (_h2("Days 1–7", "High / low (°C) and chance of rain")
             + '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="table-layout:fixed;'
             f'border-top:1px solid {RULE};border-bottom:1px solid {RULE}"><tr>{"".join(cells)}</tr></table>')

    short = lambda r: r.day_start.tz_convert(IST).strftime("%a %d")  # noqa: E731  "Thu 26": fits a phone
    detail = _table(["Day", "Rain", "Timing", "Humidity", "Wind km/h (gust)", "Drying"],
                    [[short(r), _rain(r), _e((r.rain_timing or "-").capitalize()), _num(r.rh_mean_pct, "{:.0f}%"),
                      f"{_e(r.wind_from or '-')} {_num(r.wind_kmh)} ({_num(r.gust_kmh)})", _e(r.drying or "-")]
                     for r in full.itertuples()])
    out_rows = [[short(r), _pct(r.rain_chance), _rain(r), f"{_num(r.tmax_c)}° / {_num(r.tmin_c)}°C"]
                for r in outlook.itertuples()]
    outlook_html = (_h2("Days 8–14 outlook", "Less certain than days 1–7.")
                    + _table(["Day", "Rain chance", "Likely rain", "High / low"], out_rows)) if out_rows else ""

    body = (header + panel
            + f'<div style="height:22px;line-height:22px">&nbsp;</div>{strip}'
            + f'<div style="height:14px;line-height:14px">&nbsp;</div>{detail}'
            + f'<div style="height:24px;line-height:24px">&nbsp;</div>{outlook_html}')
    return _page(site, body, [n.format(members=members) for n in notes], run_ist)


def _page(site, body: str, notes: list[str], run_ist: str) -> str:
    link = f'{FAO56_TEXT} (<a href="{FAO56_URL}" style="color:{BLUE}">{FAO56_CITE}</a>)'
    note_items = "".join(f'<li style="margin:0 0 4px">{_e(n).replace(FAO56_TEXT, link)}</li>' for n in notes)
    footer = (f'<div style="height:22px;line-height:22px">&nbsp;</div>'
              f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="border-top:1px solid {RULE}">'
              f'<tr><td style="padding:12px 2px 0;{FONT};font-size:12px;line-height:1.5;color:{MUTED}">'
              f'<p style="margin:0 0 6px">Forecast run: {_e(run_ist)}. Icons: three drops when the chance of at least '
              f'2.5 mm is 50% or more, one drop from 10%, a dash below 10%.</p>'
              f'<ul style="margin:0 0 8px;padding-left:18px">{note_items}</ul>'
              f'<p style="margin:0 0 6px">All sites, maps and past forecasts: '
              f'<a href="{DASHBOARD_URL}" style="color:{BLUE}">ReEWS Dashboard</a>.</p>'
              f'<p style="margin:0">This forecast gives conditions only; decisions on site operations rest with the '
              f'site team.</p></td></tr></table>')
    return ('<!doctype html><html lang="en"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width, initial-scale=1.0">'
            f'<title>ReEWS | {_e(site.label)}</title></head>'
            f'<body style="margin:0;background-color:#f8f5ef">'
            '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" bgcolor="#f8f5ef"><tr>'
            '<td align="center" style="padding:16px 6px">'
            '<!--[if mso]><table role="presentation" width="660" cellpadding="0" cellspacing="0"><tr><td><![endif]-->'
            '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" bgcolor="#ffffff" style="max-width:660px">'
            f'<tr><td style="padding:22px 16px 20px">{body}{footer}</td></tr></table>'
            '<!--[if mso]></td></tr></table><![endif]--></td></tr></table></body></html>')


def preview(html_text: str) -> str:
    """The same HTML with the cid: images inlined, for viewing in a browser (not for email)."""
    import base64

    for cid, data in images().items():
        html_text = html_text.replace(f"cid:{cid}", "data:image/png;base64," + base64.b64encode(data).decode())
    return html_text
