"""Email-safe HTML for the IRT Forecasts site bulletin (CHG-1034).

Layout after the design shared on 27 Nov 2026 (``ReEWS_Bangalore_Forecast.html``), rebuilt so it
looks the same in Gmail, Outlook and phone mail apps:

* images are inline attachments referenced by ``cid:`` (Gmail and Outlook block ``data:`` images);
* no ``<style>`` tricks (tabs, ``clip-path``, grid, positioning): nested tables, inline styles; the
  one ``<style>`` rule only enlarges the header logos on wide screens (CHG-1058), and every layout
  still works when a client drops it;
* the rain-chance bar in the 7-day strip is a table cell with a height, which every client draws.

Sections: header (site, unit type and state, issue line, logo); heavy-rain notice (only when a
day's likely rain reaches IMD "heavy", 64.5 mm or more); day 1 panel; week 1 strip and week 2
outlook strip (same layout: icon, high/low, rain-probability bar, probability, likely rain, and the
"heavier rain possible" amount in brackets; week 2 in lighter colours); week 1 details table
(timing, humidity, wind, drying); "how to read this" notes, dashboard link, reply link and closing line.
CHG-1053 (2026-11-30, user feedback): the summary sentence and 7-day line above the day 1 panel were
dropped; "chance of rain" became "probability of rain"; the strip shows "(17)" instead of "up to 17",
explained in the week 1 legend.

Definitions: probability of rain = share of members with at least 2.5 mm that day; likely rain =
25th-75th percentile of the members' daily totals; drying
from FAO-56 ET0 (Good >= 5, Fair 3-5, Poor < 3 mm/day, Poor when rain is likely). Units: deg C, mm,
km/h, %. Days run 05:30-05:30 IST. A missing value shows "—". One threshold set everywhere: rain
likely at 50 % or more (three-drop icon), possible 20-49 % (one drop), dry below 20 %. A dry day shows
its daytime sky from ECMWF total cloud cover (CHG-1035): clear < 30 %, partly cloudy 30-70 %, cloudy
>= 70 %; a dash only when cloud cover is missing.
"""
from __future__ import annotations

import html
from datetime import datetime
from urllib.parse import quote

import numpy as np
import pandas as pd

from .config import ARCGIS_ITEMS, MAIL_REPLY_TO, PACKAGE_DIR

ASSETS = PACKAGE_DIR / "assets"
IMAGES = {"logo": "irt_logo.png", "ralogo": "resilience_actions_logo.png", "likely": "rain_likely.png", "possible": "rain_possible.png",
          "clear": "sky_clear.png", "partly": "sky_partly.png", "cloudy": "sky_cloudy.png"}
#: Sky classes from daytime cloud cover (%), on the okta scale: clear below 30 % (about 0-2 oktas),
#: cloudy from 70 % (about 6-8 oktas), partly cloudy between (CHG-1035).
CLEAR_PCT, CLOUDY_PCT = 30.0, 70.0
SKY_WORD = {"clear": "Clear", "partly": "Partly cloudy", "cloudy": "Cloudy"}
#: One set of thresholds for icons, summary, subject and panel (CHG-1034 consistency audit, 2026-11-28):
#: dry below 20 %, rain possible 20-49 %, rain likely 50 % or more (chance of at least 2.5 mm in the day).
LIKELY, POSSIBLE = 0.5, 0.2
SHOWERS = POSSIBLE
#: IMD "heavy rain" starts at 64.5 mm in 24 h; flagged when a day's likely range reaches it.
HEAVY_MM = 64.5
#: Logo display size; the PNG is 3x this (sharp on phones and high-density screens).
LOGO_W, LOGO_H = 40, 64
#: Option A lockup (CHG-1057): both logos LOCKUP_H px high with a hairline divider; widths follow the PNGs'
#: aspect ratios (524 x 214 and 121 x 192), so the lockup is 93 + 17 + 24 = 134 px wide.
LOCKUP_H = 38
RA_LOGO_W = 93
IRT_LOCKUP_W = 24
LOCKUP_RULE = "#d9cfbf"
#: CHG-1058 (user 2026-12-01): on screens at least WIDE_MIN_PX wide the lockup grows to LOCKUP_H_WIDE px
#: (137 + 17 + 35 = 189 px, inside the 44 % logo column of the 660 px card). The phone size above stays the
#: inline default, so clients that ignore the media query (Outlook desktop) show today's layout unchanged.
WIDE_MIN_PX = 600
LOCKUP_H_WIDE = 56
RA_LOGO_W_WIDE = 137
IRT_LOCKUP_W_WIDE = 35
IST = "Asia/Kolkata"
DASH = "—"
DASHBOARD_URL = f"https://resilienceaction.maps.arcgis.com/apps/dashboards/{ARCGIS_ITEMS['dashboard']}"
#: FAO Irrigation and Drainage Paper 56 (Allen et al. 1998), the ET0 method behind the drying class.
#: Linked to Chapter 1's ET0 section, which also holds Table 2, the benchmark (user, 2026-11-30).
FAO56_URL = "https://www.fao.org/4/X0490E/x0490e04.htm#reference%20crop%20evapotranspiration%20(eto)"
FAO56_TEXT = "FAO-56 reference evaporation"
FAO56_CITE = "Allen et al., 1998"
FAO56_REF = ("Allen, R.G., Pereira, L.S., Raes, D. and Smith, M. (1998). Crop evapotranspiration: guidelines for "
             "computing crop water requirements. FAO Irrigation and Drainage Paper 56. FAO, Rome.")
NMEP_REF = ("Schwartz, C.S. and Sobash, R.A. (2017). Generating probabilistic forecasts from convection-allowing "
            "ensembles using neighborhood approaches: a review and recommendations. Monthly Weather Review 145, "
            "3397-3418.")
#: Site Head wording (feedback 2026-11-30, CHG-1056).
DRYING_LABEL = "Potential drying condition"
DRYING_UNIT = "reference evapotranspiration, mm/day"
ARCHIVE_URL = f"https://resilienceaction.maps.arcgis.com/apps/dashboards/{ARCGIS_ITEMS['archive_dashboard']}"
#: The ET0 explanation and benchmark in the footer (FAO-56 Chapter 1 and Table 2).
ET0_ABOUT = ("Reference evapotranspiration (ET0) is the depth of water, in mm per day, that the day's weather could "
             "evaporate from well-watered short grass. It is worked out from temperature, humidity, wind and "
             "sunshine with the FAO Penman-Monteith method [1]. The higher it is, the faster wet ground and open "
             "surfaces dry.")
#: Footer note under the drying table (CHG-1057, wording from the user's feedback, 2026-12-01).
DRYING_NOTE = "These are proposed operational thresholds, not published universal drying-condition thresholds."
#: "Up to N mm possible" (CHG-1037): NMEP, Schwartz and Sobash (2017), Mon. Wea. Rev. 145, 3397-3418.
NMEP_URL = "https://doi.org/10.1175/MWR-D-16-0400.1"
NMEP_CITE = "Schwartz & Sobash, 2017"
POSSIBLE_MIN_MM = 5.0
DRY_POSSIBLE_MIN_MM = 10.0
#: CHG-1062 (user decisions 2026-12-02): outdoor WBGT column, two-tier heavy-rain warning, Beaufort wind words.
WBGT_HEAD = "Outdoor WBGT"
WBGT_UNIT = "°C"
WBGT_ABOUT = ("Wet bulb globe temperature (WBGT) is a heat-stress index that combines air temperature, humidity, "
              "wind and sunshine. The value shown is the day's highest outdoor value in the sun, worked out from the "
              "ECMWF forecast with the Liljegren method [3]. It is a different number from the air temperature and "
              "is usually lower.")
WBGT_ACCURACY = ("Checked against airport weather reports at 18 sites (March to June 2025): the forecast was usually "
                 "within about 1.3 °C, with no overall bias. Day 7 is worked out from six-hourly forecast steps.")
WBGT_NOTE = ("The bands follow the ISO 7243 reference values for acclimatised workers (stress begins near 25 °C for "
             "heavy work and 28 °C for moderate work) [5] and the US military heat categories (32 °C and above is "
             "their highest) [6]; 28, 30 and 32 °C are also the thresholds of IRT's long-term heat indicators.")
ISO7243_REF = ("ISO 7243:2017. Ergonomics of the thermal environment: assessment of heat stress using the WBGT (wet bulb "
               "globe temperature) index. International Organization for Standardization, Geneva.")
ISO7243_URL = "https://www.iso.org/standard/67188.html"
MILITARY_REF = "US Army (2019). WBGT aids safe work, training, exercise; sets flag conditions."
MILITARY_URL = "https://www.army.mil/article/222263/wbgt_aids_safe_work_training_exercise_sets_flag_conditions"
LILJEGREN_REF = ("Liljegren, J.C., Carhart, R.A., Lawday, P., Tschopp, S. and Sharp, R. (2008). Modeling the wet bulb "
                 "globe temperature using standard meteorological measurements. Journal of Occupational and "
                 "Environmental Hygiene 5(10), 645-655.")
LILJEGREN_URL = "https://doi.org/10.1080/15459620802310770"
BEAUFORT_REF = "Met Office. Beaufort wind force scale."
BEAUFORT_URL = "https://weather.metoffice.gov.uk/guides/coast-and-sea/beaufort-scale"
HEAVY_ABOUT = ("shown when the upper end of the likely rain reaches 64.5 mm in a day, IMD's threshold for heavy rain "
               "(very heavy from 115.6 mm, extremely heavy from 204.5 mm). In past checks of next-day forecasts about "
               "4 in 10 warnings were followed by heavy rain at the site; later days are less certain. \"Heavy rain "
               "possible nearby\" means only the heavier-rain amount within 25 km reaches 64.5 mm, and is less certain.")
WIND_ABOUT = ("in the Week 1 details is the day's mean wind and its direction, with the strongest gust in brackets "
              "(km/h); the words follow the Beaufort scale for the mean wind [4]. Gusts are not classified.")
#: Heat chips (user 2026-12-02): a heat scale distinct from the drying chips. (text, background, border).
HEAT = {"Low": ("#33553a", "#e2efe1", "#9cbf9c"), "Moderate": ("#6b5300", "#fff2b3", "#d9b93a"),
        "High": ("#8a3a0a", "#fddcb5", "#e8955a"), "Very high": ("#ffffff", "#d9541e", "#b34416"),
        "Extreme": ("#ffffff", "#8e1b14", "#6a120d")}
HEAVY_RED, HEAVY_BG, NEARBY_INK, NEARBY_BG = "#a5281f", "#fbe3e0", "#6b4a00", "#fdf0cc"

#: Week 1 legend (CHG-1053, user choice 2026-11-30): the bracketed label matches the bracketed amount.
WEEK1_LEGEND = "High/low (°C) · probability of rain (2.5 mm+) · likely rain (mm) · (heavier rain possible, mm)"

INK, MUTED, RULE, BLUE, PANEL, HEAD, STRIPE = "#30251c", "#695748", "#ebe0cf", "#185abc", "#fff0c2", "#ffe8ad", "#faf3e8"
FONT = "font-family:Arial,Helvetica,sans-serif"
#: Drying chips: (text colour, background).
#: Atmospheric drying potential chips (CHG-1057): one light-to-dark scale, since low drying is not "bad" as such.
#: (text, background, border); the border keeps every chip visible on the yellow Today panel.
#: Premium styling trial (user, 2026-12-01): A brand stripe, B typography, C soft-gloss Today panel,
#: D card depth, E glossy pills. Every effect falls back to the flat look in clients
#: that ignore it (Outlook desktop ignores gradients, shadows and rounded corners).
PREMIUM = True   # switched on by the user, 2026-12-01
#: Brand stripe colours, left to right as in the Resilience Actions logo.
BRAND_STRIPE = ["#e5243b", "#dda63a", "#4c9f38", "#c5192d", "#ff3a21", "#26bde2", "#fcc30b", "#a21942",
                "#fd6925", "#dd1367", "#fd9d24", "#bf8b2e", "#3f7e44", "#0a97d9", "#56c02b", "#00689d", "#19486a"]
#: Colours chosen by the user (2026-12-01): Low orange, Moderate amber, High blue, Very high green.
DRYING = {"Low": ("#8a3a10", "#fbdcc8", "#e0915f"), "Moderate": ("#6b4e00", "#fbecb8", "#d4a72c"),
          "High": ("#1d4f8c", "#d7e6f8", "#7fa6d6"), "Very high": ("#1e6b2a", "#d6efd8", "#6fb37a")}


def images(html_text: str | None = None) -> dict[str, bytes]:
    """cid -> PNG bytes of the logo and rain icons; with ``html_text``, only those it uses
    (an unused image would show as a stray attachment)."""
    return {cid: (ASSETS / name).read_bytes() for cid, name in IMAGES.items()
            if html_text is None or f"cid:{cid}" in html_text}


# ---------------------------------------------------------------- formatting
def _e(s) -> str:
    return html.escape("" if s is None else str(s))


def _ok(v) -> bool:
    return v is not None and not (isinstance(v, float) and not np.isfinite(v)) and not pd.isna(v)


def _num(v, fmt="{:.0f}") -> str:
    return fmt.format(v) if _ok(v) else DASH


def _pct(v) -> str:
    return f"{v * 100:.0f}%" if _ok(v) else DASH


def mm_range(low, high, unit: bool = True) -> str:
    """Likely rain as "2–6 mm" ("0 mm" when the upper end is under half a millimetre)."""
    if not _ok(high):
        return DASH
    u = " mm" if unit else ""
    return f"0{u}" if high < 0.5 else f"{low:.0f}–{high:.0f}{u}"


def wind_text(direction, speed, gust) -> str:
    """ "NNE 7, gust 27" (the gust is left out when the forecast has none for that day)."""
    base = f"{direction or DASH} {_num(speed)}"
    return f"{base}, gust {_num(gust)}" if _ok(gust) else base


def _wind_cell(direction, speed, gust, name=None) -> str:
    """Table cell, option B (user 2026-12-02): "NE 13 (35)" on one line, the gust in brackets as the
    heavier rain is in the Week 1 strip, and the Beaufort word below in muted text (it may wrap)."""
    top = _nowrap(_e(f"{direction or DASH} {_num(speed)}"))
    if _ok(gust):  # the bracketed gust may drop to its own line on a 360 px phone ("ENE 12" + "(31)")
        top += f' <span style="color:{MUTED};white-space:nowrap">({_num(gust)})</span>'
    return top + (f'<br><span style="font-size:12px;color:{MUTED}">{_e(name)}</span>' if _ok(name) and name else "")


def timing_phrase(chance, timing: str) -> str:
    """Day-1 panel timing line. Timing counts ECMWF members with >= 1 mm in a 6-hour block; the chance
    counts all members with >= 2.5 mm in the day. When the chance is below 50 % a named block means a
    light shower, said so (user ruling 2026-11-28, option B)."""
    if not timing:
        return "No part of the day stands out for rain"
    if _ok(chance) and chance >= LIKELY:
        return f"Rain most likely in the <b>{_e(timing)}</b>"
    return f"Light shower likely in the <b>{_e(timing)}</b> (mostly under 2.5 mm)"


def timing_cell(chance, timing: str) -> str:
    """Table timing: "Afternoon", or "Afternoon (light)" when the chance of 2.5 mm is below 50 %."""
    if not timing:
        return DASH
    t = timing.capitalize()
    return t if _ok(chance) and chance >= LIKELY else f"{t} (light)"


def day_name(t: pd.Timestamp, day_no: int) -> str:
    return "today" if day_no == 1 else "tomorrow" if day_no == 2 else t.tz_convert(IST).strftime("%a")


def _span(names: list[str]) -> str:
    if len(names) == 1:
        return names[0]
    if len(names) == 2:
        return f"{names[0]} and {names[1]}"
    return f"{names[0]}–{names[-1]}"


def summary(days: pd.DataFrame) -> str:
    """One sentence for days 1-7, e.g. "Rain likely today and tomorrow (up to 8 mm a day); dry
    Sun and Mon; rain likely Wed (up to 8 mm a day)." Wet = chance >= 50 %; dry = below 20 %."""
    week = days[days["day_no"] <= 7].sort_values("day_no")
    if week.empty:
        return ""
    kind = ["wet" if c >= LIKELY else "dry" if c < SHOWERS else "possible" for c in week["rain_chance"]]
    runs, cur = [], []
    for k, r in zip(kind, week.itertuples()):
        if cur and cur[0][0] != k:
            runs.append(cur)
            cur = []
        cur.append((k, r))
    runs.append(cur)
    if "wet" not in kind:
        poss = [day_name(r.day_start, r.day_no) for k, r in zip(kind, week.itertuples()) if k == "possible"]
        if not poss:
            return "Dry for the next 7 days."
        return f"Mostly dry; showers possible {', '.join(poss)}."
    parts = []
    for run in runs:
        k, rows = run[0][0], [r for _k, r in run]
        names = [day_name(r.day_start, r.day_no) for r in rows]
        if k == "wet":
            # the likely range, not "up to" (that phrase belongs to the NMEP "possible" amount)
            lo = min((r.rain_low_mm for r in rows if _ok(getattr(r, "rain_low_mm", None))), default=float("nan"))
            hi = max((r.rain_high_mm for r in rows if _ok(r.rain_high_mm)), default=float("nan"))
            rng = mm_range(lo if _ok(lo) else 0.0, hi) if _ok(hi) and hi >= 0.5 else ""
            per = " a day" if len(rows) > 1 else ""
            parts.append(f"rain likely {_span(names)}" + (f" ({rng}{per})" if rng else ""))
        elif k == "dry" and len(rows) >= 2:
            parts.append(f"dry {_span(names)}")
    text = "; ".join(parts)
    return text[0].upper() + text[1:] + "."


def possible_mm(row) -> float | None:
    """The "up to N mm possible" amount to show, or None: shown when it is at least 5 mm (10 mm on a dry
    day, chance below 20 %, so a dry icon never sits next to a small "up to") and adds to the likely
    range (at least 1.5 times its upper end and 2 mm above it)."""
    n = getattr(row, "rain_possible_mm", None)
    chance = getattr(row, "rain_chance", None)
    floor = DRY_POSSIBLE_MIN_MM if (_ok(chance) and chance < POSSIBLE) else POSSIBLE_MIN_MM
    if not _ok(n) or n < floor:
        return None
    high = getattr(row, "rain_high_mm", None)
    if _ok(high) and (n < 1.5 * high or n - high < 2.0):
        return None
    return float(n)


def heavy_tier(r) -> tuple[str | None, str | None, float | None]:
    """(tier, IMD class, amount) of one day row, always from its rain amounts (CHG-1062)."""
    from .categories import heavy_rain_tier

    return heavy_rain_tier(getattr(r, "rain_high_mm", None), getattr(r, "rain_possible_mm", None))


def heavy_days(days: pd.DataFrame, tier: str = "warning") -> pd.DataFrame:
    """Days 1-7 in a heavy-rain tier: "warning" (likely rain at the site reaches 64.5 mm) or "nearby"
    (only the 25 km "possible" amount does), with ``heavy_class`` and ``heavy_mm`` (CHG-1062)."""
    week = days[days["day_no"] <= 7]
    t = [heavy_tier(r) for r in week.itertuples()]
    out = week.assign(heavy_tier=[x[0] for x in t], heavy_class=[x[1] for x in t], heavy_mm=[x[2] for x in t])
    return out[out["heavy_tier"] == tier]


def wbgt_band_rows() -> list[tuple[str, str]]:
    """(WBGT range, band) for the footer table, from ``wbgt.WBGT_BANDS``."""
    from .wbgt import WBGT_BANDS

    rows = []
    for i, (low, name) in enumerate(WBGT_BANDS):
        high = WBGT_BANDS[i + 1][0] if i + 1 < len(WBGT_BANDS) else None
        rows.append((f"Below {high:.1f}" if i == 0 else (f"{low:.1f} and above" if high is None else
                                                         f"{low:.1f}–{high:.1f}"), name))
    return rows


def _wbgt_cell(value, band) -> str:
    """Heat chip with the value to one decimal below it (user 2026-12-02)."""
    if not _ok(value):
        return DASH
    return f'{_chip(band, HEAT, small=True)}<br><span style="white-space:nowrap">{value:.1f}</span>'


def _band_table(head: tuple[str, str], rows: list[tuple[str, str]], palette: dict) -> str:
    edge = f"border:1px solid {RULE}"
    cell = (f'align="center" style="padding:4px 10px;{edge};{FONT};font-size:12px;line-height:1.4;color:{MUTED};'
            f'vertical-align:middle;text-align:center"')
    th = "".join(f'<th scope="col" bgcolor="{HEAD}" {cell.replace(f"color:{MUTED}", "color:#514136")}>{h}</th>' for h in head)
    body = "".join(f'<tr bgcolor="{"#ffffff" if i % 2 == 0 else STRIPE}"><td {cell}>{_e(r)}</td><td {cell}>{_chip(c, palette)}</td></tr>'
                   for i, (r, c) in enumerate(rows))
    return (f'<table role="presentation" align="center" cellpadding="0" cellspacing="0" '
            f'style="border-collapse:collapse;margin:0 auto;{edge}"><tr>{th}</tr>{body}</table>')


def _chip(drying, palette: dict | None = None, small: bool = False) -> str:
    """A coloured band chip; ``small`` = 12 px text for the five-column details table (CHG-1062)."""
    palette = DRYING if palette is None else palette
    if drying not in palette:
        return DASH
    fg, bg, edge = palette[drying]
    gloss = (f"background-image:linear-gradient(180deg,#ffffff 0%,{bg} 55%,{bg} 100%);"
             "box-shadow:inset 0 1px 0 rgba(255,255,255,.9),0 1px 1px rgba(0,0,0,.06);") if PREMIUM else ""
    return (f'<span style="display:inline-block;padding:0 {5 if small else 7}px;{"font-size:12px;" if small else ""}border:1px solid {edge};border-radius:9px;'
            f'background-color:{bg};{gloss}color:{fg};font-weight:bold;white-space:nowrap">{_e(drying)}</span>')


def drying_detail(drying, et0_mm, chance) -> str:
    """Plain words after the drying chip (CHG-1057): the day's reference evapotranspiration rounded
    down to one decimal, so a value near a band edge never looks like the wrong band (1.96 is "1.9"),
    then " · rain likely" when the probability of rain is 50 % or more; empty without a class."""
    if drying not in DRYING:
        return ""
    # rounded DOWN to 0.1 so the shown value always lies in its band (1.96 is Low and shows 1.9, not 2.0)
    parts = [f"{np.floor(et0_mm * 10 + 1e-9) / 10:.1f} mm/day"] if _ok(et0_mm) else []
    if _ok(chance) and chance >= LIKELY:
        parts.append("rain likely")
    return " · ".join(parts)


def drying_band_rows() -> list[tuple[str, str, str]]:
    """(ET0 range, class, interpretation) for the footer table, from ``met_daily.DRYING_BANDS``."""
    from .met_daily import DRYING_BANDS

    rows = []
    for i, (low, name, meaning) in enumerate(DRYING_BANDS):
        high = DRYING_BANDS[i + 1][0] if i + 1 < len(DRYING_BANDS) else None
        rng = f"Below {high:.1f}" if i == 0 else (f"{low:.1f} and above" if high is None else f"{low:.1f}–{high:.1f}")
        rows.append((rng, name, meaning))
    return rows


def _drying_table() -> str:
    """Compact footer table of the drying bands: ET0 range, coloured class chip, interpretation; ruled
    cells and a shaded header row, like the details table (CHG-1057)."""
    edge = f"border:1px solid {RULE}"
    cell = (f'align="center" style="padding:4px 10px;{edge};{FONT};font-size:12px;line-height:1.4;color:{MUTED};'
            f'vertical-align:middle;text-align:center"')
    head = "".join(f'<th scope="col" bgcolor="{HEAD}" {cell.replace(f"color:{MUTED}", "color:#514136")}>{h}</th>'
                   for h in ("ET0 (mm/day)", DRYING_LABEL, "Meaning"))
    rows = "".join(f'<tr bgcolor="{"#ffffff" if i % 2 == 0 else STRIPE}"><td {cell}>{_e(r)}</td><td {cell}>{_chip(c)}</td>'
                   f'<td {cell}>{_e(m)}</td></tr>' for i, (r, c, m) in enumerate(drying_band_rows()))
    return (f'<table role="presentation" align="center" cellpadding="0" cellspacing="0" '
            f'style="border-collapse:collapse;margin:0 auto;{edge}">'
            f'<tr>{head}</tr>{rows}</table>')


def _drying_cell(drying, et0_mm, chance, glue: bool = False, small: bool = False) -> str:
    """The drying chip followed by its plain-words detail in muted text. ``glue`` keeps the chip and its
    value on one line (Today panel, user 2026-12-01); in the narrow details table they may stack on a
    phone, which keeps the four columns within a 360 px screen."""
    detail = drying_detail(drying, et0_mm, chance)
    if not detail:
        return _chip(drying, small=small)
    # the chip and its value ("Moderate 3.6 mm/day") never separate; "· rain likely" may wrap on a phone
    first, *rest = detail.split(" · ")
    small = f"font-size:12px;color:{MUTED}"
    value = f'<span style="{small};white-space:nowrap">{_e(first)}</span>'
    head = (f'<span style="white-space:nowrap">{_chip(drying)} {value}</span>' if glue
            else f"{_chip(drying, small=small)} {value}")
    return head + "".join(f' <span style="{small};white-space:nowrap">· {_e(x)}</span>' for x in rest)


#: The word under today's temperature matches the icon (CHG-1057): rain first, then the sky.
ICON_WORD = {"likely": "Rain likely", "possible": "Showers possible", **SKY_WORD}


def icon_word(chance, cloud_pct=None) -> str | None:
    """The word for the day's icon, e.g. "Showers possible" under a one-drop icon, never "Clear"."""
    kind = icon_kind(chance, cloud_pct)
    return ICON_WORD.get(kind) if kind else None


def sky_class(cloud_pct) -> str | None:
    """ "clear", "partly" or "cloudy" from daytime cloud cover (%); None when unknown."""
    if not _ok(cloud_pct):
        return None
    return "clear" if cloud_pct < CLEAR_PCT else "cloudy" if cloud_pct >= CLOUDY_PCT else "partly"


def icon_kind(chance, cloud_pct=None) -> str | None:
    """The day's icon: rain first (likely >= 50 %, possible 20-49 %), else the sky class."""
    if _ok(chance) and chance >= LIKELY:
        return "likely"
    if _ok(chance) and chance >= POSSIBLE:
        return "possible"
    return sky_class(cloud_pct)


ICON_ALT = {"likely": "rain likely", "possible": "rain possible", "clear": "clear", "partly": "partly cloudy",
            "cloudy": "cloudy"}


def _icon(chance, size: int, cloud_pct=None) -> str:
    kind = icon_kind(chance, cloud_pct)
    if kind:
        return (f'<img src="cid:{kind}" width="{size}" height="{size}" alt="{ICON_ALT[kind]}" '
                f'style="display:block;border:0;margin:0 auto">')
    return f'<div style="height:{size}px;line-height:{size}px;color:#897868;{FONT};font-size:16px">{DASH}</div>'


def _bar(chance, height: int = 36, muted: bool = False) -> str:
    """A vertical bar of the rain chance, drawn with table cells (Outlook-safe)."""
    c = float(chance) if _ok(chance) else 0.0
    fill = max(0, min(height, round(c * height)))
    top = f'<tr><td height="{height - fill}" style="font-size:0;line-height:0">&nbsp;</td></tr>' if height - fill else ""
    bottom = (f'<tr><td height="{fill}" bgcolor="{"#9cc0dc" if muted else "#3a83b7"}" style="font-size:0;line-height:0;border-radius:3px 3px 0 0">&nbsp;</td></tr>'
              if fill else "")
    return (f'<table role="presentation" width="22" cellpadding="0" cellspacing="0" align="center" '
            f'style="border-bottom:1px solid #c8ddeb">{top}{bottom}</table>')


def _th(text: str) -> str:
    return (f'<th scope="col" align="center" bgcolor="{HEAD}" style="padding:8px 4px;{FONT};font-size:13px;'
            f'line-height:1.3;color:#514136;text-align:center">{text}</th>')


def _row(cells: list[str], i: int) -> str:
    bg = "#ffffff" if i % 2 == 0 else STRIPE
    td = (f'padding:8px 4px;border-bottom:1px solid {RULE};{FONT};font-size:14px;line-height:1.35;color:{INK};'
          f'text-align:center')
    return (f'<tr bgcolor="{bg}"><th scope="row" align="center" style="{td};white-space:nowrap">{cells[0]}</th>'
            + "".join(f'<td align="center" style="{td}">{c}</td>' for c in cells[1:]) + "</tr>")


def _table(head: list[str], rows: list[list[str]]) -> str:
    return ('<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="border-collapse:collapse">'
            f'<tr>{"".join(_th(h) for h in head)}</tr>' + "".join(_row(r, i) for i, r in enumerate(rows)) + "</table>")


def _h2(text: str, sub: str) -> str:
    if PREMIUM:
        return (f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>'
                f'<td style="border-top:1px solid {RULE};padding-top:12px">'
                f'<h2 style="margin:0 0 3px;{FONT};font-size:13px;line-height:1.3;color:{INK};text-transform:uppercase;'
                f'letter-spacing:.09em;font-weight:bold">{_e(text)}</h2>'
                f'<p style="margin:0 0 10px;{FONT};font-size:12px;color:{MUTED}">{_e(sub)}</p></td></tr></table>')
    return (f'<h2 style="margin:0 0 2px;{FONT};font-size:16px;line-height:1.3;color:{INK}">{_e(text)}</h2>'
            f'<p style="margin:0 0 10px;{FONT};font-size:13px;color:{MUTED}">{_e(sub)}</p>')


def _gap(px: int) -> str:
    return f'<div style="height:{px}px;line-height:{px}px;font-size:0">&nbsp;</div>'


def site_name_px(label: str) -> int:
    """Header font size for the site name (CHG-1057, user 2026-12-01): 22 px, smaller only when the
    longest word would not fit the name column (56 % of a 360 px phone less padding, about 163 px; bold
    Arial needs up to about 0.68 em per character), never below 15 px; the column still wraps as a last resort."""
    longest = max((len(w) for w in str(label).split()), default=1)
    return max(15, min(22, int(163 / (0.68 * longest))))


def _nowrap(s: str) -> str:
    return f'<span style="white-space:nowrap">{s}</span>'


# ---------------------------------------------------------------- page
def render_html(site, days: pd.DataFrame, run_time: pd.Timestamp, members: int, notes: list[str] | None = None,
                subject: str = "", issued_at: datetime | None = None) -> str:
    """The bulletin HTML for one site; images are ``cid:logo``, ``cid:likely``, ``cid:possible``.

    ``notes`` is accepted for compatibility and not used: the "how to read this" text is written
    here. ``subject`` fills the reply link; ``issued_at`` (default now) is the issue time shown.
    """
    issued_at = pd.Timestamp(issued_at or pd.Timestamp.now(tz="UTC"))
    issued_at = issued_at.tz_localize("UTC") if issued_at.tzinfo is None else issued_at
    # Issue time only (user ruling 2026-11-28): the model run stays in the archive and status.json.
    issue_line = f"Issued {issued_at.tz_convert(IST):%a %d %b, %H:%M} IST"
    sub = " · ".join(_e(x) for x in (site.unit_type, site.state) if x)
    # CHG-1057 option A (user 2026-12-01): a partner lockup at the right, [Resilience Actions | IRT], both
    # exactly LOCKUP_H px high with a hairline divider (fixed heights keep them level on every screen).
    logos = (f'<table role="presentation" align="right" cellpadding="0" cellspacing="0"><tr>'
             f'<td valign="middle" style="padding-right:8px;border-right:1px solid {LOCKUP_RULE}">'
             f'<img class="ra-logo" src="cid:ralogo" width="{RA_LOGO_W}" height="{LOCKUP_H}" alt="Resilience Actions, a Re Sustainability '
             f'Initiative" style="display:block;border:0;width:{RA_LOGO_W}px;height:{LOCKUP_H}px"></td>'
             f'<td valign="middle" style="padding-left:8px">'
             f'<img class="irt-logo" src="cid:logo" width="{IRT_LOCKUP_W}" height="{LOCKUP_H}" alt="IRT" '
             f'style="display:block;border:0;width:{IRT_LOCKUP_W}px;height:{LOCKUP_H}px"></td></tr></table>')
    header = (f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="table-layout:fixed"><tr>'
              f'<td width="56%" valign="top" style="overflow-wrap:anywhere;word-wrap:break-word;padding-right:8px">'
              f'<h1 style="margin:0 0 4px;{FONT};font-size:{site_name_px(site.label)}px;line-height:1.2;color:{INK}">'
              f'{_e(site.label)}</h1>'
              f'<p style="margin:0 0 3px;{FONT};font-size:14px;color:{MUTED}">{sub}</p>'
              f'<p style="margin:0;{FONT};font-size:12px;line-height:1.4;color:{MUTED}">{issue_line}</p></td>'
              f'<td width="44%" valign="top" align="right">{logos}</td>'
              f'</tr></table>')
    if days.empty:
        body = (f'{_gap(16)}<p style="{FONT};font-size:15px;color:{INK}">No forecast could be prepared for this '
                f'site from this forecast run. The next bulletin will follow as usual.</p>')
        return _page(site, header + body, subject)

    days = days.sort_values("day_no")
    first = days.iloc[0]
    full, outlook = days[~days["outlook"].astype(bool)], days[days["outlook"].astype(bool)]

    # CHG-1062: two-tier heavy-rain banner (user 2026-12-02): red warning, amber "possible nearby".
    warn, nearby = heavy_days(days, "warning"), heavy_days(days, "nearby")
    notice = ""
    if len(warn):
        when = "; ".join(f"{day_name(r.day_start, r.day_no)}: {str(r.heavy_class).lower()} rain, likely up to "
                         f"{r.heavy_mm:.0f} mm" for r in warn.itertuples())
        notice += (f'{_gap(14)}<table role="presentation" width="100%" cellpadding="0" cellspacing="0" bgcolor="{HEAVY_BG}" '
                   f'style="background-color:{HEAVY_BG};border-left:4px solid {HEAVY_RED}"><tr><td style="padding:10px 12px;{FONT};'
                   f'font-size:14px;line-height:1.45;color:#5c1a14"><b>Heavy rain warning</b> &nbsp;{_e(when)}. '
                   f'IMD classes 64.5 mm or more in a day as heavy rain.</td></tr></table>')
    if len(nearby):
        when = "; ".join(f"{day_name(r.day_start, r.day_no)}: up to {r.heavy_mm:.0f} mm within 25 km"
                         for r in nearby.itertuples())
        notice += (f'{_gap(10)}<table role="presentation" width="100%" cellpadding="0" cellspacing="0" bgcolor="{NEARBY_BG}" '
                   f'style="background-color:{NEARBY_BG};border-left:4px solid #d4a72c"><tr><td style="padding:8px 12px;{FONT};'
                   f'font-size:13px;line-height:1.45;color:{NEARBY_INK}"><b>Heavy rain possible nearby</b> &nbsp;{_e(when)}. '
                   f'Less certain than a warning.</td></tr></table>')

    # The summary sentence and 7-day line above "Today" were dropped on user feedback (CHG-1053,
    # 2026-11-30); the subject line keeps the 3-day headline.
    # The drying fact keeps its label and its value as two unbreakable pieces that may wrap apart: held on
    # one line, "Potential drying condition [chip] 2.9 mm/day · rain likely" is wider than a phone (CHG-1057).
    # CHG-1057: humidity and wind on one line, the drying condition on its own line below
    facts = (" &nbsp;·&nbsp; ".join((
        _nowrap(f"<b>Humidity</b> {_num(first.rh_mean_pct, '{:.0f}%')}"),
        _nowrap(f"<b>Wind</b> {_e(wind_text(first.wind_from, first.wind_kmh, first.gust_kmh))} km/h"
                + (f" ({_e(first.beaufort_name)})" if _ok(getattr(first, "beaufort_name", None)) else ""))))
        + "<br>" + _nowrap(f"<b>{DRYING_LABEL}</b>") + " "
        + _drying_cell(first.drying, first.et0_mm, first.rain_chance, glue=True))
    panel = (f'{_gap(16)}<table role="presentation" width="100%" cellpadding="0" cellspacing="0" bgcolor="{PANEL}" '
             f'style="background-color:{PANEL};border-radius:{12 if PREMIUM else 10}px'
             + (';background-image:linear-gradient(180deg,#fffaea 0%,#fff3cc 45%,#ffe8a6 100%);border:1px solid #f3dc97;'
                'box-shadow:inset 0 1px 0 rgba(255,255,255,.95),0 2px 6px rgba(140,100,20,.10)' if PREMIUM else '')
             + f'"><tr><td style="padding:14px">'
             f'<p style="margin:0 0 8px;{FONT};font-size:13px;color:{MUTED}">Today, {_e(first.day_label)}</p>'
             + (f'<p style="margin:0 0 10px;{FONT};font-size:14px;line-height:1.45;color:{HEAVY_RED}"><b>'
                f'{_e(heavy_tier(first)[1])} rain warning today:</b> likely up to {heavy_tier(first)[2] or 0:.0f} mm</p>'
                if heavy_tier(first)[0] == "warning" else "")
             + f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>'
             f'<td width="70" valign="top">{_icon(first.rain_chance, 62, first.cloud_pct)}</td>'
             f'<td valign="top" style="{FONT};font-size:14px;color:#514136;padding-right:8px">'
             + _nowrap(f'<span style="font-size:{32 if PREMIUM else 24}px;font-weight:{"normal" if PREMIUM else "bold"};'
                       f'letter-spacing:{"-.02em" if PREMIUM else "0"};color:{INK}">{_num(first.tmax_c)}°</span>'
                       f'<span style="font-size:18px;color:{MUTED}"> / {_num(first.tmin_c)}°C</span>')
             + f'<br>high / low' + (f'<br><span style="color:{INK}">{icon_word(first.rain_chance, first.cloud_pct)}</span>'
                                     if icon_word(first.rain_chance, first.cloud_pct) else "") + '</td>'
             f'<td width="50%" valign="top" style="{FONT};font-size:14px;line-height:1.55;color:#514136">'
             f'<b style="color:{BLUE};font-size:18px">{_pct(first.rain_chance)}</b> probability of rain '
             f'<span style="font-size:12px;color:{MUTED};white-space:nowrap">(2.5 mm+)</span><br>'
             f'<b>{mm_range(first.rain_low_mm, first.rain_high_mm)}</b> likely'
             # may wrap (only "12 mm" stays together): held on one line it made the panel wider than a phone
             + (f' &nbsp;·&nbsp; up to <b style="white-space:nowrap">{possible_mm(first):.0f} mm</b> possible'
                if possible_mm(first) else "")
             + '</td></tr></table>'
             f'<p style="margin:10px 0 0;{FONT};font-size:14px;line-height:1.7;color:#514136">{facts}</p>'
             f'</td></tr></table>')

    # CHG-1057 (feedback 2026-12-01): time order — week 1 forecast, its details (timing dropped), then
    # the week 2 outlook. Every number appears once.
    # day on two lines ("Wed" over "03"): the fifth column (CHG-1062) must still fit a 360 px phone
    short = lambda r: r.day_start.tz_convert(IST).strftime("%a<br>%d")  # noqa: E731
    drying_head = (f'{DRYING_LABEL}<br><span style="font-weight:normal;font-size:11px">'
                   f'({DRYING_UNIT.replace("evapotranspiration", "evapo&shy;transpiration")})</span>')
    wbgt_head = f'{WBGT_HEAD}<br><span style="font-weight:normal;font-size:11px">({WBGT_UNIT})</span>'
    # CHG-1062: outdoor WBGT where the timing column was; Beaufort name under the wind
    wind_head = 'Wind (gust)<br><span style="font-weight:normal;font-size:11px">(km/h)</span>'
    details = _table(["Day", wbgt_head, "Humid&shy;ity", wind_head, drying_head],
                     [[short(r), _wbgt_cell(getattr(r, "wbgt_max_c", None), getattr(r, "wbgt_band", None)),
                       _num(r.rh_mean_pct, "{:.0f}%"),
                       _wind_cell(r.wind_from, r.wind_kmh, r.gust_kmh, getattr(r, "beaufort_name", None)),
                       _drying_cell(r.drying, r.et0_mm, r.rain_chance, small=True)]
                      for r in full.itertuples()])
    week2 = (_gap(22) + _strip(outlook, "Week 2 outlook", "Less certain than week 1; same layout.", muted=True)
             if len(outlook) else "")
    body = (header + notice + panel + _gap(22)
            + _strip(full, "Week 1 forecast", WEEK1_LEGEND, muted=False)
            + _gap(18) + _h2("Week 1 forecast details", f"Outdoor WBGT, humidity, wind and {DRYING_LABEL.lower()}") + details
            + week2)
    return _page(site, body, subject, members)


def _strip(rows: pd.DataFrame, title: str, sub: str, muted: bool) -> str:
    """7 day columns: day, icon, high/low, rain-chance bar, chance, likely rain (mm). ``muted`` = lighter
    colours for the less certain outlook (no opacity: Outlook ignores it)."""
    ink, chance_c, mm_c = (MUTED, "#5f86b5", "#8a7a6b") if muted else (INK, BLUE, "#514136")
    cells = []
    for i, r in enumerate(rows.itertuples()):
        bg = ' bgcolor="#fff4df"' if (i == 0 and not muted) else ""
        d = r.day_start.tz_convert(IST)
        # CHG-1062: a heavy-rain warning day gets a red outline and a "Heavy" tag (week 1 only)
        warn = (not muted) and heavy_tier(r)[0] == "warning"
        edge = f"border:2px solid {HEAVY_RED};" if warn else ""
        tag = (f'<br><span style="display:inline-block;margin-top:2px;padding:0 4px;border-radius:6px;background-color:{HEAVY_RED};'
               f'color:#ffffff;font-size:10px;font-weight:bold;letter-spacing:.02em">HEAVY</span>') if warn else ""
        cells.append(f'<td width="14%" align="center" valign="top"{bg} style="padding:8px 2px;{edge}{FONT};font-size:14px;color:{ink}">'
                     f'<b>{d:%a}</b><br><span style="color:{MUTED}">{d:%d}</span>{tag}'
                     f'<div style="margin:4px 0">{_icon(r.rain_chance, 30, r.cloud_pct)}</div>'
                     f'<b>{_num(r.tmax_c)}°</b><br><span style="color:{MUTED}">{_num(r.tmin_c)}°</span>'
                     f'<div style="margin:6px 0 2px">{_bar(r.rain_chance, muted=muted)}</div>'
                     f'<b style="color:{chance_c}">{_pct(r.rain_chance)}</b><br>'
                     f'<span style="font-size:12px;color:{mm_c};white-space:nowrap">'
                     f'{mm_range(r.rain_low_mm, r.rain_high_mm, unit=False)}</span>'
                     + (f'<br><span style="font-size:11px;color:{MUTED};white-space:nowrap">({possible_mm(r):.0f})</span>'
                        if possible_mm(r) else "") + '</td>')
    return (_h2(title, sub) + '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="table-layout:fixed;'
            f'border-top:1px solid {RULE};border-bottom:1px solid {RULE}"><tr>{"".join(cells)}</tr></table>')


def _page(site, body: str, subject: str, members: int = 0) -> str:
    reply_to = MAIL_REPLY_TO or "info@resilience.org.in"
    reply = f"mailto:{reply_to}?subject={quote('Re: ' + subject if subject else 'IRT Forecasts')}"
    a = lambda url, text: f'<a href="{url}" style="color:{BLUE}">{_e(text)}</a>'  # noqa: E731
    # CHG-1056 (feedback 2026-11-30): plain notes first, then what ET0 is and the benchmark, then the
    # links, then numbered references, so a Site Head reads the useful part first.
    items = [
        f"<b>Probability of rain:</b> the share of {members or 81} forecasts (ECMWF and NOAA) that give at least 2.5 mm "
        "that day.",
        "<b>Rain (mm):</b> the likely range, the middle half of those forecasts; small amounts can fall on a day with a "
        "low probability.",
        "<b>Heavier rain possible</b> (in brackets; \"up to N mm possible\" for today): the wettest 1 in 10 ECMWF "
        "forecasts within 25 km of the site [2]. Shown only when well above the likely range.",
        f"<b>{DRYING_LABEL}:</b> how strongly the weather dries wet ground and open surfaces, from the reference "
        "evapotranspiration (ET0, table below). Rain does not change it; rainy days (probability 50% or more) "
        "are marked \"rain likely\".",
        "<b>Icons:</b> rain likely, 50% or more (three drops); rain possible, 20–49% (one drop); on dry days the "
        "daytime sky (08:30–17:30 IST, ECMWF cloud cover): clear below 30% cloud, partly cloudy 30–70%, cloudy "
        "70% or more.",
        f"<b>{WBGT_HEAD} (°C):</b> the day's peak heat stress outdoors in the sun (table below). Days 1–7 only.",
        f"<b>Heavy rain warning:</b> {_e(HEAVY_ABOUT)}",
        f"<b>Wind</b> {_e(WIND_ABOUT)}",
        "Each day runs from 05:30 to 05:30 IST. Days 8–14 are less certain.",
    ]
    note_items = "".join(f'<li style="margin:0 0 5px">{x}</li>' for x in items)
    refs = "".join(f'<li style="margin:0 0 4px">{r}</li>' for r in (
        f"{_e(FAO56_REF)} {a(FAO56_URL, 'Chapter 1: reference evapotranspiration and Table 2')}",
        f"{_e(NMEP_REF)} {a(NMEP_URL, 'doi:10.1175/MWR-D-16-0400.1')}",
        f"{_e(LILJEGREN_REF)} {a(LILJEGREN_URL, 'doi:10.1080/15459620802310770')}",
        f"{_e(BEAUFORT_REF)} {a(BEAUFORT_URL, 'weather.metoffice.gov.uk')}",
        f"{_e(ISO7243_REF)} {a(ISO7243_URL, 'iso.org')}",
        f"{_e(MILITARY_REF)} {a(MILITARY_URL, 'army.mil')}"))
    head = 'style="margin:0 0 6px;font-size:13px;color:#514136"'
    footer = (f'{_gap(22)}<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="border-top:1px solid {RULE}">'
              f'<tr><td style="padding:14px 2px 0;{FONT};font-size:12px;line-height:1.55;color:{MUTED}">'
              f'<p {head}><b>How to read this forecast</b></p>'
              f'<ul style="margin:0 0 12px;padding-left:18px">{note_items}</ul>'
              f'<p {head}><b>What is reference evapotranspiration (ET0)?</b></p>'
              f'<p style="margin:0 0 8px">{_e(ET0_ABOUT)}</p>' + _drying_table()
              + f'<p style="margin:4px 0 12px;font-size:11px">{_e(DRYING_NOTE)}</p>'
              f'<p {head}><b>What is outdoor WBGT?</b></p>'
              f'<p style="margin:0 0 8px">{_e(WBGT_ABOUT)}</p>'
              + _band_table((f"{WBGT_HEAD} (°C)", "Heat stress"), wbgt_band_rows(), HEAT)
              + f'<p style="margin:4px 0 12px;font-size:11px">{_e(WBGT_NOTE)} {_e(WBGT_ACCURACY)}</p>'
              f'<p style="margin:0 0 6px">All sites and maps: {a(DASHBOARD_URL, "forecast dashboard")}. '
              f'Past forecasts: {a(ARCHIVE_URL, "forecast archive")}.</p>'
              f'<p style="margin:0 0 12px">Questions or feedback? {a(reply, "Reply to this email")}. This bulletin '
              f'describes the expected weather; operational decisions remain with the site team.</p>'
              f'<p {head}><b>References</b></p>'
              f'<ol style="margin:0;padding-left:18px">{refs}</ol></td></tr></table>')
    return ('<!doctype html><html lang="en"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width, initial-scale=1.0">'
            f'<title>IRT Forecasts | {_e(site.label)}</title>{_wide_logo_style()}</head>'
            f'<body style="margin:0;background-color:#f8f5ef">'
            '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" bgcolor="#f8f5ef"><tr>'
            '<td align="center" style="padding:16px 6px">'
            '<!--[if mso]><table role="presentation" width="660" cellpadding="0" cellspacing="0"><tr><td><![endif]-->'
            + _card(body + footer)
            + '<!--[if mso]></td></tr></table><![endif]--></td></tr></table></body></html>')


def _wide_logo_style() -> str:
    """CHG-1058: the header lockup at LOCKUP_H_WIDE px on screens WIDE_MIN_PX or wider. ``!important``
    beats the inline phone size; Gmail keeps class selectors in a head ``<style>``."""
    return ('<style type="text/css">'
            f'@media only screen and (min-width:{WIDE_MIN_PX}px){{'
            f'.ra-logo{{width:{RA_LOGO_W_WIDE}px !important;height:{LOCKUP_H_WIDE}px !important}}'
            f'.irt-logo{{width:{IRT_LOCKUP_W_WIDE}px !important;height:{LOCKUP_H_WIDE}px !important}}}}'
            '</style>')


def _brand_stripe() -> str:
    """A: a 5 px multicolour bar in the logo's colours (plain table cells, shown by every client)."""
    cells = "".join(f'<td height="5" bgcolor="{c}" style="background-color:{c};font-size:0;line-height:0">&nbsp;</td>'
                    for c in BRAND_STRIPE)
    return (f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="table-layout:fixed">'
            f'<tr>{cells}</tr></table>')


def _card(inner: str) -> str:
    """The white card; with PREMIUM, the brand stripe on top (A) and a hairline border, rounded corners
    and a soft shadow (D, ignored by Outlook desktop)."""
    if not PREMIUM:
        return ('<table role="presentation" width="100%" cellpadding="0" cellspacing="0" bgcolor="#ffffff" '
                f'style="max-width:660px"><tr><td style="padding:22px 16px 20px">{inner}</td></tr></table>')
    return ('<table role="presentation" width="100%" cellpadding="0" cellspacing="0" bgcolor="#ffffff" '
            'style="max-width:660px;border:1px solid #e9dfcd;border-radius:14px;border-collapse:separate;overflow:hidden;'
            'box-shadow:0 6px 24px rgba(70,50,20,.10),0 1px 3px rgba(70,50,20,.06)">'
            f'<tr><td style="padding:0;border-radius:14px 14px 0 0;overflow:hidden">{_brand_stripe()}</td></tr>'
            f'<tr><td style="padding:22px 18px 22px">{inner}</td></tr></table>')


def preview(html_text: str) -> str:
    """The same HTML with the cid: images inlined, for viewing in a browser (not for email)."""
    import base64

    for cid, data in images().items():
        html_text = html_text.replace(f"cid:{cid}", "data:image/png;base64," + base64.b64encode(data).decode())
    return html_text
