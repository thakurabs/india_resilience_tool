"""ReEWS daily bulletin (CHG-1018a)."""
from __future__ import annotations

from email import policy
from email.parser import BytesParser

import numpy as np
import pandas as pd
import pytest

from early_warning import bulletin as b
from early_warning.sites import Site
from early_warning.tests.test_met_daily import _synthetic

RUN = pd.Timestamp("2026-11-24T12:00Z")
SITE = Site("S1", "Test landfill", "Tamil Nadu", 13.4, 80.1, short_name="Test <&>", unit_type="IWM")


def _ifs_ens(rates_mm_h: list[float], last_h: int = 360) -> pd.DataFrame:
    """ECMWF-ensemble archive rows: member m rains rates_mm_h[m] every hour (3-hourly then 6-hourly steps)."""
    steps = list(range(3, 145, 3)) + list(range(150, last_h + 1, 6))
    return pd.DataFrame([{"site_id": "S1", "model": "ifs_ens", "member": m, "run_time": RUN, "step_h": h,
                          "valid_time": RUN + pd.Timedelta(hours=h), "tp_mm_since_run_start": r * h}
                         for m, r in enumerate(rates_mm_h) for h in steps])


def _gefs(rate_mm_h: float, last_h: int = 360) -> pd.DataFrame:
    """GEFS long rows: one member, 6-hour rain buckets."""
    return pd.DataFrame([{"site_id": "S1", "model": "gefs", "member": 0, "run_time": RUN, "short_name": "tp",
                          "step_type": "accum", "start_step": h - 6, "end_step": h, "value": rate_mm_h * 6}
                         for h in range(6, last_h + 1, 6)])


def _tables(rates=(0.0, 1.0, 0.05), gefs_rate: float | None = 1.0) -> dict:
    return {"ifs_ens": _ifs_ens(list(rates)), "gefs": None if gefs_rate is None else _gefs(gefs_rate),
            "ifs_oper_sfc": _synthetic(RUN, last_h=360)}


def test_rain_summary_chance_and_spread():
    m = pd.DataFrame({"site_id": "S1", "day_end": RUN, "model": ["ifs_ens"] * 3 + ["gefs"],
                      "member": [0, 1, 2, 0], "rain_mm": [0.0, 2.5, 10.0, 2.4]})
    r = b.rain_summary(m).iloc[0]
    assert (r.members, r.ifs_members, r.gefs_members) == (4, 3, 1)
    assert r.rain_chance == pytest.approx(0.5)  # 2.5 counts, 2.4 does not
    assert r.rain_low_mm == pytest.approx(np.quantile([0, 2.4, 2.5, 10], 0.25))
    assert b.rain_summary(m.iloc[0:0]).empty


def test_daily_rain_members_joins_both_ensembles_on_ist_days():
    d = b.daily_rain_members(_ifs_ens([1.0]), _gefs(0.5))
    assert set(d["model"]) == {"ifs_ens", "gefs"}
    assert (d["day_end"].dt.hour == 0).all()  # 00 UTC = 05:30 IST
    assert d[d.model == "ifs_ens"]["rain_mm"].iloc[0] == pytest.approx(24.0)
    assert d[d.model == "gefs"]["rain_mm"].iloc[0] == pytest.approx(12.0)
    assert b.daily_rain_members(None, None).empty


def test_rain_timing_blocks_and_names():
    t = b.rain_timing(_ifs_ens([1.0, 1.0, 0.0]))
    assert set(t["block_end"].dt.hour) == {0, 6, 12, 18}
    assert t["chance"].unique().tolist() == pytest.approx([2 / 3])
    day_start = pd.Timestamp("2026-11-25T00:00Z")
    assert b._timing_text(t, day_start, day_start + pd.Timedelta(days=1)) == "morning, afternoon, evening, night"
    assert b._timing_text(b.rain_timing(_ifs_ens([1.0, 0.0, 0.0])), day_start, day_start + pd.Timedelta(days=1)) == ""


def test_bulletin_days_full_days_1_to_14_only():
    d = b.bulletin_days(_tables(), [SITE])
    assert d["day_no"].tolist() == list(range(1, 15))
    assert d["outlook"].tolist() == [False] * 7 + [True] * 7
    # 12 UTC run: day 1 is the first full 00-00 UTC day, the partial first 12 h are not shown
    assert d["day_start"].iloc[0] == pd.Timestamp("2026-11-25T00:00Z")
    assert (d["day_end"] - d["day_start"] == pd.Timedelta(days=1)).all()
    assert d["members"].eq(4).all() and d["rain_chance"].eq(0.5).all()
    from early_warning.met_daily import drying_class
    assert d["drying"].tolist() == [drying_class(e) for e in d["et0_mm"]]   # CHG-1057: rain does not override
    assert d["wind_kmh"].iloc[0] == pytest.approx(18.0) and d["wind_from"].iloc[0] == "E"


def test_bulletin_days_survives_missing_gefs_and_needs_ecmwf():
    d = b.bulletin_days(_tables(gefs_rate=None), [SITE])
    assert len(d) == 14 and d["members"].eq(3).all() and d["gefs_members"].eq(0).all()
    assert d["rain_chance"].iloc[0] == pytest.approx(1 / 3)
    assert d["drying"].iloc[0] in {"Low", "Moderate", "High", "Very high"}
    no_main = _tables()
    no_main["ifs_oper_sfc"] = None
    assert b.bulletin_days(no_main, [SITE]).empty
    dry = b.bulletin_days(_tables(rates=(0.0, 0.0, 0.0), gefs_rate=0.0), [SITE])
    assert dry["rain_chance"].eq(0).all() and dry["rain_timing"].eq("").all()


def test_site_headline():
    d = b.bulletin_days(_tables(), [SITE])
    assert b.site_headline(d)[0].startswith("Rain likely Wed 25")
    dry = b.bulletin_days(_tables(rates=(0.0, 0.0, 0.0), gefs_rate=0.0), [SITE])
    assert b.site_headline(dry) == ("No rain likely in the next 3 days", 0.0)
    assert b.site_headline(dry.iloc[0:0])[0] == "No forecast available"


def test_write_outbox_emails(tmp_path):
    d = b.bulletin_days(_tables(), [SITE])
    other = Site("S2", "No data site", "Delhi", 28.6, 77.2, short_name="Empty", unit_type="BMW")
    paths = b.write_outbox("2026112412", d, [SITE, other], outbox=tmp_path)
    assert [p.name for p in paths] == ["S1.eml", "S2.eml"] and paths[0].parent == tmp_path / "2026112412"
    msg = BytesParser(policy=policy.default).parse(paths[0].open("rb"))
    assert msg["To"] == b.NO_ADDRESS and msg["Subject"].startswith("Test <&>, ") and ": Rain likely" in msg["Subject"]
    text = msg.get_body(("plain",)).get_content()
    page = msg.get_body(("html",)).get_content()
    assert "DAYS 1-7" in text and "DAYS 8-14 (outlook, less certain)" in text and "Tue 08" in text
    assert "Next 7 days:" not in text and "Reply to this email (info@resilience.org.in)" in text and "(-)" not in text
    assert "Test &lt;&amp;&gt;" in page and "<table" in page
    # CHG-1034: email-safe HTML: cid images attached, none of the constructs Gmail/Outlook strip
    assert "cid:logo" in page and "data:image" not in page
    assert 'href="mailto:info@resilience.org.in?subject=Re%3A%20Test' in page  # reply link with subject
    assert "Next 7 days:" not in page and "forecast dashboard" in page and "ReEWS" not in page
    assert "Issued " in page and "from the forecast of" not in page and "from the forecast of" not in text
    # CHG-1056: numbered references at the end; FAO-56 linked to Chapter 1's ET0 section (with Table 2)
    fao = "https://www.fao.org/4/X0490E/x0490e04.htm#reference%20crop%20evapotranspiration%20(eto)"
    assert f'<a href="{fao}" style="color:#185abc">' in page and "Allen, R.G., Pereira, L.S., Raes, D. and Smith, M. (1998)" in page
    assert f"[1] Allen, R.G., Pereira, L.S., Raes, D. and Smith, M. (1998)" in text and fao in text
    assert "What is reference evapotranspiration (ET0)?" in page and "What is reference evapotranspiration (ET0)?" in text
    for rng, cls in (("Below 2.0", "Low"), ("2.0–4.0", "Moderate"), ("4.0–6.0", "High"), ("6.0 and above", "Very high")):
        assert f">{rng}</td>" in page and f">{cls}</span>" in page and rng.replace("–", "-") in text.replace("–", "-")
    assert "proposed operational thresholds, not published universal drying-condition thresholds" in page
    assert "(05:30–05:30 IST)" not in page and "cid:ralogo" in page                # CHG-1057
    assert page.index("Week 1 forecast<") < page.index("Week 1 forecast details") < page.index("Week 2 outlook")
    assert ">Timing</th>" not in page and "Timing" not in text.split("DAYS 8-14")[0].split("\n")[3]   # column dropped
    archive = "https://resilienceaction.maps.arcgis.com/apps/dashboards/5a6d655c9fb44a45bda03b86d98b4c0c"
    assert f'href="{archive}"' in page and f"Past forecasts: {archive}" in text
    assert page.index("How to read this forecast") < page.index("What is reference") < page.index(">References<")
    assert not any(k in page for k in ("<input", ":checked", "clip-path", "display:grid", "position:absolute"))
    # CHG-1058: the only <style> is the wide-screen logo rule; the inline (phone) default stays 38 px
    from early_warning import bulletin_html as bh
    assert page.count("<style") == 1 and page.index("<style") < page.index("</head>")
    style = page[page.index("<style"):page.index("</style>")]
    assert f"@media only screen and (min-width:{bh.WIDE_MIN_PX}px)" in style and "max-width" not in style
    assert f".ra-logo{{width:{bh.RA_LOGO_W_WIDE}px !important;height:{bh.LOCKUP_H_WIDE}px !important}}" in style
    assert f".irt-logo{{width:{bh.IRT_LOCKUP_W_WIDE}px !important;height:{bh.LOCKUP_H_WIDE}px !important}}" in style
    assert 'class="ra-logo" src="cid:ralogo" width="93" height="38"' in page and "width:93px;height:38px" in page
    assert 'class="irt-logo" src="cid:logo" width="24" height="38"' in page and "width:24px;height:38px" in page
    related = [p for p in msg.walk() if p.get_content_maintype() == "image"]
    from early_warning.bulletin_html import IMAGES
    used = sorted(f"<{c}>" for c in IMAGES if f"cid:{c}" in page)
    assert sorted(p["Content-ID"] for p in related) == used and {"<logo>", "<ralogo>"} <= set(used)  # only images used
    assert all(p.get_content_disposition() == "inline" and p.get_filename() is None for p in related)
    assert page.count("Week 2 outlook") == 1 and page.count("Week 1 forecast details") == 1
    assert "Days 8–14 outlook" not in page and len(paths[0].read_bytes()) < 102_000  # Gmail clips at 102 kB
    assert "cover" not in text.lower() and "alert" not in text.lower()
    empty = BytesParser(policy=policy.default).parse(paths[1].open("rb"))
    assert "No forecast could be prepared" in empty.get_body(("plain",)).get_content()


def test_subject_line_is_site_date_and_short_headline():
    rt = RUN
    d = b.bulletin_days(_tables(), [SITE])
    assert b.subject_line(SITE, d, rt) == "Test <&>, Wed 25 Nov: Rain likely " + ", ".join(
        t.tz_convert(b.IST).strftime("%a") for t in d[(d.day_no <= 3) & (d.rain_chance >= 0.5)]["day_start"])
    dry = d.assign(rain_chance=0.1)
    assert b.subject_line(SITE, dry, rt) == "Test <&>, Wed 25 Nov: Dry next 3 days"
    some = d.assign(rain_chance=0.1)
    some.loc[some.day_no == 2, "rain_chance"] = 0.35
    assert b.subject_line(SITE, some, rt) == "Test <&>, Wed 25 Nov: Rain possible (up to 35%)"
    assert b.subject_line(SITE, d.iloc[0:0], rt) == "Test <&>, Wed 25 Nov: No forecast available"
    assert "ReEWS" not in b.subject_line(SITE, d, rt)


def test_week_totals_sum_each_member_before_taking_percentiles():
    day = lambda i: pd.Timestamp("2026-11-25T00:00Z") + pd.Timedelta(days=i)  # noqa: E731
    days = pd.DataFrame({"site_id": "S1", "day_no": range(1, 8), "day_end": [day(i) for i in range(1, 8)]})
    # 4 members with constant daily rain 0, 1, 2, 3 mm -> weekly 0, 7, 14, 21; one member misses a day
    rows = [{"site_id": "S1", "model": "ifs_ens", "member": m, "day_end": day(i), "rain_mm": float(m)}
            for m in range(4) for i in range(1, 8)]
    rows += [{"site_id": "S1", "model": "gefs", "member": 9, "day_end": day(i), "rain_mm": 99.0} for i in range(1, 7)]
    w = b.week_totals(pd.DataFrame(rows), days)
    assert w["week_low_mm"].iloc[0] == pytest.approx(5.25) and w["week_high_mm"].iloc[0] == pytest.approx(15.75)
    assert b.week_totals(pd.DataFrame(columns=["site_id", "model", "member", "day_end", "rain_mm"]), days).empty


def test_bulletin_days_carry_week_range_and_wet_days():
    d = b.bulletin_days(_tables(), [SITE])
    assert d["week_high_mm"].nunique() == 1 and d["week_high_mm"].iloc[0] >= d["week_low_mm"].iloc[0] >= 0
    assert d["wet_days"].iloc[0] == 7  # every day has a 50 % chance in the synthetic run


def test_summary_sentence_groups_wet_and_dry_runs():
    from early_warning.bulletin_html import summary
    t0 = pd.Timestamp("2026-11-26T00:00Z")
    def days(chances, high=8.0):
        return pd.DataFrame({"day_no": range(1, len(chances) + 1), "rain_chance": chances, "rain_high_mm": high,
                             "day_start": [t0 + pd.Timedelta(days=i) for i in range(len(chances))]})
    assert summary(days([0.68, 0.77, 0.44, 0.0, 0.05, 0.35, 0.70])) == (
        "Rain likely today and tomorrow (0–8 mm a day); dry Sun and Mon; rain likely Wed (0–8 mm).")
    assert summary(days([0.0] * 7)) == "Dry for the next 7 days."
    assert summary(days([0.0, 0.3, 0.0, 0.0, 0.25, 0.0, 0.0])) == "Mostly dry; showers possible tomorrow, Mon."
    assert summary(days([0.9] * 7, high=20)) == "Rain likely today–Wed (0–20 mm a day)."
    with_low = days([0.6] + [0.0] * 6).assign(rain_low_mm=2.2, rain_high_mm=5.4)
    assert summary(with_low) == "Rain likely today (2–5 mm); dry tomorrow–Wed."   # no "up to" in the summary


def test_wind_text_heavy_rain_notice_and_drying_chip():
    from early_warning import bulletin_html as h
    assert h.wind_text("NNE", 7.2, 27.4) == "NNE 7, gust 27" and h.wind_text("N", 11, float("nan")) == "N 11"
    assert h.mm_range(2.2, 6.4) == "2–6 mm" and h.mm_range(0, 0.3) == "0 mm" and h.mm_range(1, float("nan")) == "—"
    d = b.bulletin_days(_tables(), [SITE])
    assert h.heavy_days(d).empty
    wet = d.assign(rain_high_mm=70.0)
    page = h.render_html(SITE, wet, RUN, 81, subject="S")
    # CHG-1062: likely rain at the site >= 64.5 mm -> red "Heavy rain warning", day tag, Today line, subject prefix
    assert "<b>Heavy rain warning</b>" in page and "heavy rain, likely up to 70 mm" in page and "64.5 mm" in page
    assert ">HEAVY</span>" in page and "Heavy rain warning today:</b> likely up to 70 mm" in page
    assert b.subject_line(SITE, wet, RUN).startswith("Heavy rain warning ")
    very = d.assign(rain_high_mm=120.0)
    assert "very heavy rain, likely up to 120 mm" in h.render_html(SITE, very, RUN, 81, subject="S")
    assert b.subject_line(SITE, very, RUN).startswith("Very heavy rain warning ")
    dry_page = h.render_html(SITE, d, RUN, 81, subject="S")
    assert "Heavy rain warning</b>" not in dry_page and ">HEAVY</span>" not in dry_page
    assert not b.subject_line(SITE, d, RUN).startswith("Heavy")
    assert "#fbdcc8" in h._chip("Low") and "#d6efd8" in h._chip("Very high") and h._chip(None) == "—"   # orange / green


def test_consistency_guard_timing_wording_follows_the_chance():
    from early_warning import bulletin_html as h
    assert h.timing_phrase(0.68, "afternoon") == "Rain most likely in the <b>afternoon</b>"
    assert h.timing_phrase(0.30, "afternoon") == "Light shower likely in the <b>afternoon</b> (mostly under 2.5 mm)"
    assert h.timing_phrase(0.30, "") == "No part of the day stands out for rain"
    assert h.timing_cell(0.68, "afternoon") == "Afternoon" and h.timing_cell(0.30, "afternoon") == "Afternoon (light)"
    assert h.timing_cell(0.9, "") == "—"


def test_consistency_guard_one_threshold_set_for_icon_summary_and_subject():
    """Regression guard (2026-11-28 audit): a one-drop icon at 10-19 % contradicted 'dry' in the summary."""
    from early_warning import bulletin_html as h
    t0 = pd.Timestamp("2026-11-26T00:00Z")
    for chance in (0.0, 0.05, 0.15, 0.19, 0.20, 0.35, 0.49, 0.50, 0.9):
        icon = h._icon(chance, 30)
        icon_kind = "likely" if "cid:likely" in icon else "possible" if "cid:possible" in icon else "dry"
        days = pd.DataFrame({"day_no": range(1, 8), "rain_chance": [chance] + [0.0] * 6, "rain_high_mm": 5.0,
                             "rain_low_mm": 1.0, "day_start": [t0 + pd.Timedelta(days=i) for i in range(7)]})
        text = h.summary(days)
        summary_kind = "likely" if "rain likely today" in text.lower() else "possible" if "today" in text else "dry"
        subject = b.subject_line(SITE, days, RUN)
        subject_kind = "likely" if "Rain likely" in subject else "possible" if "Rain possible" in subject else "dry"
        assert icon_kind == summary_kind == subject_kind, (chance, icon_kind, summary_kind, subject_kind)


def test_probability_wording_and_no_summary_lines_above_today():
    """CHG-1053 (user feedback 2026-11-30): "probability of rain", no summary sentence or 7-day line."""
    from early_warning import bulletin_html as h
    d = b.bulletin_days(_tables(), [SITE])
    _s, text, page = b.render(SITE, d, RUN)
    assert "probability of rain (2.5 mm+)" in page and "probability</b>" not in page
    assert "Probability of rain:" in page and "Probability of rain:" in text
    assert "chance of rain" not in page.lower() and "chance of rain" not in text.lower()
    assert "daily highs added up" not in page and "daily highs added up" not in text
    assert h.summary(d) not in page and h.summary(d) not in text
    assert page.index("Today, ") < page.index("Week 1")             # the panel now follows the header
    assert "rain possible, 20–49%" in page and "one drop from 10%" not in page


def test_strip_shows_possible_amount_in_brackets_explained_in_the_week_1_legend():
    """CHG-1053: the day columns show "(17)", not "up to 17"; the panel keeps "up to N mm possible"."""
    from early_warning import bulletin_html as h
    d = b.bulletin_days(_tables(), [SITE]).assign(rain_possible_mm=17.0, rain_low_mm=0.0, rain_high_mm=9.0)
    page = h.render_html(SITE, d, RUN, 81, subject="S")
    assert ">(17)</span>" in page and ">up to 17</span>" not in page
    assert "· (heavier rain possible, mm)" in page and "1 day in 10" not in page
    assert "(in brackets; &quot;up to N mm possible&quot; for today)" in page or '(in brackets; "up to N mm possible" for today)' in page
    assert 'up to <b style="white-space:nowrap">17 mm</b> possible' in page   # today's panel keeps the words
    _s, text, _p = b.render(SITE, d, RUN)
    assert "Heavier possible (mm)" in text and "Up to (mm)" not in text



def test_drying_band_with_evaporation_and_rain_flag():
    """CHG-1057: the ET0 band always, the value to one decimal, and "rain likely" beside it on rainy days."""
    from early_warning import bulletin_html as h
    assert h.drying_detail("Very high", 6.2, 0.1) == "6.2 mm/day"
    assert h.drying_detail("Moderate", 3.04, 0.55) == "3.0 mm/day · rain likely"   # rain flagged, class kept
    assert h.drying_detail("Low", 1.96, 0.0) == "1.9 mm/day"             # rounded down: stays inside its band
    assert h.drying_detail("Moderate", 2.0, 0.0) == "2.0 mm/day" and h.drying_detail("High", 5.99, 0.0) == "5.9 mm/day"
    assert h.drying_detail(None, 5.0, 0.0) == "" and h.drying_detail("High", float("nan"), 0.6) == "rain likely"
    d = b.bulletin_days(_tables(), [SITE]).assign(rain_chance=0.1, et0_mm=6.2, drying="Very high")
    _s, text, page = b.render(SITE, d, RUN)
    assert ">6.2 mm/day</span>" in page and "Very high (6.2 mm/day)" in text
    wet = d.assign(rain_chance=0.6, et0_mm=3.0, drying="Moderate")
    _s, text, page = b.render(SITE, wet, RUN)
    # the chip and its value sit in one unbreakable span; "· rain likely" may wrap on its own
    assert '<span style="white-space:nowrap"><span style="display:inline-block' in page and ">3.0 mm/day</span></span>" in page
    assert ">· rain likely</span>" in page
    assert "Moderate (3.0 mm/day · rain likely)" in text
    assert "<b>Potential drying condition</b>" in page and "(reference evapo&shy;transpiration, mm/day)" in page  # soft hyphen: fits 360 px (CHG-1062)
    assert "Potential drying (ET0, mm/day)" in text and ">Drying<" not in page


def test_sky_icon_follows_rain_first_then_cloud_cover():
    from early_warning import bulletin_html as h
    assert [h.sky_class(c) for c in (0, 29.9, 30, 69.9, 70, 100, float("nan"))] == [
        "clear", "clear", "partly", "partly", "cloudy", "cloudy", None]
    assert h.icon_kind(0.6, 5) == "likely" and h.icon_kind(0.3, 5) == "possible"   # rain wins over sky
    assert h.icon_kind(0.1, 10) == "clear" and h.icon_kind(0.1, 50) == "partly" and h.icon_kind(0.0, 90) == "cloudy"
    assert h.icon_kind(0.0, None) is None                                           # dash only without cloud data
    d = b.bulletin_days(_tables(), [SITE]).assign(rain_chance=0.0, cloud_pct=10.0)
    page = h.render_html(SITE, d, RUN, 81, subject="S")
    assert "cid:clear" in page and ">Clear</span>" in page and "cid:likely" not in page
    assert set(h.images(page)) == {"logo", "ralogo", "clear"}                       # only the images used


def test_neighbour_points_cover_25_km_around_the_site_on_the_ecmwf_grid():
    """CHG-1037: ECMWF open data grid starts at 90N, 180E; Bargur's nearest point is 12.25N 78.50E (11.5 km)."""
    from early_warning.fetch_current import neighbour_points
    bargur = Site("BARGUR", "Bargur", "Tamil Nadu", 12.309623, 78.413461)
    pts = neighbour_points((1440, 721, 90.0, 180.0, 0.25, 0.25), [bargur])["BARGUR"]
    flat, la, lo, d = pts[0]
    assert (la, lo) == (12.25, 78.5) and round(d, 1) == 11.5 and flat == round((90 - 12.25) / 0.25) * 1440 + 1034
    assert 1 < len(pts) <= 6 and all(p[3] <= 25.0 for p in pts)


def test_possible_rain_is_the_members_90th_percentile_of_their_wettest_point():
    run = pd.Timestamp("2026-11-26T12:00Z")
    rows = []
    for m in range(10):
        for point, scale in ((0, 1.0), (1, 3.0)):          # point 1 is three times wetter
            for step, cum in ((12, 0.0), (36, 2.0 * (m + 1) * scale)):
                rows.append({"site_id": "S1", "member": m, "run_time": run, "step_h": step, "point": point,
                             "tp_mm_since_run_start": cum})
    p = b.possible_rain(pd.DataFrame(rows))
    day = p[p["day_end"] == pd.Timestamp("2026-11-28T00:00Z")]
    wettest = [2.0 * (m + 1) * 3.0 for m in range(10)]
    assert day["rain_possible_mm"].iloc[0] == pytest.approx(np.percentile(wettest, 90))
    assert b.possible_rain(None).empty


def test_possible_amount_shown_only_when_it_adds_and_feeds_the_heavy_notice():
    from early_warning import bulletin_html as h
    row = lambda n, high: type("R", (), {"rain_possible_mm": n, "rain_high_mm": high})()  # noqa: E731
    assert h.possible_mm(row(11.4, 4.8)) == 11.4
    assert h.possible_mm(row(4.0, 1.0)) is None          # under 5 mm
    assert h.possible_mm(row(9.0, 8.0)) is None          # not well above the likely range
    assert h.possible_mm(row(float("nan"), 2.0)) is None
    dry = lambda n: type("R", (), {"rain_possible_mm": n, "rain_high_mm": 0.0, "rain_chance": 0.14})()  # noqa: E731
    assert h.possible_mm(dry(8.0)) is None and h.possible_mm(dry(12.0)) == 12.0   # dry day: only from 10 mm
    d = b.bulletin_days(_tables(), [SITE]).assign(rain_possible_mm=70.0, rain_high_mm=5.0)
    page = h.render_html(SITE, d, RUN, 81, subject="S")
    # CHG-1062: only the 25 km amount reaches 64.5 mm -> amber "possible nearby", no warning, no tag, no prefix
    assert 'up to <b style="white-space:nowrap">70 mm</b> possible' in page and "<b>Heavy rain possible nearby</b>" in page
    assert "up to 70 mm within 25 km" in page and "Heavy rain warning</b>" not in page and ">HEAVY</span>" not in page
    assert not b.subject_line(SITE, d, RUN).startswith("Heavy")
    assert 'href="https://doi.org/10.1175/MWR-D-16-0400.1"' in page and "Schwartz, C.S. and Sobash, R.A. (2017)" in page


def test_notebook_package_carries_every_email_image():
    """Regression guard (CHG-1057): a new email image missing from the notebook zip would fail the nightly job."""
    from early_warning import notebook_deploy as nd
    from early_warning.bulletin_html import ASSETS, IMAGES
    assert {f"assets/{n}" for n in IMAGES.values()} <= set(nd.DATA_FILES)
    assert all((ASSETS / n).exists() for n in IMAGES.values())


def test_word_under_today_follows_the_icon_and_drying_has_its_own_line():
    """CHG-1057 regression guard: a rain icon was labelled "Clear" (Gummidipoondi, 1 Dec 2026)."""
    from early_warning import bulletin_html as h
    assert h.icon_word(0.28, 10) == "Showers possible" and h.icon_word(0.6, 10) == "Rain likely"
    assert h.icon_word(0.1, 10) == "Clear" and h.icon_word(0.1, 50) == "Partly cloudy" and h.icon_word(0.0, None) is None
    d = b.bulletin_days(_tables(), [SITE]).assign(rain_chance=0.28, cloud_pct=10.0)
    page = h.render_html(SITE, d, RUN, 81, subject="S")
    panel = page[page.index("Today, "):page.index("Week 1 forecast")]
    assert ">Showers possible</span>" in panel and ">Clear</span>" not in panel
    assert "</span><br><span style=\"white-space:nowrap\"><b>Potential drying condition</b>" in panel
    assert "km/h (" in panel  # CHG-1062: Beaufort name after today's wind


def test_wbgt_column_bands_and_footer_chg1062():
    from early_warning import bulletin_html as h
    d = b.bulletin_days(_tables(), [SITE]).assign(wbgt_max_c=30.44, wbgt_band="High", beaufort_name="Gentle breeze")
    d.loc[d["day_no"] > 7, ["wbgt_max_c", "wbgt_band"]] = [float("nan"), None]
    page = h.render_html(SITE, d, RUN, 81, subject="S")
    details = page[page.index("Week 1 forecast details"):page.index("Week 2 outlook") if "Week 2 outlook" in page else None]
    assert "Outdoor WBGT" in details and ">High</span><br><span style=\"white-space:nowrap\">30.4</span>" in details  # number below the pill
    assert ">Gentle breeze</span>" in details
    start = details.index('<th scope="col"')
    heads = details[start:details.index("</tr>", start)]
    assert heads.index("Outdoor WBGT") < heads.index("Humid&shy;ity")     # where the timing column was
    assert "What is outdoor WBGT?" in page and "Below 25.0" in page and "28.0–30.0" in page and "32.0 and above" in page
    assert ">Extreme</span>" in page and "iso.org/standard/67188" in page and "army.mil/article/222263" in page
    assert "doi:10.1080/15459620802310770" in page and "weather.metoffice.gov.uk/guides/coast-and-sea/beaufort-scale" in page
    assert h._wbgt_cell(float("nan"), None) == "—" and "#8e1b14" in h._chip("Extreme", h.HEAT) and "#d9541e" in h._chip("Very high", h.HEAT)
    subject, text, _ = b.render(SITE, d, RUN)
    assert "Outdoor WBGT °C" in text and "30.4 High" in text and ", Gentle breeze" in text and "[3] Liljegren" in text and "[5] ISO 7243:2017" in text and "[6] US Army" in text


def test_plain_text_survives_a_day_without_drying_class():
    """Regression guard (2026-12-02): a NaN drying class made the plain-text table crash (len of float)."""
    d = b.bulletin_days(_tables(), [SITE]).assign(drying=float("nan"), et0_mm=float("nan"))
    subject, text, page = b.render(SITE, d, RUN)
    assert "DAYS 1-7" in text and b._drying_text(next(d.itertuples())) == "—"


def test_wbgt_failure_of_any_kind_never_stops_the_bulletin(monkeypatch):
    """Crash audit 2026-12-02: WBGT is an extra; an unexpected error leaves the column blank."""
    import early_warning.wbgt as w
    monkeypatch.setattr(w, "site_daily_wbgt", lambda *a, **k: (_ for _ in ()).throw(KeyError("valid_time")))
    d = b.bulletin_days(_tables(), [SITE])
    assert len(d) and d["wbgt_max_c"].isna().all()
    b.render(SITE, d, RUN)


def test_missing_member_count_does_not_crash_the_email():
    d = b.bulletin_days(_tables(), [SITE]).assign(members=float("nan"))
    subject, text, page = b.render(SITE, d, RUN)
    assert "81 forecasts" in page


def test_wind_cell_option_b_gust_in_brackets_and_word_below():
    """User choice 2026-12-02: "NE 13 (35)" with the Beaufort word under it; no gust, no brackets."""
    from early_warning import bulletin_html as h
    cell = h._wind_cell("NE", 13.2, 34.6, "Gentle breeze")
    assert "NE 13" in cell and "nowrap\">(35)</span>" in cell and cell.index("(35)") < cell.index("Gentle breeze")
    assert "gust" not in cell
    plain = h._wind_cell("E", 10.0, float("nan"), "Light breeze")
    assert "(" not in plain.split("<br>")[0] and "Light breeze" in plain
    d = b.bulletin_days(_tables(), [SITE])
    page = h.render_html(SITE, d, RUN, 81, subject="S")
    assert "Wind (gust)" in page and "strongest gust in brackets" in page
