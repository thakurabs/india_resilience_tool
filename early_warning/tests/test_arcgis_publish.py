"""ArcGIS payload (CHG-0851): page-identical wording, schema-conformant rows, Esri ring orientation."""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from early_warning import arcgis_publish as ap


def _ms(y, mo, d, h=0, mi=0) -> int:
    return int(datetime(y, mo, d, h, mi, tzinfo=timezone.utc).timestamp() * 1000)


def _site(tier: str, **kw) -> dict:
    days = [{"s": _ms(2026, 11, 11 + i), "e": _ms(2026, 11, 12 + i), "main": 1.0 * i, "wet": 2.0 * i, "m": 0, "n": 50,
             "gfs": 0.5, "gefs_m": 0, "gefs_n": 31, "gust_ifs": 6.0, "gust_ifs_h": 8, "gust_gfs": 3.0} for i in range(8)]
    base = {"id": "HAL", "short": "Haldia", "name": "WBWML Haldia", "state": "West Bengal", "type": "TSDF", "lat": 22.1,
            "lon": 88.1, "tier": tier, "reason": "r", "rank": 1, "mr": 8, "ma": 50, "sm": False, "ws": None, "peak": None,
            "days": days}
    base.update(kw)
    return base


def _today(sites: list[dict]) -> dict:
    return {"threshold": 65.0, "run_ms": _ms(2026, 11, 12), "available_ms": _ms(2026, 11, 12, 7, 34),
            "next_update_ms": _ms(2026, 11, 12, 19, 34), "sites": sites, "community": {}}


def test_watch_email_and_summary_match_page_wording():
    s = _site("watch", ws=_ms(2026, 11, 18, 18, 0))  # 23:30 IST on Wed 18 Nov
    subject, body, note = ap.site_email(s, 65.0)
    assert subject == "Heads-up — heavy rain possible at Haldia around Wed 18 Nov"
    assert body.startswith("Heavy rain of 65 mm or more in 24 hours may reach the site around Wed 18 Nov.")
    assert note == "Example: sent only if this site moves up from Watch to Heads-up."
    assert ap.summary_line(s) == "8 in 50 forecasts show heavy rain · around Wed 18 Nov"


def test_prepare_email_quotes_start_and_peak():
    s = _site("prepare", ws=_ms(2026, 11, 13, 0, 0), peak=82.0, sm=True)
    subject, body, note = ap.site_email(s, 65.0)
    assert subject == "Prepare now — heavy rain expected at Haldia from Fri 13 Nov"
    assert "from 13 Nov, 05:30 IST, up to 82 mm." in body and note == ""


def test_clear_site_has_no_date_and_says_nothing_is_sent():
    s = _site("clear")
    subject, _body, note = ap.site_email(s, 65.0)
    assert subject.endswith("in the coming days") and "Nothing is sent" in note
    assert ap.summary_line(s) == "No heavy rain expected"


def test_best_day_prefers_members_then_main_first_wins_ties():
    s = _site("watch")
    s["days"][3]["m"], s["days"][5]["m"] = 4, 4
    assert ap.best_day(s) is s["days"][5]  # same members, heavier main
    s["days"][5]["main"] = s["days"][3]["main"]
    assert ap.best_day(s) is s["days"][3]  # full tie: the earlier day


def test_payload_rows_use_only_declared_fields():
    payload = ap.build_payload(_today([_site("watch", ws=_ms(2026, 11, 18))]))
    declared = {name: {f["name"] for f in fields} for _i, name, _g, fields, _c in ap.LAYERS}
    for name, feats in payload.items():
        for f in feats:
            assert set(f["attributes"]) <= declared[name], name
    assert len(payload["daily"]) == 8 and "geometry" not in payload["daily"][0]
    assert payload["sites"][0]["attributes"]["tier_order"] == 3


def test_daily_rows_follow_priority_then_day_and_label_on_two_lines():
    """The Dashboard shows the first 8 daily rows (OBJECTID order) when nothing is selected, so rows must be
    written in priority order, then day order, matching the Details panel's top site (CHG-0883)."""
    first, second = _site("watch", rank=1), _site("clear", id="GUM", short="Gummidipoondi", rank=2)
    daily = ap.build_payload(_today([first, second]))["daily"]
    assert [(r["attributes"]["site_id"], r["attributes"]["day_order"]) for r in daily] == \
        [("HAL", i) for i in range(8)] + [("GUM", i) for i in range(8)]
    a = daily[0]["attributes"]
    assert a["day_axis"] == f"{a['day_label']}\n0/50"
    # every rain and member field the chart and table read is carried through (regression: a stray
    # comment once dropped main_mm, wet_mm and ens_members from the row)
    last = daily[7]["attributes"]
    assert (last["main_mm"], last["wet_mm"], last["ens_members"], last["gfs_mm"]) == (7.0, 14.0, 0, 0.5)


def test_rings_are_closed_and_clockwise():
    ring = ap.circle(88.1, 22.1, 5.0)
    assert ring[0] == ring[-1] and ap._signed_area(ring[:-1]) < 0
    anticlockwise = [[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]
    fixed = ap._clockwise(anticlockwise)
    assert fixed[0] == fixed[-1] and ap._signed_area(fixed[:-1]) < 0


@pytest.mark.parametrize("value,expected", [(None, "no value"), (82.0, "82"), (12.34, "12.3"), (float("nan"), "no value")])
def test_num_matches_page(value, expected):
    assert ap.num(value) == expected


def test_every_layer_definition_builds_with_unique_short_field_names():
    for lid, name, geom, fields, _c in ap.LAYERS:
        d = ap._layer_definition(lid, name, geom, fields)
        names = [f["name"] for f in d["fields"]]
        assert len(names) == len(set(names)) and all(len(n) <= 31 for n in names), name
        assert d["displayField"] in names


def test_no_grid_leaves_grid_out_of_the_payload_so_publish_does_not_wipe_it():
    today = _today([_site("clear")])
    today["community"] = {"HAL": {"population": {"rings": [{"ring": "0-1 km", "people": 5}], "total_5km": 5},
                                  "facilities": [], "settlements": [], "water": [], "counts": {}, "notes": []}}
    payload = ap.build_payload(today, community_docs={"HAL": {}}, outline=None, include_grid=False)
    assert "ghsl_grid" not in payload and "rings" in payload


def test_villages_layer_carries_survey_of_india_polygons():
    """Villages from community.json become layer 9 polygons with declared fields only (CHG-0886)."""
    ring = [[80.0, 13.0], [80.0, 13.01], [80.01, 13.01], [80.01, 13.0], [80.0, 13.0]]
    today = _today([_site("watch")])
    today["community"] = {"HAL": {"population": {"rings": [], "total_5km": 0}, "facilities": [], "settlements": [],
                                  "water": [], "counts": {}, "notes": []}}
    doc = {"villages": [{"name": "KARUMBUKUPPAM", "category": "Rural", "district": "TIRUVALLUR",
                         "subdistrict": "GUMMIDIPOONDI", "lgd": "629476", "rings": [ring]},
                        {"name": "EMPTY", "rings": []}]}
    payload = ap.build_payload(today, {"HAL": doc}, include_grid=False)
    vill = payload["villages"]
    assert len(vill) == 1 and vill[0]["geometry"]["rings"] == [ring]
    declared = {f["name"] for f in ap.VILLAGE_FIELDS}
    assert set(vill[0]["attributes"]) <= declared and vill[0]["attributes"]["lgd"] == "629476"
    assert [lid for lid, n, *_ in ap.LAYERS if n == "villages"] == [9]
