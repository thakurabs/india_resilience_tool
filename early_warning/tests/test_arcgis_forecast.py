"""ReEWS forecast tables for ArcGIS Online: rows and schema plan (CHG-1018b). No network."""
from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd
import pytest

from early_warning import arcgis_forecast as af
from early_warning import bulletin as b
from early_warning.sites import Site
from early_warning.tests.test_bulletin import RUN, SITE, _tables

OTHER = Site("S2", "Dry site", "Delhi", 28.6, 77.2, short_name="Dry", unit_type="BMW")


def _names(fields):
    return [f["name"] for f in fields]


def test_schema_definitions():
    for fields in (af.FORECAST_DAY_FIELDS, af.RUN_STATUS_FIELDS, af.SITE_FORECAST_FIELDS):
        assert len(set(_names(fields))) == len(fields)
        assert all(len(n) <= 31 for n in _names(fields))
    assert [(i, n) for i, n, _ in af.TABLES] == [(10, "forecast_days"), (11, "run_status")]
    d = af._table_definition(10, "forecast_days", af.FORECAST_DAY_FIELDS)
    assert d["type"] == "Table" and d["fields"][0]["type"] == "esriFieldTypeOID"
    v = af._view_definition(11, "run_status")
    assert v["type"] == "Table" and v["adminLayerInfo"]["viewLayerDefinition"] == {
        "sourceServiceName": af.SERVICE_NAME, "sourceLayerId": 11, "sourceLayerFields": "*"}
    lv = af._view_definition(12, "forecast_sites", "esriGeometryPoint")
    assert lv["type"] == "Feature Layer" and lv["geometryType"] == "esriGeometryPoint"
    assert af.SITES_LAYER[:3] == (12, "forecast_sites", "esriGeometryPoint")


def test_forecast_day_rows_match_schema_and_hide_outlook_detail():
    days = b.bulletin_days(_tables(), [SITE])
    rows = af.forecast_day_rows(days, [SITE], RUN)
    assert len(rows) == 14
    assert set(rows[0]["attributes"]) == set(_names(af.FORECAST_DAY_FIELDS))
    first, outlook = rows[0]["attributes"], rows[7]["attributes"]
    assert first["day_no"] == 1 and first["outlook"] == 0 and first["rain_chance_pct"] == pytest.approx(50.0)
    assert first["day_start"] == int(pd.Timestamp("2026-11-25T00:00Z").timestamp() * 1000)
    assert first["chart_label"] == "1 Wed" and first["wind_text"].endswith(" E") and first["drying"] == "Poor"
    assert outlook["outlook"] == 1 and outlook["rh_mean_pct"] is None and outlook["drying"] is None
    assert outlook["temp_text"] and outlook["likely_rain"]
    assert all(isinstance(v, (int, float, str, type(None))) for v in first.values())


def test_site_rows_order_wettest_first():
    days = pd.concat([b.bulletin_days(_tables(), [SITE]),
                      b.bulletin_days(_tables(rates=(0.0, 0.0, 0.0), gefs_rate=0.0), [SITE]).assign(site_id="S2")])
    s = af.site_rows(days, [OTHER, SITE], RUN)
    assert s["S1"]["fc_order"] == 1 and s["S2"]["fc_order"] == 2
    assert s["S1"]["fc_headline"].startswith("Rain likely") and s["S2"]["fc_max_chance_3d"] == 0.0
    none = af.site_rows(days.iloc[0:0], [SITE], RUN)
    assert none["S1"]["fc_headline"] == "No forecast available" and none["S1"]["fc_max_chance_3d"] is None


def test_run_status_row_banners():
    now = datetime(2026, 11, 25, 0, 40, tzinfo=timezone.utc)
    ok = af.run_status_row("2026112412", "ok", n_sites=36, days_per_site=14, now=now)["attributes"]
    assert ok["status"] == "ok" and ok["banner_text"].startswith("Forecast updated Wed 25 Nov, 06:10 IST")
    assert "Next update expected about Thu 26 Nov, 06:00 IST" in ok["banner_text"]
    fail = af.run_status_row("2026112512", "failed", "ECMWF not published", shown_run="2026112412", now=now)["attributes"]
    assert fail["status"] == "failed" and "failed" in fail["banner_text"] and "Tue 24 Nov, 17:30 IST" in fail["banner_text"]
    assert fail["forecast_run"] == int(pd.Timestamp("2026-11-24T12:00Z").timestamp() * 1000)
    assert "No forecast is shown" in af.run_status_row("2026112512", "failed", now=now)["attributes"]["banner_text"]
    with pytest.raises(ValueError):
        af.run_status_row("2026112512", "stale")


def test_site_features_points_in_list_order():
    days = pd.concat([b.bulletin_days(_tables(rates=(0.0, 0.0, 0.0), gefs_rate=0.0), [SITE]).assign(site_id="S2"),
                      b.bulletin_days(_tables(), [SITE])])
    feats = af.site_features(days, [OTHER, SITE], RUN)
    assert [f["attributes"]["site_id"] for f in feats] == ["S1", "S2"]
    f = feats[0]
    assert f["geometry"] == {"x": 80.1, "y": 13.4, "spatialReference": {"wkid": 4326}}
    assert set(f["attributes"]) == set(_names(af.SITE_FORECAST_FIELDS))
    assert f["attributes"]["full_name"] == "Test landfill" and f["attributes"]["fc_order"] == 1


def test_schema_writes_unknown_partial_and_complete():
    unknown = af.schema_writes(None)
    assert [t for t, *_ in unknown] == ["source", "view"]
    assert all(d.startswith("IF MISSING") for _t, d, _p in unknown)
    assert [l["name"] for l in unknown[0][2]["layers"]] == ["forecast_sites"]
    # the state after the refused 2026-11-25 attempt: tables in the source, nothing in the view
    partial = af.schema_writes({"source_tables": {"daily", "forecast_days", "run_status"}, "source_layers": {"sites"},
                                "view_tables": {"daily"}, "view_layers": {"sites"}})
    assert [t for t, *_ in partial] == ["source", "view"]
    assert partial[0][2]["tables"] == [] and [l["name"] for l in partial[0][2]["layers"]] == ["forecast_sites"]
    assert [x["name"] for x in partial[1][2]["tables"]] == ["forecast_days", "run_status"]
    done = {"source_tables": {"forecast_days", "run_status"}, "source_layers": {"forecast_sites"},
            "view_tables": {"forecast_days", "run_status"}, "view_layers": {"forecast_sites"}}
    assert af.schema_writes(done) == []


# ---------------------------------------------------------------- publishing (CHG-1019), fake service
class _Feature:
    def __init__(self, attributes):
        self.attributes = attributes


class _FakeLayer:
    def __init__(self, name, log, rows=()):
        self.properties = type("P", (), {"name": name})()
        self.log, self.rows = log, list(rows)

    def delete_features(self, where):
        self.log.append(f"delete {self.properties.name}")
        self.rows = []
        return {"deleteResults": []}

    def edit_features(self, adds):
        self.log.append(f"add {self.properties.name}")
        self.rows += [a["attributes"] for a in adds]
        return {"addResults": [{"success": True} for _ in adds]}

    def query(self, where="1=1", return_count_only=False, out_fields="*"):
        if return_count_only:
            return len(self.rows)
        return type("R", (), {"features": [_Feature(r) for r in self.rows]})()


def _fake_service(monkeypatch, status_rows=()):
    log = []
    tables = [_FakeLayer("forecast_days", log), _FakeLayer("run_status", log, status_rows)]
    layers = [_FakeLayer("forecast_sites", log)]
    flc = type("F", (), {"tables": tables, "layers": layers})()
    monkeypatch.setattr(af, "_find", lambda gis, title: (None, flc))
    return log, {x.properties.name: x for x in tables + layers}


def test_publish_rows_writes_run_status_last_and_counts_read_back(monkeypatch, capsys):
    log, parts = _fake_service(monkeypatch)
    days = b.bulletin_days(_tables(), [SITE])
    day_rows, status, feats = af.build_rows("2026112412", days, [SITE], now=datetime(2026, 11, 26, 0, 30, tzinfo=timezone.utc))
    af.publish_rows(None, day_rows, status, feats)
    assert [e for e in log if e.startswith("delete")] == ["delete forecast_days", "delete forecast_sites", "delete run_status"]
    assert log[-1] == "add run_status"
    assert af.read_counts(None) == {"forecast_days": len(day_rows), "forecast_sites": 1, "run_status": 1}
    assert parts["run_status"].rows[0]["status"] == "ok"


def test_publish_failure_names_the_run_still_shown_and_touches_only_run_status(monkeypatch, capsys):
    ok = af.run_status_row("2026112412", "ok", n_sites=36, days_per_site=14)["attributes"]
    log, parts = _fake_service(monkeypatch, [ok])
    assert af.shown_run(None) == "2026112412"
    assert af.publish_failure(None, "2026112512", "wait: not published") == "2026112412"
    assert log == ["delete run_status", "add run_status"]
    row = parts["run_status"].rows[0]
    assert row["status"] == "failed" and "Tue 24 Nov, 17:30 IST" in row["banner_text"]
    # a second failure in a row still names the last good run
    assert af.shown_run(None) == "2026112412"
    assert af.publish_failure(None, "2026112612", "fetch") == "2026112412"
    log, _ = _fake_service(monkeypatch)
    assert af.shown_run(None) is None
