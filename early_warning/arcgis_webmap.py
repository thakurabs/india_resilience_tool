"""Create or update the web map "EWS Today map" for the Dashboard (CHG-0856, restyled CHG-0857).

Builds the web map JSON in code (symbology, labels, scale ranges, pop-ups) over the
hosted service written by :mod:`early_warning.arcgis_publish`. Since CHG-0857 the
community view copies the Visualize Rivers "IWM Community Context" map: Esri India
Topographic basemap (India worldview, from the org's India basemap group), filled
1 / 3 / 5 km study bands, VR facility icons (``arcgis_vr_symbols.json``), VR
population and built-up colours, water and place dots. Survey of India village outlines
(layer 9, internal use only) were added in CHG-0886.

Without ``--publish`` the JSON is written to ``<EWS_DATA_DIR>/arcgis/webmap.json``
and nothing is sent. ``--publish`` signs in with the ``ews`` profile and creates the
item (private) or replaces the data of the existing item with the same title.

Example:
    python -m early_warning.arcgis_webmap            # dry run
    python -m early_warning.arcgis_webmap --publish
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from .arcgis_publish import OUT_DIR, PROFILE, SERVICE_TAGS, SERVICE_TITLE, _find_or_create_service
from .config import ARCGIS_ITEMS

WEBMAP_TITLE = "ReEWS map"
#: Read-only hosted view of the service, shared publicly (CHG-0892); the web map reads this.
PUBLIC_VIEW_TITLE = f"{SERVICE_TITLE} — public view"
#: Esri India Topographic Map (tiled, India worldview), as used by the org's India "Topographic" basemap.
INDIA_TOPO = {"id": "india_topo", "title": "India Topographic Map", "layerType": "ArcGISTiledMapServiceLayer",
              "url": "https://itm.maptiles.arcgis.com/arcgis/rest/services/India_Topo_Map/MapServer",
              "itemId": "f3718ba76b7644818b042642618ad9f3", "visibility": True, "opacity": 1}
VR_SYMBOLS = Path(__file__).with_name("arcgis_vr_symbols.json")
#: Site dots by the highest chance of rain in days 1-3 (CHG-1018c): (min %, max %, label, colour, size).
#: The breaks follow the bulletin's wording: below 20 % "no rain likely", 50 % and above "rain likely".
RAIN_CLASSES = [(0, 20, "Rain unlikely (under 20 %)", "#9e9e9e", 9), (20, 50, "Rain possible (20-49 %)", "#7fb2e5", 12),
                (50, 100.001, "Rain likely (50 % or more)", "#1f5fa8", 15)]
#: Visualize Rivers colours (IWM Community Context), as [r, g, b, a].
VR_POP = [(">0–1,000", [255, 255, 204, 140]), ("1,000–5,000", [255, 204, 92, 158]),
          ("5,000–10,000", [240, 118, 55, 173]), (">10,000", [177, 39, 45, 191])]
VR_BUILT = [("10–25 %", [200, 200, 200, 255]), ("25–45 %", [160, 160, 160, 255]), ("45–65 %", [115, 115, 115, 255]),
            ("65–80 %", [70, 70, 70, 255]), ("80–100 %", [30, 30, 30, 255])]
VR_BANDS = [("0-1 km", [235, 80, 80, 36], [220, 55, 55, 255]), ("1-3 km", [245, 175, 55, 26], [225, 145, 30, 255]),
            ("3-5 km", [85, 150, 225, 20], [45, 115, 195, 255])]
VR_WATER_FILL, VR_WATER_LINE = [65, 150, 230, 140], [35, 110, 190, 255]
#: Facility icon key (VR ``subtype`` values) from our class + subtype; keys without a VR icon get a plain marker.
FACILITY_KEY_ARCADE = """var c = $feature.cls; var s = Lower(DefaultValue($feature.subtype, ''));
return When(
  c == 'health', When(Find('hospital', s) > -1 || s == 'community health centre', 'hospital', s == 'pharmacy', 'pharmacy',
                      s == 'clinic' || s == 'doctors' || s == 'dentist', 'clinic', 'centre'),
  c == 'school', IIf(Find('college', s) > -1 || s == 'university' || s == 'iti', 'college', 'school'),
  c == 'sanitation', IIf(s == 'toilets', 'toilets', 'water_point'),
  c == 'service', IIf(s == 'bank', 'bank', 'fuel'),
  c == 'transport', When(s == 'bus stop', 'bus_stop', Find('bus', s) > -1, 'bus_station', s == 'halt', 'halt', 'station'),
  c == 'community', When(s == 'police', 'police', s == 'fire station', 'fire_station', s == 'townhall', 'government', 'community'),
  c == 'panchayat', 'panchayat_office',
  c == 'worship', 'place_of_worship',
  'other')"""
#: Legend labels (VR labels, with the four health variants told apart).
FACILITY_LABELS = {"hospital": "Hospital", "clinic": "Clinic / doctor", "pharmacy": "Pharmacy", "centre": "Health centre",
                   "school": "School", "college": "College", "toilets": "Community toilet", "bank": "Bank",
                   "fuel": "Fuel station", "bus_station": "Bus station", "bus_stop": "Bus stop", "station": "Railway station",
                   "halt": "Railway halt", "police": "Police", "fire_station": "Fire station", "government": "Government office",
                   "panchayat_office": "Panchayat office", "place_of_worship": "Place of worship"}
#: Plain markers for our classes VR has no icon for.
EXTRA_MARKERS = {"water_point": ("Water point / well", "#1f78b4"), "community": ("Community centre", "#00796b")}
#: Survey of India village outlines, VR "Village Boundaries" brown (CHG-0886); names only when closer in.
VILLAGE_LINE = [150, 122, 92, 220]
VILLAGE_LABEL_SCALE = 75_000
#: Population layer opacity (CHG-0884): at full opacity dense urban sites read as solid red and hide the bands.
PEOPLE_OPACITY = 0.45
COMMUNITY_SCALE = 150_000  # community layers draw only when zoomed in beyond 1:150,000
RING_SCALE = 250_000


def rgba(hex_colour: str, alpha: int = 255) -> list[int]:
    """'#rrggbb' -> [r, g, b, a]."""
    h = hex_colour.lstrip("#")
    return [int(h[i:i + 2], 16) for i in (0, 2, 4)] + [alpha]


def _marker(colour: str, size: float, outline: list[int] | None = None, width: float = 1.5) -> dict:
    return {"type": "esriSMS", "style": "esriSMSCircle", "color": rgba(colour), "size": size,
            "outline": {"type": "esriSLS", "style": "esriSLSSolid", "color": outline or [255, 255, 255, 255], "width": width}}


def _text(colour: list[int], size: float = 9, bold: bool = True, italic: bool = False, halo: list[int] | None = None) -> dict:
    sym = {"type": "esriTS", "color": colour, "horizontalAlignment": "center", "verticalAlignment": "middle",
           "font": {"family": "Arial", "size": size, "weight": "bold" if bold else "normal",
                    "style": "italic" if italic else "normal"}}
    if halo:
        sym.update({"haloColor": halo, "haloSize": 1})
    return sym


def _label(expr: str, symbol: dict, placement: str, where: str | None = None, min_scale: float = 0) -> dict:
    lab = {"labelExpressionInfo": {"expression": expr}, "labelPlacement": placement, "symbol": symbol,
           "minScale": min_scale, "maxScale": 0, "deconflictionStrategy": "none", "allowOverrun": True}
    if where:
        lab["where"] = where
    return lab


def _unique(field: str, entries: list[tuple[str, dict]], default: dict | None = None) -> dict:
    r = {"type": "uniqueValue", "field1": field,
         "uniqueValueInfos": [{"value": v, "label": v, "symbol": s} for v, s in entries]}
    if default:
        r["defaultSymbol"], r["defaultLabel"] = default, "Other"
    return r


def _fill(colour: list[int], outline: list[int] | None = None, width: float = 0.6) -> dict:
    line = ({"type": "esriSLS", "style": "esriSLSSolid", "color": outline, "width": width} if outline
            else {"type": "esriSLS", "style": "esriSLSNull", "color": [0, 0, 0, 0], "width": 0})
    return {"type": "esriSFS", "style": "esriSFSSolid", "color": colour, "outline": line}


def _popup(title: str, text: str, field_infos: list[dict] | None = None) -> dict:
    return {"title": title, "popupElements": [{"type": "text", "text": text}], "description": text,
            "showAttachments": False, "fieldInfos": field_infos or []}


#: Site pop-up = the Dashboard's "Selected site" Details panel, which shows the layer pop-up (CHG-0882).
SITE_POPUP_HTML = (
    "<b>{full_name}</b> · {state} · {unit_type}<br><br><b>Next 3 days:</b> {fc_headline}<br>"
    "Highest chance of rain in days 1-3: {fc_max_chance_3d} %<br><br>"
    "The 14-day forecast for this site is in the chart and table below. Each day runs from 05:30 to "
    "05:30 IST. Chance of rain: share of the ECMWF and NOAA ensemble forecasts giving at least 2.5 mm.")
SITE_FIELD_INFOS = [{"fieldName": "fc_max_chance_3d", "visible": True, "format": {"digitSeparator": False, "places": 0}}]


def _layer(lid: str, title: str, url: str, renderer: dict, *, labels: list[dict] | None = None, popup: dict | None = None,
           min_scale: float = 0, visible: bool = True, opacity: float = 1.0, where: str | None = None,
           order_by: list[dict] | None = None) -> dict:
    ld: dict[str, Any] = {"drawingInfo": {"renderer": renderer}, "minScale": min_scale, "maxScale": 0}
    if labels:
        ld["drawingInfo"]["labelingInfo"] = labels
    if where:
        ld["definitionExpression"] = where
    if order_by:
        ld["orderBy"] = order_by
    out = {"id": lid, "title": title, "layerType": "ArcGISFeatureLayer", "url": url, "visibility": visible,
           "opacity": opacity, "layerDefinition": ld, "showLabels": bool(labels), "disablePopup": popup is None}
    if popup:
        out["popupInfo"] = popup
    return out


def facility_renderer(vr_symbols: dict[str, dict]) -> dict:
    """Unique values on the Arcade facility key: VR icons where VR has one, plain markers otherwise."""
    infos = [{"value": k, "label": label, "symbol": vr_symbols[k]["symbol"]}
             for k, label in FACILITY_LABELS.items() if k in vr_symbols]
    infos += [{"value": k, "label": label, "symbol": _marker(colour, 9, width=1)} for k, (label, colour) in EXTRA_MARKERS.items()]
    return {"type": "uniqueValue", "valueExpression": FACILITY_KEY_ARCADE, "valueExpressionTitle": "Facility type",
            "uniqueValueInfos": infos, "defaultSymbol": _marker("#757575", 8, width=1), "defaultLabel": "Other"}


def rain_renderer() -> dict:
    """Class breaks on ``fc_max_chance_3d`` (percent), RAIN_CLASSES."""
    return {"type": "classBreaks", "field": "fc_max_chance_3d", "minValue": 0,
            "classBreakInfos": [{"classMinValue": lo, "classMaxValue": hi, "label": label,
                                 "symbol": _marker(colour, size, outline=[255, 255, 255, 255], width=2)}
                                for lo, hi, label, colour, size in RAIN_CLASSES],
            "defaultSymbol": _marker("#d0d0d0", 8, outline=[255, 255, 255, 255], width=1.5),
            "defaultLabel": "No forecast"}


def build_webmap(service_url: str, vr_symbols: dict[str, dict]) -> dict:
    """Web map JSON over the service at ``service_url`` (…/FeatureServer). Layers listed bottom to top."""
    u = lambda i: f"{service_url.rstrip('/')}/{i}"  # noqa: E731
    dark_halo = [255, 255, 255, 220]
    sites = _layer("reews_sites", "Sites (chance of rain, next 3 days)", u(12), rain_renderer(),
                   popup=_popup("{short_name}: {fc_headline}", SITE_POPUP_HTML, SITE_FIELD_INFOS),
                   order_by=[{"field": "fc_max_chance_3d", "order": "ascending"}])  # wetter sites draw on top
    facilities = _layer("ews_facilities", "Facilities within 5 km", u(1), facility_renderer(vr_symbols),
                        popup=_popup("{name}", "{cls_label} ({subtype}) · {dist_km} km from the site · {source}"),
                        min_scale=COMMUNITY_SCALE)
    settlements = _layer("ews_settlements", "Settlements", u(2),
                         {"type": "simple", "symbol": {"type": "esriSMS", "style": "esriSMSCircle", "color": [70, 62, 55, 235],
                                                       "size": 4.5, "outline": {"type": "esriSLS", "style": "esriSLSSolid",
                                                                                "color": [255, 255, 255, 200], "width": 0.7}}},
                         labels=[_label("$feature.name", _text([55, 48, 42, 255], 9.5, bold=False, halo=dark_halo),
                                        "esriServerPointLabelPlacementAboveRight")],
                         min_scale=COMMUNITY_SCALE)
    bands = _layer("ews_rings", "Study bands (1, 3, 5 km)", u(3),
                   _unique("ring", [(band, _fill(fill, line, 0.9)) for band, fill, line in VR_BANDS]),
                   popup=_popup("{ring} of the site", "About {people_in_ring} people (GHSL 2020 estimate)"),
                   min_scale=RING_SCALE)
    water_lines = _layer("ews_water_lines", "Rivers, canals and drains", u(4),
                         {"type": "simple", "symbol": {"type": "esriSLS", "style": "esriSLSSolid", "color": VR_WATER_LINE, "width": 1.2}},
                         popup=_popup("{name}", "{subtype}"), min_scale=COMMUNITY_SCALE)
    water_areas = _layer("ews_water_areas", "Water bodies", u(5), {"type": "simple", "symbol": _fill(VR_WATER_FILL, VR_WATER_LINE)},
                         popup=_popup("{name}", "{subtype}"), min_scale=COMMUNITY_SCALE)
    people = _layer("ews_people", "Population density (GHSL 2020, people/km²)", u(6),
                    _unique("pop_class", [(lab, _fill(col)) for lab, col in VR_POP]),
                    popup=_popup("GHSL 100 m cell", "About {people_km2} people per km² · built-up {built_pct} %"),
                    min_scale=COMMUNITY_SCALE, where="people > 0", opacity=PEOPLE_OPACITY)
    built = _layer("ews_built", "Built-up share (GHSL 2020)", u(6), _unique("built_class", [(lab, _fill(col)) for lab, col in VR_BUILT]),
                   min_scale=COMMUNITY_SCALE, visible=False, opacity=0.6, where="built_pct >= 10")
    villages = _layer("ews_villages", "Village boundaries (Survey of India)", u(9),
                      {"type": "simple", "symbol": _fill([0, 0, 0, 0], VILLAGE_LINE, 0.9)},
                      labels=[_label("$feature.name", _text([95, 82, 68, 255], 8.5, bold=False, halo=[255, 255, 255, 220]),
                                     "esriServerPolygonPlacementAlwaysHorizontal", min_scale=VILLAGE_LABEL_SCALE)],
                      popup=_popup("{name}", "{category} village · {subdistrict}, {district} · LGD {lgd}<br>"
                                   "Survey of India village boundary (internal use only)"),
                      min_scale=COMMUNITY_SCALE)
    outline = _layer("ews_outline", "India (IRT outline)", u(7),
                     {"type": "simple", "symbol": {"type": "esriSFS", "style": "esriSFSNull", "color": [0, 0, 0, 0],
                                                   "outline": {"type": "esriSLS", "style": "esriSLSSolid",
                                                               "color": [90, 90, 90, 200], "width": 1}}},
                     visible=False)  # the India Topographic basemap carries the boundary; kept switchable
    return {
        "operationalLayers": [outline, built, people, bands, villages, water_areas, water_lines, settlements, facilities,
                              sites],
        "tables": [{"id": "reews_days", "title": "14-day forecast (forecast_days)", "url": u(10)},
                   {"id": "reews_status", "title": "Forecast status (run_status)", "url": u(11)}],
        "baseMap": {"title": "India Topographic", "baseMapLayers": [INDIA_TOPO]},
        "spatialReference": {"wkid": 102100, "latestWkid": 3857},
        "initialState": {"viewpoint": {"targetGeometry": {"xmin": 66.0, "ymin": 6.0, "xmax": 98.0, "ymax": 37.5,
                                                          "spatialReference": {"wkid": 4326}}}},
        "authoringApp": "early_warning.arcgis_webmap", "authoringAppVersion": "2", "version": "2.29",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--publish", action="store_true", help="create or update the web map item (default: dry run)")
    args = parser.parse_args(argv)
    from arcgis.gis import GIS

    gis = GIS(profile=PROFILE)
    item, flc = _find_or_create_service(gis, create=False)
    if item is None:
        parser.error("the hosted service is missing; run arcgis_publish --publish first")
    vr = json.loads(VR_SYMBOLS.read_text(encoding="utf-8"))["symbols"]
    # The map reads the read-only public view (CHG-0892): the source service stays editable (the
    # daily publish replaces rows) and private; the view shows the same rows with query only.
    view = gis.content.get(ARCGIS_ITEMS["view"])  # by id: titles change with the ReEWS rename (CHG-1018c)
    views = [view] if view is not None else []
    if views:
        from arcgis.features import FeatureLayerCollection

        layer_url = FeatureLayerCollection.fromitem(views[0]).url
    else:
        print(f"WARNING: no '{PUBLIC_VIEW_TITLE}' item; the map will read the editable source service")
        layer_url = flc.url
    data = build_webmap(layer_url, vr)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "webmap.json").write_text(json.dumps(data, indent=1), encoding="utf-8")
    known = gis.content.get(ARCGIS_ITEMS["webmap"])
    existing = [known] if known is not None else []
    action = f"replace the data of web map {existing[0].id}" if existing else f"create private web map '{WEBMAP_TITLE}'"
    print(f"{len(data['operationalLayers'])} layers + 1 table over {layer_url}; JSON in {OUT_DIR / 'webmap.json'}")
    print(("ArcGIS Online write now: " if args.publish else "A --publish would: ") + action)
    if not args.publish:
        return 0
    if existing:
        wm = existing[0]
        wm.update(data=json.dumps(data))
    else:
        from arcgis.gis import ItemProperties, ItemTypeEnum

        props = ItemProperties(title=WEBMAP_TITLE, item_type=ItemTypeEnum.WEB_MAP, tags=SERVICE_TAGS,
                               extent=[[66, 6], [98, 37.5]],
                               snippet="ReEWS map: sites by chance of rain in the next 3 days and the community within 5 km",
                               type_keywords=["ArcGIS Online", "Explorer Web Map", "Map", "Online Map", "Web Map"])
        wm = gis.content.folders.get().add(item_properties=props, text=json.dumps(data)).result()
    print(f"Done: {wm.homepage}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
