"""Build the data centre cooling case study from its template, site list and published data.

Folder: ``docs/artifacts/data_centre_cooling/``. Follows ``docs/artifacts/CASE_STUDY_STYLE_GUIDE.md`` and
the approach of ``build_city_heat_article.py``: edit wording in ``article.template.html``; numbers are generated.

Humid-heat day: day with wet-bulb temperature >= 28 C (``twb_days_ge_28``), block level, mean of all
published models, baseline 1990-2010. A cluster's value is the median over its listed sites' blocks.
Operating MW by city: Cushman & Wakefield H1 2026 (``cluster_capacity.csv``). Proposed MW and locations:
Global DC Wiki (ODbL). The two are never added together. Company names are never written to the page.
Groundwater ratings: ``site_groundwater.csv``, from ``case_study/data_centres/match_groundwater.py``.
Template parts between ``<!--draft-->`` and ``<!--/draft-->`` are left out of the website file.

``--locate BLOCKS`` refreshes the site-to-block lookup; ``--check`` writes nothing and exits 1 if stale.
"""

from __future__ import annotations

import argparse
import json
import re
from html import escape
from pathlib import Path

import pandas as pd

from india_resilience_tool.utils.naming import normalize_name
from tools.diagnostics.build_city_heat_article import render, standalone

ARTICLE = Path("docs/artifacts/data_centre_cooling")
SOURCE = Path("case_study/data_centres/source")
OUTLINES = Path("docs/artifacts/city_heat_article/india.js")
WEBSITE_FILE = "data_centre_cooling_case_study_for_website.html"
QUOTED = {"Reserve Bank of India"}  # runs a listed site, but is on the page as the source of a survey
CAPACITY_2020 = 375  # MW, government reply in Parliament, 13 Mar 2026 (PIB 2239616)
LIMITS = (5, 15, 30, 60)  # humid-heat colour classes, days a year
SLICES = {"base": "historical__1990-2010", "b40": "ssp245__2040-2060", "b60": "ssp245__2060-2080", "p40": "ssp585__2040-2060", "p60": "ssp585__2060-2080"}
MAP_SLICES = ("b40", "p40", "b60", "p60")  # period x scenario; future only (user, 2026-12-30)
RATINGS = {"over_exploited": "Over-used", "critical": "Critical", "semi_critical": "Semi-critical", "safe": "Within limits", "salinity": "Salty", "unmatched": "Not matched"}
AREA_NAMES = {"kmc": "Kolkata city", "rajarhat": "Rajarhat (New Town)", "bisrakh": "Bisrakh (Noida)", "gurgaon": "Gurugram", "thirupporur": "Thiruporur"}
LITRES_PER_MW = 20_000  # a day; about 2 million litres for a 100 MW site (Council on Energy, Environment and Water, 2026)
STAGES = ["building_mw", "contracted_mw", "announced_mw"]
BOXES = {  # south, north, west, east
    "Mumbai region": (18.6, 19.5, 72.7, 73.35), "Pune": (18.35, 18.85, 73.6, 74.1), "Chennai": (12.6, 13.45, 79.75, 80.4),
    "Hyderabad": (16.9, 17.75, 77.9, 78.75), "Bengaluru": (12.7, 13.35, 77.3, 77.95), "Delhi NCR": (28.1, 28.95, 76.7, 77.75),
    "Kolkata": (22.3, 22.8, 88.1, 88.65), "Visakhapatnam region": (17.2, 18.2, 82.5, 83.7),
}
CENTRES = {"Mumbai region": (72.95, 19.08), "Pune": (73.86, 18.52), "Chennai": (80.2, 13.05), "Hyderabad": (78.45, 17.4),
           "Bengaluru": (77.6, 12.97), "Delhi NCR": (77.25, 28.55), "Kolkata": (88.4, 22.57), "Visakhapatnam region": (83.15, 17.7)}
# Distance from the block centre to the sea: 4, 4, 12, 6, 22 and 28 km (measured from the tool's boundaries).
PLACE_NOTE = {"Visakhapatnam (Urban)": "coast", "Bheemunipatnam": "coast", "Anandapuram": "near the coast", "Rambilli": "coast",
              "Anakapalle": "inland", "Makavarapalem": "inland"}
LOCALITIES = list(PLACE_NOTE)
# Single areas named in the text: tag -> (state, district, block).
AREAS = {
    "mumbai": ("Maharashtra", "Mumbai Suburban", "Mumbai Suburban"), "thane": ("Maharashtra", "Thane", "Thane"),
    "pune": ("Maharashtra", "Pune", "Pune City"), "mulshi": ("Maharashtra", "Pune", "Mulshi"), "chennai": ("Tamil Nadu", "Chennai", "Chennai"),
    "gurugram": ("Haryana", "Gurugram", "Gurgaon"), "newdelhi": ("Delhi", "New Delhi", "New Delhi"), "sedelhi": ("Delhi", "South East", "South East"),
    "noida": ("Uttar Pradesh", "Gautam Buddha Nagar", "Bisrakh"), "gnoida": ("Uttar Pradesh", "Gautam Buddha Nagar", "Dankaur"),
    "hyderabad": ("Telangana", "Hyderabad", "Shaikpet"), "gandipet": ("Telangana", "Ranga Reddy", "Gandipet"),
    "bengaluru": ("Karnataka", "Bengaluru Urban", "Bengaluru South"), "kolkata": ("West Bengal", "Kolkata", "Township Area"),
    "bhubaneswar": ("Odisha", "Khordha", "Bhubaneswar"), "vizag": ("Andhra Pradesh", "Visakhapatanam", "Visakhapatnam (Urban)"),
    "rambilli": ("Andhra Pradesh", "Anakapalli", "Rambilli"), "bheemunipatnam": ("Andhra Pradesh", "Visakhapatanam", "Bheemunipatnam"),
    "makavarapalem": ("Andhra Pradesh", "Anakapalli", "Makavarapalem"), "anakapalle": ("Andhra Pradesh", "Anakapalli", "Anakapalle"),
}
AREA_METRICS = {
    "h28": "twb_days_ge_28", "h30": "twb_days_ge_30", "wbavg": "twb_annual_mean", "wbmax": "twb_annual_max", "hot": "txge35_extreme_heat_days",
    "night": "tasmin_tropical_nights_gt25", "rain": "pr_max_1day_precip", "wet": "r20mm_very_heavy_precip_days", "dry": "pr_consecutive_dry_days_lt1mm",
}


def cluster_of(lat: float, lon: float) -> str:
    """City cluster for a position, or ``Other``."""
    return next((n for n, (s, t, w, e) in BOXES.items() if s <= lat <= t and w <= lon <= e), "Other")


def locate(sites_csv: Path, blocks_file: Path) -> pd.DataFrame:
    """Find each site's block from its position (rounded to about 1 km in the source)."""
    import geopandas as gpd

    sites = pd.read_csv(sites_csv)
    blocks = gpd.read_file(blocks_file)[["state_name", "district_name", "block_name", "geometry"]].to_crs(4326)
    points = gpd.GeoDataFrame(sites[["id"]], geometry=gpd.points_from_xy(sites.longitude, sites.latitude), crs=4326)
    found = gpd.sjoin(points, blocks, how="left", predicate="within").drop_duplicates("id")
    return found[["id", "state_name", "district_name", "block_name"]].sort_values("id")


def block_values(bundle: Path, slug: str, columns: dict[str, str]) -> pd.DataFrame:
    """Published block means for one metric, keyed by normalised state|district|block."""
    paths = sorted((bundle / "metrics" / slug / "masters" / "admin" / "block").glob("*.parquet"))
    if not paths:
        raise FileNotFoundError(f"No block masters for {slug}")
    frame = pd.concat([pd.read_parquet(p) for p in paths], ignore_index=True)
    out = frame[["state", "district", "block"]].copy()
    for name, part in columns.items():
        out[name] = frame[next(c for c in frame if part in c and c.endswith("__mean"))].astype(float)
    out["key"] = out[["state", "district", "block"]].fillna("").map(normalize_name).agg("|".join, axis=1)
    return out.drop_duplicates("key").set_index("key")


def area_values(bundle: Path) -> pd.DataFrame:
    """Values for the single areas named in the text, one row per tag."""
    keys = {tag: "|".join(map(normalize_name, place)) for tag, place in AREAS.items()}
    out = pd.DataFrame(index=list(AREAS))
    for name, slug in AREA_METRICS.items():
        table = block_values(bundle, slug, {s: SLICES[s] for s in ("base", "b40", "p60")})
        for s in ("base", "b40", "p60"):
            out[f"{name}_{s}"] = [table[s].get(keys[tag]) for tag in out.index]
    flood = block_values(bundle, "jrc_flood_extent_rp100", {"now": "snapshot__Current"})
    out["flood"] = [100 * flood.now.get(keys[tag], float("nan")) for tag in out.index]
    if out.isna().any(axis=None):
        raise ValueError(f"Missing area values: {out.columns[out.isna().any()].tolist()}")
    return out.astype(float)


def load(bundle: Path, sites_csv: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Sites with climate values; clusters; localities in the Visakhapatnam region."""
    sites = pd.read_csv(sites_csv).merge(pd.read_csv(SOURCE / "site_blocks.csv"), on="id", how="left", validate="one_to_one")
    moved = pd.read_csv(SOURCE / "site_locality_overrides.csv").set_index("id")
    for column in ("district_name", "block_name"):  # projects pinned to a city centre, moved to their named locality
        sites[column] = sites.id.map(moved[column]).fillna(sites[column])
    sites["key"] = sites[["state_name", "district_name", "block_name"]].fillna("").map(normalize_name).agg("|".join, axis=1)
    heat = block_values(bundle, "twb_days_ge_28", SLICES)
    rain = block_values(bundle, "pr_max_1day_precip", {"rain_base": SLICES["base"], "rain_b40": SLICES["b40"]})
    hot = block_values(bundle, "txge35_extreme_heat_days", {"hot_base": SLICES["base"], "hot_b40": SLICES["b40"]})
    flood = block_values(bundle, "jrc_flood_extent_rp100", {"flood": "snapshot__Current"})
    for table in (heat, rain, hot, flood):
        for column in table.columns.difference(["state", "district", "block"]):
            sites[column] = sites.key.map(table[column])
    sites["cluster"] = [cluster_of(a, b) for a, b in zip(sites.latitude, sites.longitude)]
    sites = sites.merge(pd.read_csv(SOURCE / "site_groundwater.csv")[["id", "assessment_unit", "rating"]], on="id", how="left", validate="one_to_one")
    sites["pipeline"] = sites[STAGES].fillna(0).sum(axis=1)
    clusters = sites[sites.cluster.ne("Other")].groupby("cluster")[[*SLICES, "rain_base", "rain_b40", "hot_base", "hot_b40", "flood"]].median()
    clusters["sites"] = sites.groupby("cluster").size()
    clusters["listed_operating"] = sites.groupby("cluster").operational_mw.sum()
    clusters["pipeline"] = sites.groupby("cluster").pipeline.sum()
    clusters["operating"] = pd.read_csv(SOURCE / "cluster_capacity.csv").set_index("cluster").operating_mw
    near = heat[heat.district.str.contains("Visakhapatanam|Anakapalli", na=False) & heat.block.isin(LOCALITIES)].set_index("block")
    if len(near) != len(LOCALITIES) or clusters[list(SLICES)].isna().any(axis=None):
        raise ValueError("Missing climate values for a cluster or locality")
    return sites, clusters, near


def heat_class(days: float) -> int:
    """Colour class 0-4."""
    return sum(days >= limit for limit in LIMITS)


def range_rows(rows: list[tuple[str, str, float, float, float]], full: int = 170) -> str:
    """Dot-chart rows: name, note and three values on a 0-to-``full`` day track."""
    html = []
    for name, note, *values in sorted(rows, key=lambda r: -r[3]):
        if max(values) > full:
            raise ValueError(f"{name} is above the {full}-day track")
        at = [100 * v / full for v in values]
        dots = "".join(f'<b class="h{heat_class(v)} d{i}" style="left:{x:.1f}%"></b>' for i, (v, x) in enumerate(zip(values, at)))
        numbers = "".join(f"<em>{'<1' if 0.05 <= v < 1 else round(v)}</em>".replace("<1", "&lt;1") for v in values)
        html.append(f'<div class="rg"><span>{escape(name)}<small>{"<br>".join(map(escape, note.splitlines()))}</small></span><div class="tr">'
                    f'<i style="left:{at[0]:.1f}%;width:{at[2] - at[0]:.1f}%"></i>{dots}</div>{numbers}</div>')
    return "\n".join(html)


def bars(values: pd.Series, unit: str) -> str:
    """Single-colour bars, longest first."""
    top = values.max()
    return "\n".join(f'<div class="bl"><span>{escape(k)}</span><div><i style="width:{100 * v / top:.1f}%"></i></div><em>{round(v):,}{unit}</em></div>'
                     for k, v in values.sort_values(ascending=False).items())


def groundwater_rows(sites: pd.DataFrame) -> str:
    """One row per city, one square per listed site, coloured by its groundwater rating."""
    html = []
    shown = sites[sites.cluster.ne("Other")]
    over = shown.rating.eq("over_exploited").groupby(shown.cluster).mean()
    safe = shown.rating.eq("safe").groupby(shown.cluster).mean()
    for name in sorted(over.index, key=lambda n: (-over[n], safe[n], n)):
        rows = shown[shown.cluster.eq(name)]
        area = rows.assessment_unit.where(rows.assessment_unit.notna() & ~rows.assessment_unit.str.contains("/", na=False), rows.block_name).fillna(name)
        area = area.map(lambda a: AREA_NAMES.get(a.lower(), a.replace("_", " ").title())).where(rows.rating.ne("unmatched"), "Area could not be matched")
        squares = []
        for rating, label in RATINGS.items():
            for place, count in area[rows.rating.eq(rating)].value_counts().items():
                state = "not known" if rating == "unmatched" else label.lower()
                tip = escape(f"{place}|{count} of {len(rows)} listed sites in {name}|Groundwater: {state}")
                squares += [f'<b class="q-{rating}" data-t="{tip}"></b>'] * count
        html.append(f'<div class="gw"><span>{escape(name)}</span><div>{"".join(squares)}</div><em>{int(rows.rating.eq("over_exploited").sum())} of {len(rows)}</em></div>')
    return "\n".join(html)


def power() -> pd.Series:
    """Outside power figures in MW, by name; sources are in the table."""
    return pd.read_csv(SOURCE / "power_figures.csv").set_index("name").mw


def grid_bars(rows: list[tuple[str, float, str]], full: float) -> str:
    """Bars on one shared scale; kind ``peak`` is the grey comparison bar."""
    return "\n".join(f'<div class="bl gb {kind}"><span>{escape(name)}</span><div><i style="width:{100 * mw / full:.1f}%"></i></div><em>{mw:,.0f} MW</em></div>'
                     for name, mw, kind in rows)


def build_facts(sites: pd.DataFrame, clusters: pd.DataFrame, near: pd.DataFrame, areas: pd.DataFrame) -> dict[str, str]:
    """Numbers for the text."""
    capacity = pd.read_csv(SOURCE / "cluster_capacity.csv").set_index("cluster")
    india = capacity.loc["India"]
    facts: dict[str, object] = {
        "op_india": f"{india.operating_mw:,}", "op_gw": round(india.operating_mw / 1000, 1), "uc_india": india.under_construction_mw,
        "firm_india": f"{india.under_construction_mw + india.planned_mw:,}", "n_sites": len(sites), "n_unknown": int(sites.stage.eq("Capacity not listed").sum()),
        "pipe_all": f"{round(sites.pipeline.sum(), -2):,.0f}",
    }
    for name in capacity.index.drop("India"):
        tag = re.sub(r"\W+", "_", name.lower()); row = capacity.loc[name]
        facts[f"op_{tag}"] = f"{row.operating_mw:,}"
        facts[f"op_pct_{tag}"] = round(100 * row.operating_mw / india.operating_mw)
        facts[f"firm_pct_{tag}"] = round(100 * (row.under_construction_mw + row.planned_mw) / (india.under_construction_mw + india.planned_mw))
    for name, row in clusters.iterrows():
        tag = re.sub(r"\W+", "_", name.lower())
        facts[f"pipe_{tag}"] = f"{round(row.pipeline, -1):,.0f}"
        facts[f"pipe_pct_{tag}"] = round(100 * row.pipeline / sites.pipeline.sum())
        for s in SLICES:
            facts[f"d_{tag}_{s}"] = round(row[s])
        facts[f"rain_{tag}"] = round(row.rain_b40); facts[f"flood_{tag}"] = round(100 * row.flood)
    for name, row in near.iterrows():
        facts["n_" + re.sub(r"\W+", "_", name.lower()).strip("_")] = round(row.b40)
    for tag, row in areas.iterrows():
        for column, value in row.items():
            facts[f"a_{tag}_{column}"] = "less than 1" if 0.05 <= value < 1 and column != "flood" else round(value)
    rise = areas.wbavg_b40 - areas.wbavg_base
    facts["wb_rise_low"], facts["wb_rise_high"] = f"{rise.min():.1f}", f"{rise.max():.1f}"
    humid = capacity.loc[["Mumbai region", "Chennai", "Delhi NCR"], "operating_mw"].sum()
    dry = capacity.loc[["Hyderabad", "Pune", "Bengaluru"], "operating_mw"].sum()
    facts["pct_humid"], facts["pct_dry"] = round(100 * humid / india.operating_mw), round(100 * dry / india.operating_mw)
    by_2030 = int(india.operating_mw + india.under_construction_mw + india.planned_mw)
    facts["cap_2030"], facts["times_2030"] = f"{round(by_2030, -2):,}", round(by_2030 / CAPACITY_2020)
    facts["times_now"] = round(india.operating_mw / CAPACITY_2020)
    facts["planned_india"] = f"{india.planned_mw:,}"
    today = clusters[clusters.operating.notna()]
    planned = sites[sites.pipeline.gt(0) & sites.b40.notna()]
    facts["avg_today"] = round((today.operating * today.b40).sum() / today.operating.sum())
    facts["avg_planned"] = round((planned.pipeline * planned.b40).sum() / planned.pipeline.sum())
    running = sites[sites.operational_mw.gt(0)]
    p, mumbai, viz = power(), capacity.loc["Mumbai region"], clusters.pipeline["Visakhapatnam region"]
    facts["share_generation"] = f"{100 * india.operating_mw / p.installed_india:.1f}"
    facts["share_peak_2032"] = round(100 * p.added_2032 / p.peak_india_2032)
    facts["times_2032"] = round(p.added_2032 / india.operating_mw)
    facts["mumbai_plan_mw"] = f"{mumbai.under_construction_mw + mumbai.planned_mw:,.0f}"
    facts["mumbai_plan_pct"] = round(100 * (mumbai.under_construction_mw + mumbai.planned_mw) / p.peak_mumbai)
    facts["connections_mumbai"], facts["connected_mumbai"] = f"{round(p.connections_mumbai, -2):,}", p.connected_mumbai
    facts["viz_peak_pct"] = round(100 * viz / p.peak_east_ap)
    facts["water_visakhapatnam"] = round(clusters.pipeline["Visakhapatnam region"] * LITRES_PER_MW / 1e6)
    facts["gw_sites"], facts["gw_over"] = len(running), int(running.rating.eq("over_exploited").sum())
    facts["gw_safe_pipe_pct"] = round(100 * sites[sites.rating.eq("safe")].pipeline.sum() / sites.pipeline.sum())
    return {k: str(v) for k, v in facts.items()}


def check_claims(sites: pd.DataFrame, clusters: pd.DataFrame, near: pd.DataFrame, areas: pd.DataFrame, facts: dict[str, str]) -> list[str]:
    """Statements in words that the data must support."""
    c, f = clusters, lambda k: float(facts[k].replace(",", ""))
    viz = sites[sites.cluster.eq("Visakhapatnam region")]
    a = areas
    rated = lambda place: sites[sites.cluster.eq(place)].rating.value_counts().to_dict()
    mumbai = sites[sites.cluster.eq("Mumbai region")]
    gain = {t: f(f"firm_pct_{t}") - f(f"op_pct_{t}") for t in ("mumbai_region", "chennai", "delhi_ncr", "bengaluru", "hyderabad", "pune", "kolkata")}
    p = power()
    claims = {
        "data centres are under 1% of record peak demand today": f("op_india") / p.peak_india < 0.01,
        "projected demand is about 15 times today's capacity": 14 <= p.added_2032 / f("op_india") <= 16,
        "about three quarters of Mumbai's capacity, now and planned, is along Thane-Belapur Road": 0.7 < p.corridor_operating / f("op_mumbai_region") < 0.8 and 0.7 < p.corridor_firm / f("mumbai_plan_mw") < 0.8,
        "firm plans for 2030 are far below the projection": f("cap_2030") < 0.3 * p.added_2032,
        "Mumbai's planned connections are more than the city's record peak": p.connections_mumbai > p.peak_mumbai,
        "Mumbai's plans to 2030 are more than a third of its record peak": 34 <= f("mumbai_plan_pct") < 45,
        "listed proposals are about four fifths of the eastern company's peak": 75 <= f("viz_peak_pct") <= 85,
        "the State's estimate is about the whole State's record peak": abs(p.state_visakhapatnam / p.peak_ap - 1) < 0.05,
        "all but one Bengaluru site is over-used, and that one is critical": rated("Bengaluru") == {"over_exploited": int(sites.cluster.eq("Bengaluru").sum()) - 1, "critical": 1},
        "Hyderabad has over-used, semi-critical and safe areas": {"over_exploited", "semi_critical", "safe"} <= set(rated("Hyderabad")),
        "every site around Pune is safe": set(rated("Pune")) == {"safe"},
        "humid heat could last for months around Mumbai and Visakhapatnam in the worst case": c.p60[["Mumbai region", "Visakhapatnam region"]].min() > 62,
        "two of 12 sites around Visakhapatnam are critical and ten within limits": rated("Visakhapatnam region") == {"safe": 10, "critical": 2},
        "every site has a groundwater rating or is marked unmatched": sites.rating.notna().all(),
        "groundwater is over-used at every operating site in Bengaluru": sites[sites.cluster.eq("Bengaluru") & sites.operational_mw.gt(0)].rating.eq("over_exploited").all(),
        "groundwater is rated safe at all sites around Mumbai": mumbai.rating.eq("safe").all(),
        "groundwater is rated safe at all listed capacity around Visakhapatnam": viz[viz.pipeline.gt(0)].rating.eq("safe").all(),
        "proposals are more than four times operating capacity": sites.pipeline.sum() > 4 * f("op_india"),
        "Visakhapatnam's worst case is almost four months": 112 <= c.p60["Visakhapatnam region"] < 122,
        "Mumbai's share of firm plans is a little below its share now": 0 < f("op_pct_mumbai_region") - f("firm_pct_mumbai_region") <= 8,
        "Hyderabad gains the most share in the firm plans": max(gain, key=gain.get) == "hyderabad" and gain["hyderabad"] >= 8,
        "Kolkata has more than two months of humid-heat days": c.b40["Kolkata"] > 62,
        "Visakhapatnam and Delhi NCR have more than a month": c.b40[["Visakhapatnam region", "Delhi NCR"]].min() > 31,
        "Mumbai's worst case is more than two and a half months": c.p60["Mumbai region"] > 77,
        "hot days rise in every named area": bool((a.hot_b40 > a.hot_base).all()),
        "severe floods could cover more than half of a typical area in Kolkata and Delhi NCR": c.flood[["Kolkata", "Delhi NCR"]].min() > 0.5,
        "Noida's area is far more flood-prone than Gurugram's or New Delhi's": a.flood["noida"] > 3 * a.flood[["gurugram", "newdelhi"]].max(),
        "about half of operating capacity is in the Mumbai region": 47 <= f("op_pct_mumbai_region") <= 53,
        "more than half of listed proposals are around Visakhapatnam": f("pipe_pct_visakhapatnam_region") > 50,
        "no operating capacity is listed around Visakhapatnam": viz.operational_mw.fillna(0).sum() == 0,
        "nothing listed around Visakhapatnam is at the building stage": viz.building_mw.fillna(0).sum() == 0,
        "Mumbai still leads the firm plans": f("firm_pct_mumbai_region") > 40,
        "Visakhapatnam has more than four times Mumbai's humid-heat days": c.b40["Visakhapatnam region"] > 4 * c.b40["Mumbai region"],
        "Hyderabad, Bengaluru and Pune stay below one day by mid-century": c.b40[["Hyderabad", "Bengaluru", "Pune"]].max() < 1,
        "hot days still increase in Hyderabad, Bengaluru and Pune": bool((c.hot_b40 > 1.1 * c.hot_base)[["Hyderabad", "Bengaluru", "Pune"]].all()),
        "Kolkata has the most humid-heat days": c.b40.idxmax() == "Kolkata",
        "Mumbai had almost none in the baseline": c.base["Mumbai region"] < 1,
        "inland Makavarapalem has less than half the coastal localities' days": near.b40["Makavarapalem"] < 0.5 * near.b40[["Bheemunipatnam", "Rambilli"]].min(),
        "Mumbai has the heaviest rain": c.rain_b40.idxmax() == "Mumbai region",
        "every cluster gets more rain on its wettest day": bool((c.rain_b40 > c.rain_base).all()),
        "the announced plans raise the average": f("avg_planned") > 1.3 * f("avg_today"),
    }
    return [text for text, ok in claims.items() if not ok]


def data_js(sites: pd.DataFrame, clusters: pd.DataFrame) -> str:
    """Map data: clusters, then single places outside them that have proposals. No company names."""
    xy = lambda lon, lat: (round((lon - 68) * 0.9205 * 20, 1), round((37.3 - lat) * 20, 1))
    rows = [[n, *xy(*CENTRES[n]), int(r.operating) if pd.notna(r.operating) else 0, round(r.pipeline), *[round(r[s], 2) for s in MAP_SLICES]]
            for n, r in clusters.iterrows()]
    other = sites[sites.cluster.eq("Other") & sites.pipeline.gt(0) & sites.b40.notna()]
    for (city, state), g in other.groupby(["city", "state"]):
        rows.append([f"{city}, {state}", *xy(g.longitude.mean(), g.latitude.mean()), 0, round(g.pipeline.sum()), *[round(g[s].median(), 2) for s in MAP_SLICES]])
    return ("/* Generated by tools/diagnostics/build_data_centre_case_study.py. [place, x, y, operating MW (Cushman & Wakefield H1 2026), "
            "proposed MW (Global DC Wiki, ODbL), humid-heat days: 2040-2060 SSP2-4.5, SSP5-8.5, then 2060-2080 SSP2-4.5, SSP5-8.5] */\n"
            f"const PLACES={json.dumps(rows, ensure_ascii=False, separators=(',', ':'))};\nconst LIMITS={json.dumps(LIMITS)};\n")


def main() -> int:
    """Build, or with ``--check`` report whether the committed files are current."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--sites", type=Path, help="site list CSV; default: the newest in the source folder")
    parser.add_argument("--locate", type=Path, metavar="BLOCKS", help="refresh site_blocks.csv from this block boundary file")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    sites_csv = args.sites or sorted(SOURCE.glob("global_dc_wiki_india_*.csv"))[-1]
    if args.locate:
        locate(sites_csv, args.locate).to_csv(SOURCE / "site_blocks.csv", index=False, lineterminator="\n")
    sites, clusters, near = load(args.bundle, sites_csv)
    areas = area_values(args.bundle)
    facts = build_facts(sites, clusters, near, areas)
    failed = check_claims(sites, clusters, near, areas, facts)
    for text in failed:
        print(f"WORDING NOT SUPPORTED: {text}")
    if failed:
        return 1
    p, capacity = power(), pd.read_csv(SOURCE / "cluster_capacity.csv").set_index("cluster")
    note = lambda r: "\n".join(([f"{int(r.operating):,} MW operating"] if pd.notna(r.operating) else [])
                               + ([f"{round(r.pipeline, -1):,.0f} MW proposed"] if r.pipeline else []))
    tables = {
        "range_clusters": range_rows([(n, note(r), r.base, r.b40, r.p60) for n, r in clusters.iterrows()]),
        "range_near": range_rows([(n.replace(" (Urban)", " city"), PLACE_NOTE[n], r.base, r.b40, r.p60) for n, r in near.iterrows()]),
        "groundwater": groundwater_rows(sites),
        "grid_mumbai": grid_bars([("City’s record peak", p.peak_mumbai, "peak"), ("Operating now", capacity.operating_mw["Mumbai region"], ""),
                                  ("Being built or planned to 2030", capacity.loc["Mumbai region", ["under_construction_mw", "planned_mw"]].sum(), ""),
                                  ("Planned grid connections to 2036", p.connections_mumbai, "")], p.peak_ap),
        "grid_visakhapatnam": grid_bars([("Peak demand, eastern Andhra Pradesh", p.peak_east_ap, "peak"), ("Record peak, whole State", p.peak_ap, "peak"),
                                         ("Proposals on the open list", round(clusters.pipeline["Visakhapatnam region"], -1), ""),
                                         ("State’s estimate for 2036–37", p.state_visakhapatnam, "")], p.peak_ap),
        "bars_rain": bars(clusters.rain_b40, " mm"), "bars_flood": bars(100 * clusters.flood, "%"),
    }
    page = render((args.__dict__.get("article") or ARTICLE).joinpath("article.template.html").read_text(encoding="utf-8"), facts | tables)
    companies = [o for o in sites.operator.dropna().unique() if len(o) > 3 and o not in QUOTED and re.search(rf"\b{re.escape(o)}\b", page)]
    if companies:
        raise ValueError(f"Company names on the page: {companies}")
    outline = "/* State outlines, copied from the city heat case study. */\n" + re.search(r"const INDIA=.*?;\n", OUTLINES.read_text(encoding="utf-8")).group(0)
    outputs = {"facts.json": json.dumps(facts, indent=1, ensure_ascii=False) + "\n", "places.js": data_js(sites, clusters), "india.js": outline, "index.html": page}
    outputs[WEBSITE_FILE] = standalone(re.sub(r"<!--draft-->.*?<!--/draft-->", "", page, flags=re.S), ARTICLE, {"places.js": outputs["places.js"], "india.js": outline}, image="visakhapatnam.jpg")
    stale = [n for n, t in outputs.items() if not (ARTICLE / n).exists() or (ARTICLE / n).read_text(encoding="utf-8") != t]
    if args.check:
        print("Out of date: " + ", ".join(stale) if stale else "Case study is current")
        return 1 if stale else 0
    for name in stale:
        (ARTICLE / name).write_text(outputs[name], encoding="utf-8", newline="\n")
    print("Updated:", ", ".join(stale) or "nothing")
    print(clusters.round(1).to_string()); print({k: v for k, v in facts.items() if k.startswith(("avg", "n_", "op_pct", "pipe_pct", "firm_pct"))})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
