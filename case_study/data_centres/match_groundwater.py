"""Match data centre sites to the 2025 groundwater assessment (Central Ground Water Board, CGWB).

Usage: ``python case_study/data_centres/match_groundwater.py [--extract PYPDF_WHEEL]``

``--extract`` reads the PDF again and rewrites ``cgwb_units_2025.csv``. Without it, only the match is rebuilt.
The assessment uses its own units. Most have the same name as the site's block; ``UNITS`` lists the others.
Where a site could lie in more than one unit and the units have different ratings, it stays ``unmatched``.
"""

from __future__ import annotations

import argparse
import logging
import re
import sys
from pathlib import Path

import pandas as pd

SOURCE = Path(__file__).parent / "source"
RATINGS = {"safe", "semi_critical", "critical", "over_exploited", "salinity"}
TOTAL_UNITS, OVER_EXPLOITED, CRITICAL = 6762, 730, 201  # published totals, PIB release on the 2025 assessment
STATES = {"tamilnadu": "tamil nadu"}
DISTRICTS = {
    "visakhapatanam": "visakhapatnam", "kamrup metro": "kamrup (m)", "ahmadabad": "ahmedabad", "gurugram": "gurgaon",
    "bengaluru rural": "bengaluru (rural)", "bengaluru urban": "bengaluru (urban)", "ramanagara": "bengaluru south",
    "mumbai suburban": "mumbai sub", "khordha": "khurda", "s.a.s nagar": "sas nagar", "thiruvallur": "tiruvallur",
    "ranga reddy": "rangareddy", "gautam buddha nagar": "g.b.nagar", "24 paraganas north": "north 24 parganas", "kolkata": "kolkatta",
}
# (district, block) -> units the site could be in. One rating among them settles it.
UNITS = {
    ("visakhapatnam", "visakhapatnam (urban)"): ["gajuwaka", "gopalapatnam", "maharanipeta", "mulagada", "seethammadhara"],
    ("visakhapatnam", "visakhapatnam(rural)"): ["visakhapatnam rural"],
    ("ntr", "vijayawada urban"): ["vijayawada central", "vijayawada east", "vijayawada north", "vijayawada west"],
    ("gaya", "bodhgaya"): ["bodh gaya"], ("patna", "patna sadar"): ["patna sadar", "patna urban"],
    ("gurgaon", "gurgaon"): ["gurgaon", "gurgaon_urban"], ("bengaluru (urban)", "bengaluru east"): ["bangalore-east", "bangalore-city"],
    ("bengaluru (urban)", "bengaluru north"): ["bangalore (north)", "bangalore-city"],
    ("bengaluru (urban)", "bengaluru south"): ["bangalore-south", "bangalore-city"], ("bengaluru south", "ramanagara"): ["ramanagar"],
    ("bhopal", "phanda"): ["phanda", "bhopal urban"], ("indore", "indore"): ["indore", "indore urban"], ("lucknow", "chinhat"): ["chinhat", "lucknow city"],
    ("mumbai", "mumbai city"): ["mumbai"], ("mumbai sub", "mumbai suburban"): ["andheri", "borivali", "kurla"],
    ("nagpur", "nagpur (urban)"): ["nagpur urban"], ("nashik", "nashik"): ["nasik"], ("cuttack", "cuttacksadar"): ["cuttack sadar"],
    ("jaipur", "sanganer"): ["sanganer_rural", "jaipur_urban"], ("chengalpattu", "thiruporur"): ["thirupporur"],
    ("hyderabad", "himayathnagar"): ["himayatnagar"], ("kolkatta", "township area"): ["kmc"],
    ("hyderabad", "bahadurpura"): ["bahadurpura", "charminar"],  # pinned to the city centre, real place unknown
    ("south east", "south east"): ["defence colony", "kalkaji"], ("new delhi", "new delhi"): ["chanakyapuri", "nazur land"],
}
AMBATTUR, INNER = ["ambattur"], ["egmore", "tondiarpet", "purasaivakkam", "mylapore"]


def extract(pdf: Path, wheel: Path) -> pd.DataFrame:
    """Read the assessment table from the PDF."""
    sys.path.insert(0, str(wheel))
    from pypdf import PdfReader  # not in the irt environment; read from a wheel

    logging.disable(logging.CRITICAL)
    rows = []
    for page in PdfReader(pdf).pages:
        for line in page.extract_text(extraction_mode="layout").splitlines():
            part = re.split(r"\s{2,}", line.strip())
            if part[0].isdigit():
                rows.append([int(part[0]), part[1], part[2], " ".join(part[3:-1]), part[-1].lower()])
    units = pd.DataFrame(rows, columns=["number", "state", "district", "unit", "rating"])
    counts = units.rating.value_counts()
    if (units.number.tolist() != list(range(1, TOTAL_UNITS + 1)) or set(units.rating) - RATINGS
            or counts["over_exploited"] != OVER_EXPLOITED or counts["critical"] != CRITICAL):
        raise ValueError(f"The table was not read completely: {len(units)} rows, {counts.to_dict()}")
    return units


def candidates(site: pd.Series) -> tuple[str, list[str]]:
    """District and possible units for one site, in the assessment's spelling."""
    if "Chennai" in (site.district_name, site.city) and site.district_name in ("Chennai", ""):
        north_west = site.latitude > 13.085 and site.longitude < 80.2
        return "chennai", AMBATTUR if north_west else INNER if site.latitude > 13.02 else ["velacheri", "mylapore"]
    if site.block_name == "Bezera (Pt)":  # listed under the neighbouring district in the assessment
        return "kamrup", ["bezera (part)"]
    district = DISTRICTS.get(site.district_name.lower(), site.district_name.lower())
    block = site.block_name.lower()
    return district, UNITS.get((district, block), [block])


def match(units: pd.DataFrame, sites: pd.DataFrame) -> pd.DataFrame:
    """Rating for each site; ``unmatched`` when no unit is found or the possible units disagree."""
    key = units.assign(state=units.state.str.lower().replace(STATES), district=units.district.str.lower(), unit=units.unit.str.lower())
    ratings = key.set_index(["state", "district", "unit"]).rating
    rows = []
    for _, site in sites.iterrows():
        district, names = candidates(site)
        state = site.state_name.lower() or "tamil nadu"
        found = {n: ratings.get((state, district, n)) for n in names}
        found = {n: r for n, r in found.items() if isinstance(r, str)}
        agreed = len(found) == len(names) and len(set(found.values())) == 1
        rows.append([site.id, " / ".join(found), next(iter(found.values())) if agreed else "unmatched", "; ".join(f"{n}: {r}" for n, r in found.items()) if not agreed else ""])
    return pd.DataFrame(rows, columns=["id", "assessment_unit", "rating", "note"])


def main() -> None:
    """Rebuild the match and print a summary."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--extract", type=Path, metavar="PYPDF_WHEEL")
    args = parser.parse_args()
    table = SOURCE / "cgwb_units_2025.csv"
    if args.extract:
        extract(SOURCE / "cgwb_groundwater_assessment_2025.pdf", args.extract).to_csv(table, index=False, lineterminator="\n")
    units = pd.read_csv(table, keep_default_na=False)
    sites = pd.read_csv(sorted(SOURCE.glob("global_dc_wiki_india_*.csv"))[-1]).merge(pd.read_csv(SOURCE / "site_blocks.csv"), on="id", how="left", validate="one_to_one")
    moved = pd.read_csv(SOURCE / "site_locality_overrides.csv").set_index("id")
    for column in ("district_name", "block_name"):
        sites[column] = sites.id.map(moved[column]).fillna(sites[column])
    text = ["state_name", "district_name", "block_name", "city"]
    sites[text] = sites[text].fillna("")
    result = match(units, sites).sort_values("id")
    result.to_csv(SOURCE / "site_groundwater.csv", index=False, lineterminator="\n")
    full = sites.merge(result, on="id")
    full["proposed_mw"] = full[["building_mw", "contracted_mw", "announced_mw"]].fillna(0).sum(axis=1)
    for name, column in (("Operating", "operational_mw"), ("Proposed", "proposed_mw")):
        part = full[full[column].fillna(0) > 0]
        print(f"\n{name}\n", part.groupby("rating")[column].agg(sites="size", mw="sum").round(0).to_string())
    print("\nAll sites\n", full.rating.value_counts().to_string())
    print("\nUnmatched\n", full[full.rating.eq("unmatched")][["city", "district_name", "block_name", "operational_mw", "proposed_mw", "note"]].to_string())
    print("\nOver-exploited or critical by district\n", full[full.rating.isin(["over_exploited", "critical"])].groupby(["district_name", "rating"])[["operational_mw", "proposed_mw"]].agg(["size", "sum"]).to_string())


if __name__ == "__main__":
    main()
