# Case study: India's next data centres: how hard will they be to keep cool?

- **Title:** Cooling India's next data centres
- **Artifact URL:** https://claude.ai/artifact/3MoHAzsayWkmSbbf2TJVwi
- **Slug:** `1319ac4d-f9c5-4e3b-91b9-f13ec04078bd`
- **Status:** second draft, 2026-12-30, with the user's ten comments applied, for the Use Cases tab of irt.resilience.org.in. The user is
  deciding on a rewrite for readability.

Follows [`../CASE_STUDY_STYLE_GUIDE.md`](../CASE_STUDY_STYLE_GUIDE.md). Edit `article.template.html`; the other files are generated.
Send `data_centre_cooling_case_study_for_website.html` to the website vendor (one self-contained file).

## Update it

From the repository root, in the `irt` environment. No climate data is downloaded or computed.

```powershell
python -m tools.diagnostics.build_data_centre_case_study --bundle D:/projects/irt_data/processed_optimised --check
python -m tools.diagnostics.build_data_centre_case_study --bundle D:/projects/irt_data/processed_optimised
```

For a newer site list, run `python case_study/data_centres/fetch_global_dc_wiki.py`, then build once with
`--locate D:/projects/irt_data/blocks_4326.geojson`. The build stops if the data no longer supports a statement made in words.

## Data and method

- Inputs and notes: `case_study/data_centres/source/` (site list, capacity by city, reconciliation, project check, locality overrides).
- Humid-heat day: daily average wet-bulb 28 °C or more (`twb_days_ge_28`), block level, mean of all published models.
- City value: median over the blocks of that city's listed sites. The 12 and 19 day averages are weighted by capacity.
- Groundwater: Central Ground Water Board 2025 ratings, matched by `case_study/data_centres/match_groundwater.py`
  ([method and result](../../../case_study/data_centres/source/GROUNDWATER_CHECK.md)).
- Blue band: 6 → 119, pessimistic late century (user, 2026-12-30).
- Groundwater figure: one square per listed site, coloured by its rating. The text and the figure both use only the PDF the user supplied (user,
  2026-12-30). The earlier options used district percentages from another workbook and are gone from the page. Their files are no longer used:
  `districts.js`, `tools/diagnostics/data_centre_groundwater.py` and `case_study/data_centres/source/groundwater_extraction_by_district.csv`.
- Five projects are moved from a city-centre pin to their named locality. One of them (1,400 MW) is **inferred** to be in Makavarapalem.
- Rulings (user, 2026-12-30): humid heat and cooling first, rain and flood in support; city clusters, no company names (the build
  refuses to write one); present capacity first, then proposed. The maps have
  separate Period and Scenario selectors, future only, because few data centres existed in 1990-2010.
- Proposals come from Global DC Wiki under the ODbL. The credit on the page must stay.

## Checks (2026-12-30)

- 855 site values (humid heat and rain) match irt.resilience.org.in to 0.005; 42 more are in States not pulled.
- Two maps, hover, period buttons and three screen sizes tested in a browser; the website file tested too.

## Full version for review (2026-12-30)

The user asked for every relevant number to be in the draft, to trim from the narrative rather than from a list. Not used, because they are no
longer true: Mumbai at 7.5 times Pune's humid heat, Chennai as the most humid, a 15-day gap across Delhi NCR, and mid-2025 city shares.
The old "36 or 37 times" compared 2031-32 electricity demand (13.56 GW) with 2020 capacity (375 MW). The page instead compares capacity in 2020
with capacity by 2030 if all firm plans are built (about 15 times).

Outside facts read at source: CEEW study, WRI India (headline only), Reserve Bank report (PDF p. 107), US Department of Energy guide,
Cushman & Wakefield, PIB release. The tax holiday is a Budget proposal; whether it was enacted is not confirmed.

## Before publishing

- Someone should approve the map outline and the advice cards.
- Cyclones, storm surge and local drainage are not covered. The page says so.
