# Next session: data centre case study (written 2026-12-30)

**Start here.** The user's ten comments below were **applied on 2026-12-30 (CHG-1315)** and the page was republished. Open now:

1. **The user reviews the rewritten draft (CHG-1318).** Answer first, about 2,000 words including chart labels, before the details and references. Cut: warm
   nights, dry spells, 30 °C days, the Delhi detail, Mumbai and Pune, the bar chart of capacity and "Putting it together". The longer text is in Git at `10b92bf`.
2. Decided: the blue band is 6 → 119 (pessimistic late century); the groundwater figure is one square per site from the user's PDF only. Hyderabad, Bengaluru
   and Pune must not be called water stressed as a group: Pune is rated safe and Hyderabad is mixed.
   A good groundwater rating must never read as approval to build (user, 2026-12-30): the page says "within limits", not "safe".
   Power figures and their sources are in `source/power_figures.csv`. **Before publication, ask the Maharashtra State Load Despatch Centre for permission:** its
   report says its information should not be used without it. The peak for eastern Andhra Pradesh (about 5,500 MW) rests on one trade article.
   Lead not used: a Guardian and SourceMaterial investigation is said to report that data centre demand was the main reason given for keeping Mumbai's coal
   plants open. The copies tried on 2026-12-31 could not be opened. Read the original or the regulator's order before using it.
3. "Reported to use seawater" (Mumbai and Chennai) rests on one study. No second source naming such a site was found.
4. The company behind one large Visakhapatnam project says it will cool with air, not water (Free Press Journal, 12 Oct 2026). The draft says so without the name.

Groundwater result: `source/GROUNDWATER_CHECK.md`. The comments are kept below as a record.

- Draft: https://claude.ai/artifact/3MoHAzsayWkmSbbf2TJVwi (slug `1319ac4d-f9c5-4e3b-91b9-f13ec04078bd`)
- Edit `docs/artifacts/data_centre_cooling/article.template.html`; numbers and tested claims are in
  `tools/diagnostics/build_data_centre_case_study.py`.

## The user's comments, with notes for doing them

**1. Map captions.** Wanted: "50% of operating capacity today is in the Mumbai region" and "53% planned capacity is in Visakhapatnam".
Caution on the second: on this page "planned" is a Cushman & Wakefield (C&W) category (3,351 MW), which hardly includes Visakhapatnam. The 53% is
a share of proposals on the open list. Suggested: "53% of **proposed** capacity is around Visakhapatnam". If the user prefers "planned", the
text must stop using "planned" for the C&W figure.

**2. Reword "Many new sites are proposed in new places."** Suggested: "Some of the largest proposals are for places with few or no data
centres today."

**3. Check the water-stress statement with CGWB data.** File: `C:\\Users\\22015611\\Downloads\\cgwb.pdf` (97 pages, about 6,700 rows; title
"Book1"). It is the **Ground Water Resource Assessment 2025 by assessment unit**: S. No., State, District, Assessment Unit, Category
(`safe`, `semi_critical`, `critical`, `over_exploited`, `salinity`).
- It lists blocks, so match it to each data centre's block in `source/site_blocks.csv` plus `source/site_locality_overrides.csv`. Names are in
  capitals and spelled differently; match on State and district first, and report every unmatched site. In a quick search "Gautam Buddha",
  "Gurugram", "Kolkata" and "Chennai" were not found in the first spelling tried, so look for other spellings or missing urban units.
- Copy the PDF into `source/` with its origin, and save the extracted table as CSV.
- Report separately for operating and proposed sites, by number of sites and by MW.
- **It is not the same measure.** CGWB shows how heavily groundwater is used. The current sentence cites the World Resources Institute
  (WRI) India, whose measure is water stress. Its headline was read; its method was not. A result such as "x of y sites are in blocks where
  groundwater is over-used" should be written as its own statement, not as proof of WRI's.
- WRI link: https://wri-india.org/data/more-half-indias-data-centres-are-water-stressed-regions

**4. Add a References section to both case studies** (this one and the city heat one). Keep the links in the text as well.
- Data centres: C&W India Data Centre H1 2026; Global DC Wiki (22 Dec 2026, ODbL credit must stay); PIB release 2239616 (13 Mar 2026);
  PIB release 2227953 (Budget, tax holiday); CEEW data centre study 2026; WRI India; US Department of Energy guide (I. Metzger, NREL);
  Reserve Bank, Report on Currency and Finance 2022-23 (PDF p. 107); tele.net (24 Dec 2026); CGWB 2025 once used; Joint Research Centre
  flood maps (Baugh et al. 2024, doi 10.2905/JRC.VD32YWG); NASA NEX-GDDP-CMIP6; the IRT Technical Guidance Note; Stull (2011) for wet-bulb.
- City heat: Chegwidden and Freeman 2023 (CarbonPlan); ACGIH heat stress guidance (Cal/OSHA copy); ILO news release and Down To Earth
  (2 Jul 2019); NASA NEX-GDDP-CMIP6; the IRT Technical Guidance Note.
- After changing the heat study, rebuild it, update its page (slug `ae410222-3dfa-4b0e-8c22-62d2b89b3f48`) and tell the user to **send the vendor
  the new `city_heat_case_study_for_website.html`** if they have already sent the old one.
- Add "References" to the page order in the style guide.

**5. Reference for "Some coastal sites use seawater instead."** Found: CEEW study p. 10: "Most hyperscaler data centres in India, located in the
coastal regions of Mumbai and Chennai, are proximal to landing stations, leverage seawater cooling…"; p. 19: Andhra Pradesh promotes
seawater cooling for coastal data centres. PDF: https://www.ceew.in/sites/default/files/ceew-data-centre-study-web-ready-final.pdf.
The p. 10 claim is strong and matters to the argument (those sites depend less on evaporation). Look for a second source, and consider
mentioning the Andhra Pradesh point where the text discusses Visakhapatnam.

**6. Write this more clearly:** "These firmer plans look much like today. About 45% is in Mumbai. Hyderabad's share grows to 18%, from 8% now."
Suggested: "Most of what is being built or firmly planned will still go to the cities that lead today. Mumbai will get about 45% of it, a
little less than its share now. Hyderabad is the big gainer: it has 8% of today's capacity but 18% of what is planned."

**7. Write this more clearly:** the paragraph starting "The picture changes when we add everything that has been proposed". Suggested: "Now add
the projects that have only been announced, and the map changes. An open list of proposals adds up to about 8,400 megawatts, more than four
times what India has today. More than half of it, about 4,430 megawatts, is around Visakhapatnam, a region where the list shows no
operating data centre capacity. Mumbai comes next with about 1,680 megawatts, and Hyderabad with about 1,130." Add "more than four times" to
`check_claims` (8,392 / 1,789 = 4.7).

**8. "12 → 19" is not impactful. Find something better** for the blue band. Options, all from current data:
- **"43 or 14 days"**: the same region, on the coast or inland (recommended: concrete, surprising and useful for a decision).
- "4×": Visakhapatnam's humid-heat days against Mumbai's by mid-century (37 and 8).
- "6 → 37": humid-heat days a year around Visakhapatnam, 1990-2010 to 2040-2060.
- "0 → 4,430 MW": operating against proposed around Visakhapatnam.
Offer two or three in place, not as a list; the user prefers to judge in the draft. The 12 and 19 can stay in the text or go.

**9. City chart labels.** Replace "none operating on the list" with the proposed capacity, for example "4,430 MW proposed". Consider showing both for
every row ("890 MW operating · 1,680 proposed"). The two numbers come from different sources, so say so in the chart note.

**10. Rewrite the whole "Three groups stand out" part; it is bland.** Lead with contrast and consequence, not categories. Ideas: Kolkata's 69
days is more than two months; Mumbai goes from fewer than one day to 8, then 81 in the worst case; Hyderabad and Bengaluru stay near zero
while hot days rise. Keep to plain words, and do not play down danger. Headings should state a finding.

## Standing rules (user)

- Judge from the narrative: put options in the draft, do not send lists of facts to sort.
- Humid heat and cooling first, rain and flood in support. City clusters only, no company names as owners or builders (the build enforces this).
- Mean of all models, TaiESM1 included. Say "proposed" or "announced", never that capacity "is shifting".
- Organisation names in full. No wording that plays down danger. No photographs. One grid, constant width.
- Every artifact is committed with its page kept in step.

## Known limits

- One location is inferred (1,400 MW proposal placed in Makavarapalem).
- The tax holiday is confirmed as a Budget proposal only. The 26.3 GW figure is from a news report of a reply in Parliament.
- Cyclones, storm surge and drainage are not covered.
- `source/PIPELINE_CHECK.md` names companies: internal only.

## Commands (repository root)

```bash
PY=/mnt/c/Users/22015611/AppData/Local/miniconda3/envs/irt/python.exe
$PY -m tools.diagnostics.build_data_centre_case_study --bundle D:/projects/irt_data/processed_optimised          # build
$PY -m tools.diagnostics.build_data_centre_case_study --bundle D:/projects/irt_data/processed_optimised --check  # writes nothing
$PY -m tools.diagnostics.build_city_heat_article --bundle D:/projects/irt_data/processed_optimised
node qa/harness/case-study-check.mjs docs/artifacts/data_centre_cooling/index.html <out_dir>                      # browser check, screenshots
```

Then publish `index.html` and `places.js` to the page above, and commit. Neither WSL nor the irt environment has a PDF reader; `pypdf` from its
PyPI wheel in a temporary folder reads the CGWB file (it prints many harmless warnings).
