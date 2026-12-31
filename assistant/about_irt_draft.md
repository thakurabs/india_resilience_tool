# About IRT and method facts: DRAFT for user approval (phase 1 B4)

Status: **approved by the user 2026-12-23; live as CHG-1222 (`india_resilience_tool/assistant/about.py`)**. Written by the build session on 2026-12-23 from the sources named beside each
statement (`assistant/design_n2_phase1.md` §7 decision 4: nothing goes live until the user approves the text).
After approval these texts become the reviewed records that `explain_term` returns, and the system prompt's
"draft wording" paragraph is replaced by the approved About IRT text.

Sources: TGN = the live Technical Guidance Note, https://irt.resilience.org.in/technical-documentation/ (the final
version, user 2026-12-23; read 2026-12-23). The repo copy `docs/technical_guidance_note.md` matches about 88% of it
sentence for sentence but lacks the sea-level sections (§2.5, §5.6, A.7). Also: the published
catalogue and place lists as the assistant loads them from the bundle (`C:\irt_data\processed_optimised`, read
2026-12-23); `india_resilience_tool/config/metrics_registry.py`; `AGENTS.md` (baseline decision of 2026-12-10);
CHG-1191 (developer named, user decision 2026-12-20).

---

## 1. About IRT (for "what is IRT", "who made it", "where does the data come from")

User 2026-12-23: the assistant gives **only the first paragraph** (1a). Paragraphs 1b and 1c, and the method facts
of §2, are shared only when the user asks for more.

**1a. Default answer:**

> The India Resilience Tool (IRT) was developed in-house by the Foundation for Resilience Actions (FRA) and launched
> on 9 December 2026 at the Climate Conclave session of Invest Telangana by the Deputy Chief Minister of Telangana,
> Shri Mallu Bhatti Vikramarka. It shows how climate
> hazards may change across India, for every state and union territory (36), district (784) and block (7,137). It
> publishes 60 measures of heat, humid heat and heat stress at work, cold, rain, drought, river flooding and sea
> level.

**1b. On request (where the data comes from):**

> Most measures come from 24 global climate models (CMIP6), in NASA's downscaled version (NEX-GDDP-CMIP6) on a 0.25°
> grid. IRT calculates each measure on that grid and averages it over each district or block, weighted by
> area. Values are given for 1990-2010, the models' simulation of those years, which is the reference, and for
> 2020-2040, 2040-2060 and 2060-2080 under two futures: intermediate emissions (SSP2-4.5) and very high emissions
> (SSP5-8.5). River flooding is a present-day map of a 1-in-100-year river flood from the European Commission's Joint
> Research Centre, with no future scenarios. Relative sea-level change comes from the IPCC's Sixth Assessment Report and
> covers coastal districts and blocks only.

**1c. On request (what IRT is not):**

> IRT describes hazards: physical conditions such as hot days, heavy rain or dry spells. It is not a risk score: it
> does not include who or what is exposed, how vulnerable they are, or likely losses. Values are model estimates of
> average conditions over 21 years, not observed weather and not a forecast for any particular year.

| Statement | Source |
|---|---|
| Developed by the Foundation for Resilience Actions | CHG-1191, user decision 2026-12-20 |
| Developed in-house by FRA; launched 9 Dec 2026, Invest Telangana Climate Conclave, by Deputy CM Mallu Bhatti Vikramarka | user, 2026-12-23 |
| 36 states/UTs, 784 districts, 7,137 blocks | bundle place lists (2026-12-23); TGN §4.2 (784 / 7,137) |
| 60 measures; the families named | published catalogue (2026-12-23): workplace heat stress 9, humid heat 5, daytime heat 5, night-time heat 4, heatwaves 4, average temperature 2, cold 11, extreme rainfall 7, wet and dry spells 1, drought 9, river flooding 2, sea level 1 |
| 24 CMIP6 models, NEX-GDDP-CMIP6, 0.25° grid | TGN §2.1, §2.3 |
| Calculated on the grid, area-weighted to district and block | TGN §4.1, §4.2 |
| 1990-2010 reference; three 21-year future windows; two SSPs | TGN §2.1, §2.2 |
| River flood: CEMS-GloFAS v2.1 (JRC), 1-in-100-year, static "Snapshot" | TGN §2.4, §5.5 |
| Relative sea-level change: IPCC AR6, coastal units only | TGN §2.5, §5.6, A.7 |
| Hazard, not risk; no exposure or vulnerability; not losses | TGN §1 |
| Period averages, not observations, not a forecast for a year | TGN §4.3 ("Interpreting the period summaries") |

---

## 2. Method facts (one short record each, for `explain_term`)

Each record is what the assistant may say. The five existing reviewed terms in `terms.py` (scenarios, periods,
baseline, ensemble, downscaling) stay as they are.

**F1. Standard choices.** When the user does not choose, IRT shows intermediate emissions (SSP2-4.5), 2040-2060
and the median of the climate models, and says so under the answer.
*Source:* `catalogue.DEFAULTS` as shown in the agent's selection notes (live output 2026-12-23).

**F2. Median of the models.** For each place, scenario and period, IRT takes the middle value of the climate
models' results; half the models give a higher value and half a lower one. Models without a valid value are left
out, so the number of models behind a value can be fewer than 24 for some measures; IRT's Technical Guidance Note
gives the details (§4.3; aridity §5.3.2; workplace heat stress §5.4.4).
*Source:* TGN §4.3, §5.3.2, §5.4.4; `terms.py` "ensemble". User 2026-12-23: no model counts for single measures;
route the user to the sections.

**F3. Reference period for thresholds.** Measures that count days or rain above a local threshold (very hot days
and nights, warm and cold spells, heatwave measures, very wet and extremely wet days) set that threshold from each
place's own 1990-2010 climate in the models, so "unusually hot" means hot for that place and time of year.
*Source:* TGN §5.1, §5.2; AGENTS.md (TX90p, TN90p, WSDI, heatwave metrics, R95p, R99p, R95pTOT, TX10p, TN10p, CSDI
use 1990-2010).

**F4. SPI fitting period.** The Standardised Precipitation Index compares each month's rainfall with a gamma
distribution fitted, for each calendar month and timescale (3, 6 or 12 months), on the 1990-2010 baseline; the
fitted distribution is kept unchanged for the future periods. This is published.
*Source:* TGN §5.3.3 and A.3 ("All SPI metrics use a gamma distribution fitted by MoM over the calibration period
1990-2010"). User 2026-12-23: follow the TGN. Persona run 1 (PD-07) was told the fitting period was unpublished.

**F5. Workplace heat stress (WBGT).** Shaded WBGT follows CarbonPlan's method from daily climate data (air
temperature as radiant temperature, wind fixed at 0.5 m/s), corrected against the UHE-Daily reference over
1985-2014; outdoor (sun) WBGT adds a sunlight-and-wind adjustment. Both estimate the daily peak, not an hourly
calculation.
*Source:* TGN §5.4.2, §5.4.3.

**F6. District and block values.** A value is the area-weighted average of the 0.25° grid cells over the district
or block (IRT's Technical Guidance Note, §3.3 and §4.2). Places inside one block share its values. A block may overlap only a few grid cells, and
neighbouring blocks inside the same cell get identical values. Block boundaries are the LGD block set (via bharatlas); districts are merged from their blocks.
*Source:* TGN §4.2, §3.3. User 2026-12-23: say 0.25° grid cells, not km, and cite the note.

**F7. River flooding.** Flood depth (metres) and flood extent for a 1-in-100-year river flood, modelled for the
present day (CEMS-GloFAS v2.1). Not an observed flood, and not available for future periods or scenarios.
*Source:* TGN §2.4, §5.5.

**F8. Relative sea-level change.** IPCC AR6 regional projections of relative sea-level change, that is change
relative to the local land surface (medium
confidence, the median projection), in millimetres against the 1995-2014 average, for SSP2-4.5 and SSP5-8.5. The
future periods use single years, not averages: 2030, 2050 and 2070 for 2020-2040, 2040-2060 and 2060-2080. Values
are estimated along the coastline of each coastal district or block; units without a coastline have none. 200 mm
means relative sea level 20 cm above the 1995-2014 average. It is not a flood depth and does not show which land would be
under water.
*Source:* TGN §2.2, §2.5, §5.6, A.7. User 2026-12-23: name it relative sea-level change.

**F9. What IRT does not publish.** No overall or combined risk score, no observed weather records, no groundwater
or water-supply measures, no landslide measure, no values below block level, and no years after 2080.
*Source:* TGN §1 (hazard only); published catalogue (2026-12-23: 60 measures, none for groundwater or landslide);
TGN §2.2 (last window 2060-2080).

---

## 3. Decisions (no open questions)

Decided (user, 2026-12-23):
- Only paragraph 1a by default; the rest on request.
- SPI (F4): follow the TGN (1990-2010). Reaffirmed 2026-12-27 (CHG-1270): Ask IRT states 1990-2010 everywhere,
  including the SPI measure cards, which had said "calibrated on 1981-2010; IRT plans to move it".
- The live documentation is the final TGN and the method source the assistant cites.
- Citation form: "IRT's Technical Guidance Note, §4.3 (irt.resilience.org.in/technical-documentation)".
- "Is IRT official / a government tool?" (user, 2026-12-23, after a live reply said "I can't say whether it is or is
  not a government tool"): the record `official` reads "IRT is not a government tool. It was developed in-house by
  the Foundation for Resilience Actions (FRA)."
- Records are given as written: sentences may be left out, items are not regrouped, counted or summarised (a live
  reply put the data paragraph's last two sentences under "Two measures come from elsewhere"; river flooding alone
  has two measures).
