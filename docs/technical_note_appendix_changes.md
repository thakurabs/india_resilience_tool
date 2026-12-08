# Technical documentation: changes to the appendix

**Status:** compiled 2026-12-08 (CHG-1103); revised the same day after a full check of every appendix
table. Changes only; the page is not rebuilt here.

**Reviewed:** `Technical_documentation_IRT.html` (the version to go live, saved 2026-12-08 10:33),
Appendix A, sections A.1 to A.7. This version is newer than `docs/technical_guidance_note.md` in the
repository, which has no A.7; the changes below are written against the HTML.

**Why:** the web tool's metric help and the sector pop-ups (WR-20 in
[web_app_requirements.md](web_app_requirements.md)) point users to this documentation. The appendix uses
technical shorthand in its definitions, carries columns that repeat the same value in every row, misses
nine metrics the tool shows, uses names that differ from the tool, and has nothing on the sector
thresholds the pop-ups quote.

## Summary

| # | Change | Where |
|---|---|---|
| 1 | Replace the Appendix A tables with the revised tables below: Heat Risk and Heat Stress in separate sections, simpler definitions, redundant columns removed, labels matched to the tool, nine WBGT rows added, and a direction note naming the five metrics where lower is worse | Appendix A introduction and sections A.1-A.8 (renumbered) |
| 2 | Keep one figure mark (↗) on Extreme Heat Days (TX ≥ 35°C); it currently shows two | A.1 |
| 3 | Add Appendix B: Sector thresholds | New section after A.8, before References; add to the contents list |
| 4 | Resolve three points before publishing | Appendix A introduction, A.6, A.8 |
| 5 | Update section numbers elsewhere: the contents list (new A.2 Heat Stress, A.3-A.8 renumbered, Appendix B) and the reference in §5.2 "(Zhang et al. 2011; Appendix A.6)", which becomes "Appendix A.7" | Contents list, §5.2 |

No table gets wider: columns are only removed.

## 1. Revised Appendix A

### What changes, table by table

| Table | Columns now | Columns after | Why |
|---|---|---|---|
| A.1 Heat Risk and Heat Stress → A.1 Heat Risk and A.2 Heat Stress | Label, Variable(s), Definition, Units, Baseline, Domain(s) | Label, Variable(s), Definition, Units (both tables) | The tool has separate Heat Risk and Heat Stress domains. Splitting makes Domain redundant; WSDI and Warm Nights (TN90p), which belong to both, are defined once in A.1 and named in a note under A.2. Baseline repeats "Not applicable" in 13 of 20 rows; the reference period is stated once in the introduction instead |
| A.2 Cold Risk → A.3 | Label, Variable(s), Definition, Units, Baseline, Domain(s) | Label, Variable(s), Definition, Units | Baseline as above; Domain is "Cold Risk" in every row and is already the table title |
| A.3 Drought Risk → A.4 | Label, Scale, Definition, Units, Period rollup, Domain(s) | Label, Definition, Units | Scale repeats the number in the label (SPI-3 = 3 months); Period rollup is "Period mean" in every row but the three longest-spell rows, which now say so in their definitions; Domain is the table title |
| A.4 Extreme Rainfall → A.5 | Label, Definition, Units, Baseline, Domain(s) | Label, Definition, Units | Baseline as for A.1; Domain is the table title |
| A.5 Riverine Flood → A.6 | Label, Definition, Units, Role | Label, Definition, Units | Role ("Physical metric", "Severity screening summary") adds little; the definitions say what each is |
| A.6 Additional source metrics → A.7 | Label, Definition, Units, Baseline, Domain(s) | Label, Definition, Units, Used in | Baseline as for A.1; Domain renamed "Used in" because these rows list sectors |
| A.7 Sea Level Rise → A.8 | Label, Definition, Units, Role | Label, Definition, Units | Role is "Physical metric" in every row |

Definitions are rewritten to drop shorthand such as "DOY 90th-pct threshold", "contiguous SPI episodes",
"p95 of baseline wet-day distribution", "MoM", "formed per grid cell before aggregation" and month
numbers in brackets ("[3,4,5]" becomes "from March to May", "[12,1,2]" becomes "from December to
February"). The method
detail stays in Section 5, which the definitions point to where useful. A plain sentence is added only
where the meaning is not obvious from the definition (percentile metrics, wet-bulb, WBGT, rainfall
variability). Labels are the names shown in the tool's Metric list (dev.resilience.org.in, 2026-12-06).

### Appendix A introduction (replaces the current two paragraphs)

> The tables below define each hazard metric shown in the tool, using the names in the tool's Metric list.
> Sections A.1–A.6 cover heat risk, heat stress, cold, drought, rainfall and riverine flood; A.7 covers
> further rainfall metrics used in the Sector-wise domains; A.8 covers sea-level rise. How each metric
> is calculated is described in Section 5.
>
> Variables: tas = daily mean temperature; tasmax = daily maximum (daytime high); tasmin = daily minimum
> (night-time low); hurs = relative humidity; huss = specific humidity; rsds = sunlight reaching the
> ground; sfcWind = wind speed near the ground. MAM = March–May; DJF = December–February.
>
> Reference period: metrics that compare each day or month with what was normal for that time of year
> (percentile, heatwave, SPI and very-wet-day metrics) use [REFERENCE PERIOD, see point 4.1]. All other
> metrics need no reference period. "The 90th percentile for that time of year" means a temperature
> exceeded on only 1 day in 10 at that time of year in the reference period, using a 5-day window.
>
> Direction: for most metrics a higher value means more hazard. For five, a lower value means more
> hazard: Aridity Index (P/PET), Annual Minimum of Daily Minimum Temperature (TNn), Winter Mean
> Temperature (TM; DJF Mean), Winter Min Temperature (DJF Mean) and Winter Minimum Tmin (DJF Min TN).
> Counts of cold days, cold nights and cold spells follow the general rule: more of them means more
> hazard.

The five lower-is-worse metrics are those the tool's metric list marks so (WR-01 in
[web_app_requirements.md](web_app_requirements.md); `rank_higher_is_worse` is False in
`india_resilience_tool/config/metrics_registry.py`). Five further registry metrics marked lower-is-worse
(the three SPI drought index values and two groundwater metrics) are not shown in the tool.

### A.1 Heat Risk

| Label | Variable(s) | Definition | Units |
|---|---|---|---|
| Annual Mean Temperature (TM Mean) | tas | Average daily mean temperature over the year | °C |
| Summer Max Temperature (MAM Mean) | tasmax | Average daytime high from March to May | °C |
| Summer Mean Temperature (TM; MAM Mean) | tas | Average daily mean temperature from March to May | °C |
| Annual Maximum Temperature (TXx) | tasmax | Highest daytime temperature of the year | °C |
| Warmest Night (TNx) | tasmin | Highest night-time low of the year | °C |
| Heatwave Amplitude (peak day) | tasmax | Highest daytime temperature in the year's most intense heatwave: the run of 5 or more days above the 90th percentile for that time of year that is furthest above it | °C |
| Hot Days (TX ≥ 30°C) | tasmax | Days a year with a daytime high of 30 °C or more | days |
| Extreme Heat Days (TX ≥ 35°C) ↗ | tasmax | Days a year with a daytime high of 35 °C or more | days |
| Tropical Nights (TR, TN > 25°C) | tasmin | Nights a year with a low above 25 °C | days |
| Heat Wave Frequency Index (HWFI, #Days) | tas | Days a year inside heatwaves: runs of 5 or more days with daily mean temperature above the 90th percentile for that time of year | days |
| Heat Wave Frequency (tasmax 90p, #Events) | tasmax | Number of heatwaves a year: runs of 5 or more days with a daytime high above the 90th percentile for that time of year | events |
| Warm Spell Duration Index (WSDI) | tasmax | Days a year inside warm spells: runs of 6 or more days with a daytime high above the 90th percentile for that time of year | days |
| Hot Days (TX90p) | tasmax | Share of days with a daytime high above the 90th percentile for that time of year. About 10% in the reference period by definition; it rises as the climate warms | % |
| Warm Nights (TN90p) | tasmin | Share of nights with a low above the 90th percentile for that time of year. About 10% in the reference period by definition; it rises as the climate warms | % |

The ↗ on Extreme Heat Days is the existing figure link, kept once (change 2).

### A.2 Heat Stress (new section, split from the current A.1)

| Label | Variable(s) | Definition | Units |
|---|---|---|---|
| Wet-Bulb Temperature (Annual Mean) | tas, hurs | Average daily wet-bulb temperature over the year (Stull 2011). Wet-bulb temperature combines heat and humidity: the higher it is, the less sweating cools the body | °C |
| Wet-Bulb Temperature (Summer Mean; MAM Mean) | tas, hurs | Average daily wet-bulb temperature from March to May | °C |
| Wet-Bulb Temperature (Annual Max) | tas, hurs | Highest daily wet-bulb temperature of the year, worked out from daily averages; afternoon peaks are higher | °C |
| Heat Stress Days (Twb ≥ 28°C) | tas, hurs | Days a year with a daily wet-bulb temperature of 28 °C or more | days |
| Wet-Bulb Days (Twb ≥ 30°C) | tas, hurs | Days a year with a daily wet-bulb temperature of 30 °C or more | days |
| Tropical Nights (TR, TN > 28°C) | tasmin | Nights a year with a low above 28 °C | days |
| Shaded WBGT (Annual Mean) | tas, tasmax, huss | Average over the year of the daily peak WBGT in the shade (§5.4.2), corrected against the UHE-Daily reference dataset for 1985–2014. WBGT (wet-bulb globe temperature) measures heat stress on the body from heat, humidity, sunlight and wind | °C |
| Shaded WBGT Days (≥ 28°C) | tas, tasmax, huss | Days a year with a daily peak shaded WBGT of 28 °C or more | days |
| Shaded WBGT Days (≥ 30°C) | tas, tasmax, huss | Days a year with a daily peak shaded WBGT of 30 °C or more | days |
| Shaded WBGT Days (≥ 32°C) | tas, tasmax, huss | Days a year with a daily peak shaded WBGT of 32 °C or more | days |
| Outdoor WBGT (Annual Mean) | tas, tasmax, huss, rsds, sfcWind | Average over the year of the daily peak WBGT in the sun: shaded WBGT plus an adjustment for sunlight and wind (§5.4.3) | °C |
| Outdoor WBGT (Annual Maximum) | tas, tasmax, huss, rsds, sfcWind | Highest daily peak WBGT in the sun in the year | °C |
| Outdoor WBGT Days (≥ 28°C) | tas, tasmax, huss, rsds, sfcWind | Days a year with a daily peak outdoor WBGT of 28 °C or more | days |
| Outdoor WBGT Days (≥ 30°C) | tas, tasmax, huss, rsds, sfcWind | Days a year with a daily peak outdoor WBGT of 30 °C or more | days |
| Outdoor WBGT Days (≥ 32°C) | tas, tasmax, huss, rsds, sfcWind | Days a year with a daily peak outdoor WBGT of 32 °C or more | days |

Add below the table: "Heat Stress also includes Warm Spell Duration Index (WSDI) and Warm Nights (TN90p), defined in A.1."

The nine WBGT rows are new: the tool shows them, and §5.4 describes them, but the current appendix has no rows for them.

### A.3 Cold Risk

| Label | Variable(s) | Definition | Units |
|---|---|---|---|
| Winter Mean Temperature (TM; DJF Mean) | tas | Average daily mean temperature from December to February | °C |
| Winter Min Temperature (DJF Mean) | tasmin | Average night-time low from December to February | °C |
| Annual Minimum of Daily Minimum Temperature (TNn) | tasmin | Lowest night-time temperature of the year | °C |
| Winter Minimum Tmin (DJF Min TN) | tasmin | Lowest night-time temperature from December to February | °C |
| Cold Nights (TN <= 10°C) | tasmin | Nights a year with a low of 10 °C or less | days |
| Severe Cold Nights (TN <= 5°C) | tasmin | Nights a year with a low of 5 °C or less | days |
| Cold Days (TX <= 15°C) | tasmax | Days a year with a daytime high of 15 °C or less | days |
| Cool Days (TX10p) | tasmax | Share of days with a daytime high below the 10th percentile for that time of year. About 10% in the reference period by definition; it falls as the climate warms | % |
| Cool Nights (TN10p) | tasmin | Share of nights with a low below the 10th percentile for that time of year. About 10% in the reference period by definition; it falls as the climate warms | % |
| Cold Spell Duration Index (CSDI) | tasmin | Days a year inside cold spells: runs of 6 or more nights with a low below the 10th percentile for that time of year | days |
| Consecutive Cold Nights (TN <= 10°C) | tasmin | Longest run of nights with a low of 10 °C or less in the year | days |

### A.4 Drought Risk

Introduction (replaces the current paragraph):

> SPI (Standardised Precipitation Index) compares rainfall over the previous 3, 6 or 12 months with what
> was normal for that time of year in the reference period. A dry episode is a run of months with SPI below
> −1, which marks moderate drought or worse. How SPI is calculated is described in Section 5.3. Consecutive
> Dry Days is listed in A.7.

| Label | Definition | Units |
|---|---|---|
| Aridity Index (P/PET) | Yearly rainfall divided by yearly potential evaporation (Hargreaves–Samani method, §5.3.2); lower is drier | ratio |
| SPI3: Count of drought events with SPI < -1 | Average number of separate dry episodes a year, judged on 3-month rainfall | events a year |
| SPI6: Count of drought events with SPI < -1 | Average number of separate dry episodes a year, judged on 6-month rainfall | events a year |
| SPI12: Count of drought events with SPI < -1 | Average number of separate dry episodes a year, judged on 12-month rainfall | events a year |
| SPI3: Maximum drought spell length with SPI < -1 | Longest dry episode within a year, taking the longest across the years of the period; judged on 3-month rainfall | months |
| SPI6: Maximum drought spell length with SPI < -1 | As above, judged on 6-month rainfall | months |
| SPI12: Maximum drought spell length with SPI < -1 | As above, judged on 12-month rainfall | months |

### A.5 Extreme Rainfall | Flash Flood Risk

Introduction: keep "All metrics are computed from daily rainfall (pr), following ETCCDI definitions (Zhang
et al. 2011)."

| Label | Definition | Units |
|---|---|---|
| Maximum 1-day Precipitation (Rx1day) | Rain on the wettest day of the year | mm |
| Maximum 5-day Precipitation (Rx5day) ↗ | Rain over the wettest five consecutive days of the year | mm |
| Very Heavy Precipitation Days (R20mm) | Days a year with 20 mm of rain or more | days |
| Very Wet Day Precipitation (R95p) | Rain in a year that falls on very wet days: days wetter than 95% of rainy days in the reference period (a rainy day has 1 mm or more) | mm |
| Very Wet Day Contribution (R95pTOT) | Share of the year's rain that falls on very wet days | % |
| Consecutive Wet Days (CWD) | Longest run of days with 1 mm of rain or more in the year | days |

### A.6 Riverine Flood

Introduction (replaces the current paragraph):

> Source: CEMS-GloFAS Global River Flood Hazard Maps, version 2.1. The layers show a 100-year river flood,
> which has a 1-in-100 chance of happening in any year. They describe the present day only; there are no
> future scenarios.

| Label | Definition | Units |
|---|---|---|
| Flood severity index | A 1-to-5 class combining flood depth and extent. Block: IRT depth-by-extent matrix. District: average of its blocks' classes, weighted by flooded area, so it may be fractional | class 1–5 |
| RP-100 Flood Depth | Block: depth of water in the more deeply flooded parts (95th percentile of flooded-cell depths). District: average of its blocks' depths, weighted by flooded area | m |
| RP-100 Flood Extent | Share of the area under water in a 100-year flood | fraction of area |

### A.7 Additional metrics used in sector domains

Title changes from "Additional source metrics". Introduction (replaces the current sentence):

> These metrics appear in the Sector-wise domains (Consecutive Dry Days also in Drought Risk). All are
> computed from daily rainfall.

| Label | Definition | Units | Used in |
|---|---|---|---|
| Consecutive Dry Days (CDD) | Longest run of days with less than 1 mm of rain in the year (Climdex CDD) | days | Drought Risk; Industrial, Investment / Financial, Asset (Thermal Power Plants), Asset (Hydropower Plants), Life & Livelihood Loss |
| Extremely Wet Day Precipitation (R99p) | Rain in a year that falls on extremely wet days: days wetter than 99% of rainy days in the reference period | mm | Investment / Financial |
| SPI3: Count of months with SPI < -1 (moderate drought) | Months a year when 3-month rainfall is well below normal (SPI below −1), averaged over the period. It shows how long dry conditions last, where the counts in A.4 show how often they start | months | Asset (Thermal Power Plants) |
| Very Wet Day Precipitation Interannual Variability (R95p CV) | How much the yearly rain on very wet days (R95p) varies across the years of the selected period: standard deviation divided by mean. Higher values mean heavy rainfall is less predictable | ratio | Asset (Hydropower Plants) |

### A.8 Sea Level Rise

Introduction (replaces the current paragraph):

> Source: IPCC AR6 regional projections (medium confidence, median estimate). Changes are relative to the
> 1995–2014 average, for SSP2-4.5 and SSP5-8.5 in the years 2030, 2050 and 2070. Areas without a coastline
> have no value.

| Label | Definition | Units |
|---|---|---|
| Relative Sea-Level Change | Projected change in sea level at the coastline points linked to the district or block, relative to 1995–2014 [mean or median of the points, see point 4.3] | mm |

## 2. Figure mark on Extreme Heat Days

In A.1, the label "Extreme heat days (TX ≥ 35°C)" shows the figure link "↗" twice. Keep one. The mark on
"Max 5-day precipitation (Rx5day)" (A.5 after renumbering) is correct as is.

## 3. New Appendix B: Sector thresholds

Place after A.8 and before References, and add it to the contents list. The sector pop-ups in the tool end
with "Thresholds are guide values; see Read the Docs for how they were set", so this section is the target
of that line.

**Text to add:**

> ## Appendix B: Sector thresholds
>
> The Sector-wise domains in the tool show, for each metric, a guide range from where harm to that sector
> starts to where it becomes severe. The ranges come from India Meteorological Department (IMD)
> categories where they exist, and otherwise are IRT estimates based on the studies named. They are guide
> values for screening, not design standards. A metric may have different ranges in different sectors,
> because the harm differs: crops suffer from heat at lower temperatures than buildings and machinery.
> Some metrics have no threshold.

| Sector | Metric | Guide range | Basis |
|---|---|---|---|
| Agricultural | Annual Maximum Temperature (TXx) | 35–45 °C | IRT estimate: heat damage to rice and wheat at flowering from about 35 °C; IMD's severe heatwave level of 45 °C |
| Agricultural | Extreme Heat Days (TX ≥ 35°C) | 15–60 days | IRT estimate: from about two weeks of damaging heat in the flowering window to a two-month damaging season |
| Agricultural | Warm Spell Duration Index (WSDI) | 6–18 days a year | IRT estimate, based on heatwave-duration studies |
| Agricultural | SPI3: Count of drought events with SPI < -1 | No threshold | — |
| Agricultural | SPI3: Maximum drought spell length with SPI < -1 | 3–12 months | IRT estimate: from one 3-month drought window to a year-long drought |
| Agricultural | Maximum 5-day Precipitation (Rx5day) | 250–500 mm | IRT estimate: five IMD "heavy rain" days (64.5 mm or more each) total about 320 mm; 500 mm matches major Indian flood events |
| Agricultural | Cold Nights (TN <= 10°C) | 10–30 nights | IRT estimate for chilling injury to tropical crops, set for peninsular India |
| Health | Annual Maximum Temperature (TXx) | 40–45 °C | IMD heatwave levels for the plains |
| Health | Warm Spell Duration Index (WSDI) | 6–18 days a year | IRT estimate, based on heatwave-duration and mortality studies |
| Health | Warmest Night (TNx) | 28–32 °C | IRT estimate, based on Indian studies of hot nights and mortality |
| Health | Maximum 1-day Precipitation (Rx1day) | 115.6–204.5 mm | IMD daily rainfall categories: "very heavy" from 115.6 mm, "extremely heavy" from 204.5 mm |
| Health | Consecutive Wet Days (CWD) | 7–15 days | IRT estimate for prolonged waterlogging and disease-carrier breeding |
| Industrial | Maximum 1-day Precipitation (Rx1day) | 115.6–204.5 mm | IMD daily rainfall categories |
| Industrial | Maximum 5-day Precipitation (Rx5day) | 250–500 mm | IRT estimate (as for Agricultural) |
| Industrial | Consecutive Dry Days (CDD) | 30–90 days | IRT estimate, anchored on IMD's agricultural drought definition (four drought weeks) |
| Industrial | Annual Maximum Temperature (TXx) | 40–45 °C | IMD heatwave levels for the plains |
| Investment / Financial | Maximum 1-day Precipitation (Rx1day) | 115.6–204.5 mm | IMD daily rainfall categories |
| Investment / Financial | Maximum 5-day Precipitation (Rx5day) | 250–500 mm | IRT estimate (as for Agricultural) |
| Investment / Financial | Extremely Wet Day Precipitation (R99p) | No threshold | — |
| Investment / Financial | Consecutive Dry Days (CDD) | 30–90 days | IRT estimate (as for Industrial) |
| Investment / Financial | Heat Wave Frequency Index (HWFI, #Days) | 5–15 days a year | IRT estimate for persistent heat affecting labour and power demand |
| Infrastructure | Maximum 1-day Precipitation (Rx1day) | 115.6–204.5 mm | IMD daily rainfall categories |
| Infrastructure | Maximum 5-day Precipitation (Rx5day) | 250–500 mm | IRT estimate (as for Agricultural) |
| Infrastructure | Annual Maximum Temperature (TXx) | 40–45 °C | IMD heatwave levels for the plains |
| Asset (Thermal Power Plants) | Consecutive Dry Days (CDD) | 30–90 days | IRT estimate (as for Industrial) |
| Asset (Thermal Power Plants) | Annual Maximum Temperature (TXx) | 40–45 °C | IMD heatwave levels for the plains |
| Asset (Thermal Power Plants) | SPI3: Count of months with SPI < -1 (moderate drought) | No threshold | — |
| Asset (Hydropower Plants) | Maximum 5-day Precipitation (Rx5day) | 250–500 mm | IRT estimate (as for Agricultural) |
| Asset (Hydropower Plants) | Consecutive Dry Days (CDD) | 30–90 days | IRT estimate (as for Industrial) |
| Asset (Hydropower Plants) | Very Wet Day Precipitation Interannual Variability (R95p CV) | No threshold | — |
| Life & Livelihood Loss | Maximum 1-day Precipitation (Rx1day) | 115.6–204.5 mm | IMD daily rainfall categories |
| Life & Livelihood Loss | Maximum 5-day Precipitation (Rx5day) | 250–500 mm | IRT estimate (as for Agricultural) |
| Life & Livelihood Loss | Consecutive Dry Days (CDD) | 60–120 days | IRT estimate: dry spells long enough to destroy farm incomes, anchored on IMD drought weeks |
| Life & Livelihood Loss | Warm Spell Duration Index (WSDI) | 6–18 days a year | IRT estimate, based on IMD's heatwave definition and mortality studies |

The ranges match the pop-up text in [web_app_requirements.md](web_app_requirements.md), Appendix A, and the
per-sector reasoning in `docs/lens_scoring_methodology.md` §6-§13.

## 4. Points to resolve before publishing

1. **Reference period.** The current appendix gives 1990–2010 as the baseline for every percentile,
   heatwave, SPI and very-wet-day metric. The IRT metric registry
   (`india_resilience_tool/config/metrics_registry.py`) configures **1981–2010** for 13 of them: Hot Days
   (TX90p), Warm Nights (TN90p), WSDI, Heatwave Amplitude, both heatwave frequency metrics, the three SPI
   families (count, longest spell, months below −1) and R95p, R95pTOT and R99p. The cold-side metrics
   (TX10p, TN10p, CSDI) use 1990–2010. The heat calculation reads the baseline from the registry
   (`india_resilience_tool/compute/heat_risk_gridfirst.py`, line 559), so the published values very likely
   use 1981–2010 for those metrics. Confirm from the published run, then fill the "Reference period"
   sentence in the Appendix A introduction (one period, or the two periods with the metrics each covers).
2. **Flood severity index (A.6).** The tool's Riverine Flood list offers RP-100 Flood Extent and RP-100
   Flood Depth only. Either keep the row with "(not shown in the tool)" or remove it.
3. **Sea level (A.8).** The current appendix lists a mean and a median of the coastline points; the tool
   shows one metric, "Relative Sea-Level Change". Confirm which the tool shows and complete the definition.
