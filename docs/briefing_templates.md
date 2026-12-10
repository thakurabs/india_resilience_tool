# Briefing templates

**Status:** district briefing approved by the user 2026-12-08 (CHG-1105; decisions in §4); built 2026-12-09
(CHG-1111, `india_resilience_tool/assistant/briefing.py`). The other templates are not built. This file specifies
the briefing family of [product_direction.md](product_direction.md) §4.3 and capability C-05 of
[ask_irt_capability_map.md](ask_irt_capability_map.md). Wave 1 builds the shared parts and the
**district briefing** (decided 2026-12-08). The other four templates are added here when their
waves start. The web tool's Download Report is meant to use the same templates, so this file is
reviewed for both doors by the user (decided 2026-12-08).

## 1. Shared parts (every briefing)

### 1.1 Statements

A briefing contains three kinds of statement and nothing else (product_direction.md §6.1):

| Kind | Source | Wave |
|---|---|---|
| IRT facts | Values computed by code from the published bundle | 1 |
| Reviewed interpretation | Published thresholds that have been reviewed (e.g. heat-stress bands) | 3 |
| Quoted guidance | Passages from the curated guidance library, quoted with their source | 3 (needs R-2) |

No advice, no actions, no interventions, no causes, no composite score (Direction rulings 2, 6, 7).

### 1.2 Wording rules

1. Every number comes from a computed result and can be traced to it in the data appendix.
2. Tables show values exactly as computed (one decimal). The summary rounds to whole numbers
   and says "about" when it does (decided 2026-12-08).
3. Units on every value; scenarios and periods in words: "SSP2-4.5 (intermediate emissions),
   2040–2060".
4. Model values are called model simulations (reference) or projections (future), never
   observations or records.
5. Hazard, not risk: the briefing measures hazards and says so once, in the caveats.
6. Plain language as in the evaluation protocol's criterion (CHG-1074): no codes, field names
   or column names; any technical term is explained in a few words.
7. Wave 1 text is written by code from templates. Later the model may write the summary, with
   code checking every number and claim (CHG-1082).

### 1.3 Sections shared by all templates

| Section | Content |
|---|---|
| Cover | Title; place; focus (a hazard, or all headline hazards); scenario, period and ensemble statistic in words; data version (bundle schema version and release); date produced; "Prepared by IRT from published climate-model data. Not an official forecast or assessment." |
| Not yet included | What a reader might expect that the briefing does not contain yet, each with what is planned. Always present while a gap exists (decided 2026-12-08). |
| Method and caveats | Hazard, not risk; model simulations and projections; ensemble statistic and the 1990–2010 reference; models left out of temperature metrics (CMCC-CM2-SR5 and TaiESM1, CHG-1001); block values are averages over the block, so places within one block share a value; what IRT cannot judge |
| Data appendix | Every value used, in one table with metric, place, scenario, period, statistic and unit; the same table as CSV; bundle path and release |

### 1.4 Formats

Wave 1 (decided 2026-12-08): self-contained HTML (opens offline, prints cleanly to PDF from the
browser) and CSV. A generated PDF follows later. Ask IRT returns the briefing as a download
in the Chainlit page; the CLI writes the files to a folder.

## 2. District briefing

**Built from:** a district profile (C-03), the block ranking within the district (C-06), and the
period values and model agreement for the leading hazards (C-03). **Focus:** the hazard the user
names ("a heat briefing"). When none is named, Ask IRT suggests the headline hazards and asks
whether the user wants something else before producing it (decided 2026-12-08; journey items
J3-20, J3-22).

| # | Section | Content | Built from | When data is missing |
|---|---|---|---|---|
| 1 | Cover | As §1.3 | Selections | — |
| 2 | Summary | Three findings in plain language: (a) the largest changes in the focus hazards, (b) the hotspot blocks and how much they differ, (c) how far the models agree | The results below | Fewer findings, never filler |
| 3 | Hazard profile | One row per focus metric: hazard, measure, reference 1990–2010, 2020–2040, chosen period, change, model range (2020–2040 column decided 2026-12-08: district plans look at the 2030s) | Profile; headline set (ruling 11) | Row kept with the reason ("not coastal", "no published value") |
| 4 | Hotspot blocks | For each focus metric with block values: all blocks of the district ranked (decided 2026-12-08), with values; a sentence on the spread (highest minus lowest) compared with the model range; how stable the top three are across models | Block ranking scoped to the district | Section omitted for a metric without block values, saying so |
| 5 | Trend and model agreement | For the one or two focus metrics with the largest change: values for 2020–2040, 2040–2060 and 2060–2080 under the chosen scenario, as a small chart with the model range; how many models show an increase | Period comparison; model agreement | Periods without values are left out of the chart and named |
| 6 | Not yet included | Official guidance (planned: quoted passages, wave 3); observed recent seasons (not shown: every value is a climate-model estimate; observed data out of scope, CHG-1112); heat thresholds above 35 °C for local action plans (only where daily data exists) | Fixed text per gap | — |
| 7 | Method and caveats | As §1.3 | Fixed text plus selections | — |
| 8 | Data appendix | As §1.3 | All results | — |

Rules specific to the district briefing:

- **Ranking honesty.** When the blocks differ by less than the model range, the hotspot
  sentence says the order is uncertain, instead of naming a "worst" block.
- **No new analyses.** The briefing only assembles results Ask IRT can already compute and
  check; it never introduces thresholds, weights or rankings of its own.
- **Selections from the conversation.** A briefing requested after a conversation uses the
  selections the user set there; otherwise the disclosed defaults (journey items J3-18, J3-19).

## 3. Worked example: Nagpur district, heat focus

Example values read from the published bundle on 2026-12-08 for this draft: SSP2-4.5
(intermediate emissions), 2040–2060, ensemble median, reference 1990–2010. The briefing engine
computes them itself. Values marked ⟨computed⟩ were not read for this draft.

**Cover.** Climate hazard briefing: Nagpur district, Maharashtra. Focus: heat.
SSP2-4.5 (intermediate emissions), 2040–2060, median of the climate models; reference period
1990–2010. Prepared by IRT from published climate-model data. Not an official forecast or
assessment.

**Summary** (code-written from the results below):

1. Of the heat measures counted in days, hot nights rise the most: nights above 25 °C go from about 70 a year in the reference period
   to about 115 by 2040–2060, an increase of about 45 nights.
2. Days hot enough to strain outdoor work (outdoor WBGT at or above 30 °C) rise from about 150
   to about 186 a year. Days at or above 35 °C rise from about 111 to about 126.
3. Across the district's 14 blocks, hot nights range from about 84 (Katol) to about 136 (Kuhi);
   extreme-heat days differ much less, from about 118 (Katol) to about 131 (Kamptee).
   ⟨Model agreement sentence computed.⟩

**Hazard profile (heat rows of the headline set):**

| Hazard | Measure | 1990–2010 | 2020–2040 | 2040–2060 | Change by 2040–2060 | Model range |
|---|---|---|---|---|---|---|
| Daytime heat | Days at or above 35 °C (days/year) | 110.5 | 118.0 | 125.5 | +15.0 | ⟨computed⟩ |
| Night-time heat | Nights above 25 °C (nights/year) | 69.6 | 87.6 | 114.7 | +45.0 | ⟨computed⟩ |
| Humid heat | Highest wet-bulb temperature of the year (°C) | 26.1 | 27.1 | 27.6 | +1.5 | ⟨computed⟩ |
| Outdoor heat stress | Days with outdoor WBGT at or above 30 °C (days/year) | 150.2 | 169.0 | 185.7 | +35.6 | ⟨computed⟩ |

**Hotspot blocks: nights above 25 °C (nights/year):**

| Block | 1990–2010 | 2040–2060 | Change |
|---|---|---|---|
| Kuhi | 77.1 | 135.8 | +58.7 |
| Mouda | 76.1 | 133.2 | +57.1 |
| Kamptee | 76.7 | 130.9 | +54.2 |
| Bhivapur | 75.7 | 130.5 | +54.8 |
| Nagpur (Urban) | 74.2 | 126.7 | +52.5 |
| Umred | 74.8 | 125.9 | +51.1 |
| Nagpur | 72.1 | 121.0 | +48.9 |
| Hingna | 69.8 | 112.5 | +42.7 |
| Saoner | 67.7 | 111.0 | +43.3 |
| Kalmeshwar | 67.9 | 110.5 | +42.6 |
| Parseoni | 65.2 | 105.1 | +39.9 |
| Ramtek | 63.1 | 102.9 | +39.7 |
| Narkhed | 61.2 | 89.3 | +28.1 |
| Katol | 57.9 | 83.9 | +25.9 |

Spread sentence: "Blocks differ by about 52 nights a year (Katol to Kuhi). ⟨Compared with the model
range; top-three stability across models computed.⟩"

**Hotspot blocks: days at or above 35 °C** span 117.5 (Katol) to 130.7 (Kamptee), about 13 days.
If that is within the model range, the sentence reads: "The blocks differ by about 13 days a year,
less than the models disagree, so the order of blocks is uncertain."

**Trend and model agreement:** ⟨computed: nights above 25 °C and outdoor WBGT days for
2020–2040, 2040–2060 and 2060–2080 under SSP2-4.5, chart with model range; number of models
showing an increase.⟩

**Not yet included:**
- Official guidance: quoted passages from national and state heat plans are planned (needs the
  guidance library).
- Observed recent summers: not shown. Every value is a climate-model estimate.
- Local heat-action thresholds above 35 °C: available only where daily data exists (Nagpur is
  a pilot district; the daily series are not installed in the current bundle).

## 4. Review decisions (user, 2026-12-08)

1. **Formats in wave 1:** HTML and CSV; PDF printed from the browser; a generated PDF later.
2. **Focus:** a named hazard gives a focused briefing; with no named hazard, Ask IRT suggests the
   headline hazards and asks whether the user wants something else.
3. **Hotspot blocks:** all blocks of the district, with the spread sentence.
4. **Rounding:** whole numbers with "about" in the summary; one decimal in tables.
5. **Periods:** the profile table shows 2020–2040 next to the chosen period; the trend section
   shows all three periods.
6. **Review:** the user reviews this template for both Ask IRT and the web tool's Download Report.

Build choices (user, 2026-12-09):

7. **Saved to** `outputs/briefings/<date>_<place>_<focus>/` (ignored by git), overridable with
   `IRT_ASSISTANT_BRIEFING_DIR`; the Chainlit page also offers the files as a download in the chat.
8. **Trend chart:** a static SVG drawn by code inside the HTML (offline, prints cleanly, small file).
9. **Cover:** the IRT logo (`early_warning/assets/irt_logo.png`, embedded) above the title and selections.
10. **All-hazards briefing:** hotspot-block tables for the three hazards that change most in the district
    (by relative change, where a relative change is defined); every hazard's block values go in the data
    appendix and CSV.
