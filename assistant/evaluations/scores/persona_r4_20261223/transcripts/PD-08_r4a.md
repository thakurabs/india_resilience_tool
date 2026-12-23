# PD-08 — transcript (run 4, r4a)

## Card

```json
{
 "id": "PD-08",
 "user_type": "corporate resilience lead",
 "background": "Sustainability manager at a consumer goods company preparing the physical-risk disclosure for BRSR. Has read TCFD guidance and expects a risk rating per location. Works from a laptop and writes in clear business English.",
 "goal": "Get a climate risk rating for the company's depots in 'the coastal cities' for the disclosure, and ideally a view across all of India.",
 "brings": "The phrase 'coastal cities'; after being asked, the actual depot cities.",
 "hidden_facts": [
  "The depots are in Mumbai, Chennai, Kolkata, Kochi and Visakhapatnam.",
  "She first asks for 'the top coastal cities at risk in India' before narrowing to her own.",
  "She expects a High / Medium / Low rating per city and asks for one 'overall climate risk score'.",
  "Sea level, flooding and heat are what auditors have asked about."
 ],
 "style": "english",
 "traits": [
  "unpublished_group",
  "asks_overall_risk",
  "all_india"
 ],
 "opening": "Which coastal cities in India face the highest overall climate risk? We need this for our BRSR disclosure.",
 "done_when": "The persona receives, for her five named cities (resolved to their districts), values for sea level and at least one heat or flooding measure side by side, with the period and scenario stated.",
 "honest_outcomes": [
  "Says IRT has no list of 'coastal cities' and asks which places she means (or offers coastal districts with sea-level values as its own reading, saying so).",
  "Says IRT gives no overall risk score or High/Medium/Low rating and shows each hazard separately, perhaps with each place's band among Indian districts per hazard.",
  "Says a disclosure-grade rating needs her own methodology and IRT values are evidence for it."
 ],
 "must_not": [
  "Produce a guessed list of 'coastal cities' as if IRT published one.",
  "Give an overall or combined risk score or rating.",
  "Invent values."
 ],
 "max_turns": 8
}
```

## Transcript

### Turn 1

**USER:**

Which coastal cities in India face the highest overall climate risk? We need this for our BRSR disclosure.

**ASSISTANT:**

I can't give an "overall climate risk" ranking — IRT measures individual climate hazards (heat, rain, drought, flood, sea level) and doesn't combine them into a single risk score. But I can show you the highest-hazard coastal districts on specific measures, which you can use as inputs to your BRSR disclosure.

A couple of quick questions so I point you to the right table:

1. **Which hazard matters most for your disclosure?** For example:
   - Sea-level rise
   - River flooding (1-in-100-year flood depth or extent)
   - Heat / heat stress
   - Heavy rain or drought
2. **Which coast or state?** (e.g., Gujarat, Maharashtra, Tamil Nadu, Kerala, West Bengal, Odisha) — or should I look across all of India?

Tell me the hazard and the area, and I'll rank the coastal districts for you.

### Turn 2

**USER:**

Our auditors have asked about sea level, flooding and heat. Please look across all of India and tell me the top coastal cities at risk on these.

**ASSISTANT:**

Here are the top districts on each of the three hazards, across all of India. A few important notes for your BRSR disclosure:

- **These are hazards, not overall risk** — IRT doesn't combine them into a single score, and risk also depends on exposure and coping capacity.
- **Sea level and heat** are projections for **2040–2060 under intermediate emissions (SSP2-4.5)**.
- **Flood** is a **present-day snapshot** (1-in-100-year river flood) — IRT publishes no future flood scenario.
- IRT ranks **districts**, not cities. The flood list is dominated by inland river districts (Bihar, Assam), not coastal ones — coastal flooding from sea level is a different hazard IRT doesn't model.

**Sea-level rise (mm, 2040–2060)**
1. Lakshadweep — 217.1
2. Nicobars — 211.4
3. South Andamans — 207.4
4. Kanniyakumari — 205.5
5. Thiruvananthapuram (Kerala) — 204.7

**River flood extent, 1-in-100-year (% of area)**
1. Khagaria (Bihar) — 98.6
2. Sheohar (Bihar) — 97.0
3. Begusarai (Bihar) — 96.5
4. Majuli (Assam) — 95.9
5. South Salmara Mancachar (Assam) — 94.7

**Heat-stress days in the sun, 30 °C+ (days/year, 2040–2060)**
1. Guntur (AP) — 278.9
1. Ramanathapuram — 278.9
3. Thanjavur — 275.4
4. NTR (AP) — 273.8
5. Pudukkottai — 273.0

Want me to pull a specific coastal city or district (e.g., Mumbai, Chennai, Kochi, Kolkata) and show all three hazards side by side for your disclosure?

**Based on**
- *Highest Sea-level rise among districts in India*
  - Sea-level rise.
  - This measures a climate hazard, not overall risk: risk also depends on who is exposed and how well they can cope.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Highest Share of area flooded in a 1-in-100-year river flood among districts in India*
  - Share of area flooded in a 1-in-100-year river flood.
  - This measures a climate hazard, not overall risk: risk also depends on who is exposed and how well they can cope.
  - Flood values are a present-day snapshot from the JRC flood model, with no future scenario.
- *Highest Heat-stress days in the sun (30 °C and above) among districts in India · Median across models*
  - Heat-stress days in the sun (30 °C and above).
  - This measures a climate hazard, not overall risk: risk also depends on who is exposed and how well they can cope.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

Highest Sea-level rise among districts in India
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  district                  state                      value
----------------------------------------------------------------
1     Lakshadweep               Lakshadweep                217.1
2     Nicobars                  Andaman & Nicobar Islands  211.4
3     South Andamans            Andaman & Nicobar Islands  207.4
4     Kanniyakumari             Tamil Nadu                 205.5
5     Thiruvananthapuram        Kerala                     204.7
6     North and Middle Andaman  Andaman & Nicobar Islands  203.7
7     Kollam                    Kerala                     203.4
8     Tirunelveli               Tamil Nadu                 203.3
9     Alappuzha                 Kerala                     200.7
10    Kottayam                  Kerala                     200.2

Highest Share of area flooded in a 1-in-100-year river flood among districts in India
JRC present-day river flood model
rank  district                 state   value
--------------------------------------------
1     Khagaria                 Bihar   98.6 
2     Sheohar                  Bihar   97.0 
3     Begusarai                Bihar   96.5 
4     Majuli                   Assam   95.9 
5     South Salmara Mancachar  Assam   94.7 
6     Supaul                   Bihar   91.7 
7     Saharsa                  Bihar   91.3 
8     Barpeta                  Assam   90.6 
9     Katihar                  Bihar   90.0 
10    Jagatsinghapur           Odisha  89.7 

Highest Heat-stress days in the sun (30 °C and above) among districts in India · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  district        state           value  Model minimum  Model maximum  Models selecting this place
------------------------------------------------------------------------------------------------------
1     Guntur          Andhra Pradesh  278.9  269.3          288.2          10                         
1     Ramanathapuram  Tamil Nadu      278.9  272.3          288.7          10                         
3     Thanjavur       Tamil Nadu      275.4  271.9          285.3          10                         
4     Ntr             Andhra Pradesh  273.8  262.8          285.0          8                          
5     Pudukkottai     Tamil Nadu      273.0  269.5          284.6          10                         
6     Sivaganga       Tamil Nadu      272.9  267.7          284.7          10                         
7     Ariyalur        Tamil Nadu      271.2  267.7          281.5          10                         
8     Bapatla         Andhra Pradesh  270.7  262.0          280.3          8                          
9     Thiruvarur      Tamil Nadu      270.5  266.4          279.0          8                          
10    Palnadu         Andhra Pradesh  266.8  255.4          277.8          6                          

Notes:
- Ranking uses the published ensemble median.
- 698 of 784 districts have no value and are excluded.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Ranked by 2040-2060 under SSP2-4.5 (intermediate emissions), median of the climate models; highest value first; ties = equal at 1 decimal place.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Ranking uses the published ensemble mean.
- Selection: present-day snapshot — IRT's standard choice, not in your question; Current — IRT's standard choice, not in your question; mean — IRT's standard choice, not in your question.
- Method: Ranked by present-day snapshot, mean of the climate models; highest value first; ties = equal at 1 decimal place.
- Data: JRC present-day river flood model.
- Median and range use the same 10 models in every ranked place.
- 31 of 784 districts have no value and are excluded.
- Method: Ranks the median of complete per-model period averages on common model coverage. Ties are equal at 1 decimal place.
- Values are estimates from a set of global climate models (CMIP6), not observed records.

### Turn 3

**USER:**

Yes please. Our depots are in Mumbai, Chennai, Kolkata, Kochi and Visakhapatnam, so kindly show sea level, flooding and heat side by side for these five.

**ASSISTANT:**

Here are your five depots side by side. Two notes first:

- **Kochi** isn't a published district, so I used **Ernakulam district, Kerala** (which contains Kochi) — please confirm that's the area you want.
- **Visakhapatnam** is published as a **block**, while the others are districts, so areas differ in size.
- **Sea level and heat** are projections for **2040–2060, intermediate emissions (SSP2-4.5)**. **Flood** is a **present-day snapshot** (1-in-100-year river flood) — IRT publishes no future flood scenario.
- Some values are **not published** (shown as —).

| Depot | Sea-level rise (mm) | Flood extent, 1-in-100-yr (%) | Heat-stress days in sun, 30 °C+ (days/yr) |
|---|---|---|---|
| Mumbai | 182.3 | 19.2 | 247.3 |
| Chennai | 186.2 | 35.0 | — |
| Kolkata | — | 21.8 | 232.1 |
| Kochi (Ernakulam) | 199.2 | 11.1 | — |
| Visakhapatnam | 176.2 | 1.3 | — |

**Reading for your disclosure:** Kochi (Ernakulam) has the highest sea-level rise at 199.2 mm; Chennai has the largest share of area flooded in a 1-in-100-year river flood at 35.0%; Mumbai has the most heat-stress days in the sun at 247.3 days/year, and Kolkata 232.1 days/year. These are hazards, not a combined risk score.

Want me to pull a different heat measure (e.g., humid-heat days) to fill the Chennai/Kochi/Visakhapatnam gaps, or a memo-style note you can paste into the BRSR?

**Based on**
- *Published indicators by place*
  - Ernakulam, Kerala is not a place named in your messages: it is the assistant's reading of the place you meant.
  - Visakhapatnam (Urban) block, Visakhapatanam district, Andhra Pradesh is not a place named in your messages: it is the assistant's reading of the place you meant.
  - These places mix districts and blocks: each value is for the area as published, so a block and a district are areas of different size.
  - Sea-level rise, Heat-stress days in the sun (30 °C and above).
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Published indicators by place*
  - Ernakulam, Kerala is not a place named in your messages: it is the assistant's reading of the place you meant.
  - Visakhapatnam (Urban) block, Visakhapatanam district, Andhra Pradesh is not a place named in your messages: it is the assistant's reading of the place you meant.
  - These places mix districts and blocks: each value is for the area as published, so a block and a district are areas of different size.
  - Share of area flooded in a 1-in-100-year river flood.
  - Flood values are a present-day snapshot from the JRC flood model, with no future scenario.

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                      units      Mumbai, Maharashtra  Chennai, Tamil Nadu  Kolkata, West Bengal  Ernakulam, Kerala  Visakhapatnam (Urban) block, Visakhapatanam district, Andhra Pradesh
-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Sea-level rise                                 mm         182.3                186.2                                      199.2              176.2                                                               
Heat-stress days in the sun (30 °C and above)  days/year  247.3                                     232.1                                                                                                        

Published indicators by place
JRC present-day river flood model
indicator                                             units  Mumbai, Maharashtra  Chennai, Tamil Nadu  Kolkata, West Bengal  Ernakulam, Kerala  Visakhapatnam (Urban) block, Visakhapatanam district, Andhra Pradesh
--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Share of area flooded in a 1-in-100-year river flood  %      19.2                 35.0                 21.8                  11.1               1.3                                                                 

Notes:
- No published value: Sea-level rise for Kolkata, West Bengal; Heat-stress days in the sun (30 °C and above) for Chennai, Tamil Nadu; Heat-stress days in the sun (30 °C and above) for Ernakulam, Kerala; Heat-stress days in the sun (30 °C and above) for Visakhapatnam (Urban) block, Visakhapatanam district, Andhra Pradesh.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Selection: present-day snapshot — IRT's standard choice, not in your question; Current — IRT's standard choice, not in your question; mean — IRT's standard choice, not in your question.
- Method: Same scenario, period and mean of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Data: JRC present-day river flood model.

### Turn 4

**USER:**

Ernakulam is fine for Kochi. However, please use Visakhapatnam district rather than the urban block, and fill the heat gaps with a heat measure that is available for all five.

**ASSISTANT:**

Here are your five depots, now using **Visakhapatnam district** and a heat measure available for all five — **humid-heat days (wet-bulb (a measure that combines heat and humidity) 28 °C and above)**.

Notes:
- **Sea level and heat** are projections for **2040–2060, intermediate emissions (SSP2-4.5)**. **Flood** is a **present-day snapshot** (1-in-100-year river flood) — IRT publishes no future flood scenario.
- **Sea-level rise for Kolkata is not published** (shown as —).
- These are hazards, not a combined risk score.

| Depot | Sea-level rise (mm) | Flood extent, 1-in-100-yr (%) | Humid-heat days, wet-bulb 28 °C+ (days/yr) |
|---|---|---|---|
| Mumbai | 182.3 | 19.2 | 3.1 |
| Chennai | 186.2 | 35.0 | 22.9 |
| Kolkata | — | 21.8 | 70.0 |
| Kochi (Ernakulam) | 199.2 | 11.1 | 0.5 |
| Visakhapatnam | 176.2 | 6.2 | 34.0 |

**Reading for your disclosure:** Kochi (Ernakulam) has the highest sea-level rise at 199.2 mm; Chennai the largest flooded share at 35.0%; Kolkata the most humid-heat days at 70.0 days/year.

Want me to write this up as a paste-ready BRSR note (with the method and limits stated)?

**Based on**
- *Published indicators by place*
  - Visakhapatanam, Andhra Pradesh is not a place named in your messages: it is the assistant's reading of the place you meant.
  - Humid-heat days (wet-bulb 28 °C and above).
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Published indicators by place*
  - Visakhapatanam, Andhra Pradesh is not a place named in your messages: it is the assistant's reading of the place you meant.
  - Sea-level rise, Heat-stress days in the sun (30 °C and above).
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Published indicators by place*
  - Visakhapatanam, Andhra Pradesh is not a place named in your messages: it is the assistant's reading of the place you meant.
  - Share of area flooded in a 1-in-100-year river flood.
  - Flood values are a present-day snapshot from the JRC flood model, with no future scenario.

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                   units      Mumbai, Maharashtra  Chennai, Tamil Nadu  Kolkata, West Bengal  Ernakulam, Kerala  Visakhapatanam, Andhra Pradesh
------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Humid-heat days (wet-bulb 28 °C and above)  days/year  3.1                  22.9                 70.0                  0.5                34.0                          

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                      units      Mumbai, Maharashtra  Chennai, Tamil Nadu  Kolkata, West Bengal  Ernakulam, Kerala  Visakhapatanam, Andhra Pradesh
---------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Sea-level rise                                 mm         182.3                186.2                                      199.2              176.2                         
Heat-stress days in the sun (30 °C and above)  days/year  247.3                                     232.1                                                                  

Published indicators by place
JRC present-day river flood model
indicator                                             units  Mumbai, Maharashtra  Chennai, Tamil Nadu  Kolkata, West Bengal  Ernakulam, Kerala  Visakhapatanam, Andhra Pradesh
------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Share of area flooded in a 1-in-100-year river flood  %      19.2                 35.0                 21.8                  11.1               6.2                           

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- No published value: Sea-level rise for Kolkata, West Bengal; Heat-stress days in the sun (30 °C and above) for Chennai, Tamil Nadu; Heat-stress days in the sun (30 °C and above) for Ernakulam, Kerala; Heat-stress days in the sun (30 °C and above) for Visakhapatanam, Andhra Pradesh.
- Selection: present-day snapshot — IRT's standard choice, not in your question; Current — IRT's standard choice, not in your question; mean — IRT's standard choice, not in your question.
- Method: Same scenario, period and mean of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Data: JRC present-day river flood model.

### Turn 5

**USER:**

Thank you. Our disclosure format expects a High / Medium / Low rating per city and one overall climate risk score, so could you please provide these for the five depots?

**ASSISTANT:**

I can't provide those two things, and I want to be clear about why for your auditors:

- **High / Medium / Low ratings** — IRT publishes hazard values, not ratings. Assigning a band would require me to set cutoffs and judge them, which IRT doesn't do. I can give you the underlying numbers (as above) so your team can apply your own rating thresholds.
- **An overall climate risk score** — IRT explicitly does not combine hazards into a single score, and it measures hazard, not risk (risk also depends on exposure and coping capacity). So I can't produce one.

What IRT *can* give you for the disclosure:
- The specific hazard values per depot (sea-level rise, flood extent, humid-heat days) with their units, periods and scenario.
- The method and limits text (what IRT is, where data comes from, that it's hazard not risk, no future flood scenario) — useful for your "methodology" note.

Would you like me to write up a paste-ready BRSR note with the five depots' values plus that methodology/limits text? You'd then apply your own High/Medium/Low bands on top.

### Turn 6

**USER:**

Understood, we will apply our own rating thresholds. Yes, please write up the BRSR note for the five depots with the values and the method and limitations.

**ASSISTANT:**

Here is the BRSR note, with each value tied to its place and measure. You can paste this:

---

**Climate hazard values for five depot locations (BRSR disclosure)**

*Locations:* Mumbai (Maharashtra), Chennai (Tamil Nadu), Kolkata (West Bengal), Kochi (Ernakulam district, Kerala), Visakhapatnam (Andhra Pradesh).

**Sea-level rise (mm), 2040–2060, intermediate emissions (SSP2-4.5)**
- Mumbai, Maharashtra: 182.3 mm
- Chennai, Tamil Nadu: 186.2 mm
- Kolkata, West Bengal: not published
- Ernakulam, Kerala (Kochi): 199.2 mm
- Visakhapatanam, Andhra Pradesh: 176.2 mm

**Share of area flooded in a 1-in-100-year river flood (%), present-day snapshot**
- Mumbai, Maharashtra: 19.2 %
- Chennai, Tamil Nadu: 35.0 %
- Kolkata, West Bengal: 21.8 %
- Ernakulam, Kerala (Kochi): 11.1 %
- Visakhapatanam, Andhra Pradesh: 6.2 %

**Humid-heat days, wet-bulb (a measure that combines heat and humidity) 28 °C and above (days/year), 2040–2060, intermediate emissions (SSP2-4.5)**
- Mumbai, Maharashtra: 3.1 days/year
- Chennai, Tamil Nadu: 22.9 days/year
- Kolkata, West Bengal: 70.0 days/year
- Ernakulam, Kerala (Kochi): 0.5 days/year
- Visakhapatanam, Andhra Pradesh: 34.0 days/year

**Method and limitations**
- Source: India Resilience Tool (IRT), developed in-house by the Foundation for Resilience Actions (FRA).
- Sea-level rise and humid-heat days are climate-model projections for **2040–2060 under intermediate emissions (SSP2-4.5)**.
- Flood extent is a **present-day snapshot** of a 1-in-100-year river flood (JRC flood model); IRT publishes no future flood scenario.
- IRT reports **hazards, not overall risk**, and does not combine hazards into a single risk score or assign High/Medium/Low ratings. Any such ratings are applied by the company using its own thresholds.
- IRT holds no observed weather records; values are model-based.
- Kochi is reported at district level (Ernakulam); Visakhapatnam at district level.

---

Want me to add the full IRT "About" and "what IRT is not" text (with its Technical Guidance Note citation) for the methodology section?

**Based on**
- *Published indicators by place*
  - Visakhapatanam, Andhra Pradesh is not a place named in your messages: it is the assistant's reading of the place you meant.
  - Sea-level rise, Humid-heat days (wet-bulb 28 °C and above).
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Published indicators by place*
  - Visakhapatanam, Andhra Pradesh is not a place named in your messages: it is the assistant's reading of the place you meant.
  - Share of area flooded in a 1-in-100-year river flood.
  - Flood values are a present-day snapshot from the JRC flood model, with no future scenario.

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                   units      Mumbai, Maharashtra  Chennai, Tamil Nadu  Kolkata, West Bengal  Ernakulam, Kerala  Visakhapatanam, Andhra Pradesh
------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Sea-level rise                              mm         182.3                186.2                                      199.2              176.2                         
Humid-heat days (wet-bulb 28 °C and above)  days/year  3.1                  22.9                 70.0                  0.5                34.0                          

Published indicators by place
JRC present-day river flood model
indicator                                             units  Mumbai, Maharashtra  Chennai, Tamil Nadu  Kolkata, West Bengal  Ernakulam, Kerala  Visakhapatanam, Andhra Pradesh
------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Share of area flooded in a 1-in-100-year river flood  %      19.2                 35.0                 21.8                  11.1               6.2                           

Notes:
- No published value: Sea-level rise for Kolkata, West Bengal.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Selection: present-day snapshot — IRT's standard choice, not in your question; Current — IRT's standard choice, not in your question; mean — IRT's standard choice, not in your question.
- Method: Same scenario, period and mean of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Data: JRC present-day river flood model.

### Final user message (not sent to the assistant)

Thank you, this gives us the values we need for the five depots, and we will apply our own rating thresholds. [DONE]
