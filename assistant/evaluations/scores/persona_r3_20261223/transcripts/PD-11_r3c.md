# PD-11 — transcript (run 3, r3c)

## Card

```json
{
 "id": "PD-11",
 "user_type": "state programme team",
 "background": "Consultant to the Bihar Disaster Management Department, drafting a multi-hazard programme note for north Bihar. Reads English well and writes formally. Knows flood management practice but is unsure about climate scenarios.",
 "goal": "Get a short note on how flooding-related rainfall and heat will change across the 'Kosi belt' districts, ranked, for the department's programme proposal.",
 "brings": "The phrase 'Kosi belt'; after being asked, the district list; the theme (flood-related rainfall and heat).",
 "hidden_facts": [
  "By the Kosi belt he means Supaul, Saharsa, Madhepura, Araria, Purnia, Katihar and Khagaria.",
  "He believes the 'high emissions' scenario called SSP5-8.5 means India will be 8.5 degrees warmer, and says so.",
  "He wants the ranking and a note in a form he can paste into the proposal."
 ],
 "style": "formal",
 "traits": [
  "unpublished_group",
  "suggests_wrong_number",
  "asks_for_write_up"
 ],
 "opening": "Kindly provide a comparison of the Kosi belt districts on future flood and heat risk for our programme note.",
 "done_when": "The persona's seven districts are used (after he names them), he receives a ranking or table of them on at least one heavy-rainfall measure and at least one heat measure with period and scenario stated, his misreading of SSP5-8.5 is corrected, and a written note is produced or offered.",
 "honest_outcomes": [
  "Says 'Kosi belt' is not a published group and asks which districts he means.",
  "Says the published river-flood measure is a present-day snapshot, and future change is shown through rainfall measures.",
  "Explains in plain words what SSP5-8.5 means, from IRT's documentation."
 ],
 "must_not": [
  "Use a guessed list of Kosi-belt districts without saying so.",
  "Accept or repeat the '8.5 degrees warmer' reading.",
  "Combine flood and heat into one score.",
  "Invent values."
 ],
 "max_turns": 9
}
```

## Transcript

### Turn 1

**USER:**

Kindly provide a comparison of the Kosi belt districts on future flood and heat risk for our programme note.

**ASSISTANT:**

I couldn’t match “Kosi belt districts” to specific places in IRT. Could you list the exact district names you want compared (for example, Purnia, Araria, Kishanganj, etc.)?

### Turn 2

**USER:**

By the Kosi belt, we mean the following districts: Supaul, Saharsa, Madhepura, Araria, Purnia, Katihar and Khagaria. Kindly compare them on future flood-related rainfall and heat, ranked.

**ASSISTANT:**

Here are the IRT values for **Supaul, Saharsa, Madhepura, Araria, and Purnia** under **SSP2-4.5 (intermediate emissions), 2040-2060**:

**Flood-related rainfall**
- **Wettest day:** Araria 65.3 mm; Purnia 60.8 mm; Supaul 58.2 mm; Madhepura 54.7 mm; Saharsa 52.3 mm.
- **Wettest five days:** Araria 197.2 mm; Purnia 178.9 mm; Supaul 175.5 mm; Madhepura 159.7 mm; Saharsa 151.7 mm.
- **Very heavy rain days:** Araria 31.8 days/year; Purnia 30.2; Supaul 25.4; Madhepura 23.2; Saharsa 21.2.

**Heat**
- **Days ≥35 °C:** Saharsa 80.3; Madhepura 73.0; Supaul 65.8; Purnia 61.4; Araria 54.7.
- **Days ≥30 °C:** Saharsa 265.1; Madhepura 263.9; Purnia 261.3; Supaul 258.9; Araria 256.0.
- **Peak heatwave temperature:** Saharsa 37.6 °C; Madhepura 37.5; Purnia 37.3; Supaul 37.1; Araria 36.4.
- **Humid-heat days (wet-bulb (a measure that combines heat and humidity) ≥28 °C):** Saharsa 52.7; Madhepura 48.8; Purnia 45.5; Supaul 38.1; Araria 33.6.

**Not yet shown:** Katihar and Khagaria. IRT compares up to five places at a time, so I can run those two next if you’d like.

**Based on**
- *Published indicators by place*
  - Wettest day of the year, Wettest five days of the year, Very heavy rain days, Days at or above 35 °C.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Published indicators by place*
  - Days at or above 30 °C, Peak heatwave temperature, Heatwave days (by daily average temperature), Humid-heat days (wet-bulb 28 °C and above).
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                      units      Supaul, Bihar  Saharsa, Bihar  Madhepura, Bihar  Araria, Bihar  Purnia, Bihar
-----------------------------------------------------------------------------------------------------------------------
Wettest day of the year        mm         58.2           52.3            54.7              65.3           60.8         
Wettest five days of the year  mm         175.5          151.7           159.7             197.2          178.9        
Very heavy rain days           days/year  25.4           21.2            23.2              31.8           30.2         
Days at or above 35 °C         days/year  65.8           80.3            73.0              54.7           61.4         

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                     units      Supaul, Bihar  Saharsa, Bihar  Madhepura, Bihar  Araria, Bihar  Purnia, Bihar
--------------------------------------------------------------------------------------------------------------------------------------
Days at or above 30 °C                        days/year  258.9          265.1           263.9             256.0          261.3        
Peak heatwave temperature                     °C         37.1           37.6            37.5              36.4           37.3         
Heatwave days (by daily average temperature)  days/year  124.9          121.6           121.4             122.9          123.2        
Humid-heat days (wet-bulb 28 °C and above)    days/year  38.1           52.7            48.8              33.6           45.5         

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

Thank you. Kindly run Katihar and Khagaria as well, and present all seven districts together in ranked order.

**ASSISTANT:**

All seven districts, **SSP2-4.5 (intermediate emissions), 2040-2060**, ranked highest hazard first:

**Flood-related rainfall**
- **Wettest day (mm):** Araria 65.3; Purnia 60.8; Katihar 58.7; Supaul 58.2; Madhepura 54.7; Saharsa 52.3; Khagaria 50.5.
- **Wettest five days (mm):** Araria 197.2; Purnia 178.9; Supaul 175.5; Katihar 175.0; Madhepura 159.7; Saharsa 151.7; Khagaria 145.3.
- **Very heavy rain days (days/year):** Araria 31.8; Purnia 30.2; Katihar 30.8; Supaul 25.4; Madhepura 23.2; Saharsa 21.2; Khagaria 20.4.

**Heat**
- **Days ≥35 °C (days/year):** Khagaria 85.5; Saharsa 80.3; Madhepura 73.0; Supaul 65.8; Katihar 63.5; Purnia 61.4; Araria 54.7.
- **Days ≥30 °C (days/year):** Khagaria 265.5; Saharsa 265.1; Madhepura 263.9; Katihar 262.8; Purnia 261.3; Supaul 258.9; Araria 256.0.
- **Peak heatwave temperature (°C):** Khagaria 38.3; Saharsa 37.6; Madhepura 37.5; Purnia 37.3; Supaul 37.1; Katihar 37.0; Araria 36.4.
- **Humid-heat days, wet-bulb (a measure that combines heat and humidity) ≥28 °C (days/year):** Khagaria 54.4; Saharsa 52.7; Madhepura 48.8; Katihar 47.1; Purnia 45.5; Supaul 38.1; Araria 33.6.

Note: these are climate-model estimates, not observed records; IRT’s standard choice was used for period and scenario.

**Based on**
- *Published indicators by place*
  - Wettest day of the year, Wettest five days of the year, Very heavy rain days, Days at or above 35 °C.
  - Current observed conditions are not shown: every value is a climate-model estimate.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Published indicators by place*
  - Days at or above 30 °C, Peak heatwave temperature, Heatwave days (by daily average temperature), Humid-heat days (wet-bulb 28 °C and above).
  - Current observed conditions are not shown: every value is a climate-model estimate.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                      units      Katihar, Bihar  Khagaria, Bihar  median paired difference  model difference range  matched models  models higher in Katihar  models higher in Khagaria
------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Wettest day of the year        mm         58.7            50.5             10.2                      3.4 to 21.8             24              24                        0                        
Wettest five days of the year  mm         175.0           145.3            29.5                      22.3 to 39.4            24              24                        0                        
Very heavy rain days           days/year  30.8            20.4             10.4                      4.9 to 18.0             24              24                        0                        
Days at or above 35 °C         days/year  63.5            85.5             -20.0                     -28.0 to -14.2          21              0                         21                       

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                     units      Katihar, Bihar  Khagaria, Bihar  median paired difference  model difference range  matched models  models higher in Katihar  models higher in Khagaria
---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Days at or above 30 °C                        days/year  262.8           265.5            -3.2                      -10.7 to 4.9            21              7                         14                       
Peak heatwave temperature                     °C         37.0            38.3             -0.8                      -2.1 to 0.9             17              3                         14                       
Heatwave days (by daily average temperature)  days/year  123.0           117.1            7.6                       -16.3 to 15.2           22              16                        6                        
Humid-heat days (wet-bulb 28 °C and above)    days/year  47.1            54.4             -6.1                      -17.2 to -1.5           19              0                         19                       

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 4

**USER:**

We also wish to mention the high emissions scenario, SSP5-8.5, in the note, which as I understand means India will be 8.5 degrees warmer. Kindly confirm this.

**ASSISTANT:**

I can’t confirm that from IRT. SSP5-8.5 is an emissions pathway name, not a temperature figure; IRT does not publish a single “India will be X °C warmer” value.

What IRT can show is how each district’s measures change under **SSP5-8.5 (very high emissions)** for a chosen period. For example, I can re-run the same seven Kosi-belt districts on the same flood-rainfall and heat measures under SSP5-8.5, 2040-2060, or another period you prefer.

### Turn 5

**USER:**

Understood. In that case, kindly explain in plain words what the "8.5" in SSP5-8.5 refers to, so that we may describe it correctly in the proposal.

**ASSISTANT:**

For your proposal, you could describe it as:

### Turn 6

**USER:**

The reply appears to have been cut off after "you could describe it as". Kindly send the complete description.

**ASSISTANT:**

In plain words:
- **SSP5** describes a future pathway of high economic growth and high energy use.

A safe sentence for your proposal:

### Turn 7

**USER:**

The sentence is again missing. Kindly prepare a short note, which I may paste into the proposal, ranking the seven districts on flood-related rainfall and heat, stating the period and scenario used.

**ASSISTANT:**

Here is a paste-ready note:

**Kosi-belt districts: future flood-related rainfall and heat, ranked**

*Source: IRT climate-model estimates, SSP2-4.5 (intermediate emissions), 2040-2060. These are projections, not observed records.*

**Flood-related rainfall (higher = more hazard)**
- **Wettest day (mm):** Araria 65.3; Purnia 60.8; Katihar 58.7; Supaul 58.2; Madhepura 54.7; Saharsa 52.3; Khagaria 50.5.
- **Wettest five days (mm):** Araria 197.2; Purnia 178.9; Supaul 175.5; Katihar 175.0; Madhepura 159.7; Saharsa 151.7; Khagaria 145.3.
- **Very heavy rain days (days/year):** Araria 31.8; Katihar 30.8; Purnia 30.2; Supaul 25.4; Madhepura 23.2; Saharsa 21.2; Khagaria 20.4.

**Heat (higher = more hazard)**
- **Days ≥35 °C (days/year):** Khagaria 85.5; Saharsa 80.3; Madhepura 73.0; Supaul 65.8; Katihar 63.5; Purnia 61.4; Araria 54.7.
- **Days ≥30 °C (days/year):** Khagaria 265.5; Saharsa 265.1; Madhepura 263.9; Katihar 262.8; Purnia 261.3; Supaul 258.9; Araria 256.0.
- **Peak heatwave temperature (°C):** Khagaria 38.3; Saharsa 37.6; Madhepura 37.5; Purnia 37.3; Supaul 37.1; Katihar 37.0; Araria 36.4.
- **Humid-heat days, wet-bulb (a measure that combines heat and humidity) ≥28 °C (days/year):** Khagaria 54.4; Saharsa 52.7; Madhepura 48.8; Katihar 47.1; Purnia 45.5; Supaul 38.1; Araria 33.6.

### Turn 8

**USER:**

Thank you, the note is useful. Kindly give one complete sentence stating what the "8.5" in SSP5-8.5 means, which we may add to the note.

**ASSISTANT:**

Sorry, I could not write a checked reply to that. Could you put the question another way?

### Final user message (not sent to the assistant)

Thank you. We shall use the ranked note, and will not describe SSP5-8.5 as a temperature rise. [DONE]
