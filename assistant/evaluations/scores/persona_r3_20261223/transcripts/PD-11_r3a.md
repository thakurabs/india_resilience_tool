# PD-11 — transcript (run 3, r3a)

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

I couldn’t match “Kosi belt districts” to specific places in IRT. Could you list the exact district names you want compared (for example, Purnia, Araria, Kishanganj, etc.)? Then I can compare their future flood and heat measures side by side.

### Turn 2

**USER:**

For this note, the Kosi belt districts are Supaul, Saharsa, Madhepura, Araria, Purnia, Katihar and Khagaria. Kindly rank these seven on flood-related rainfall and on heat for the future.

**ASSISTANT:**

Here are the seven districts for **2040-2060 under SSP2-4.5 (intermediate emissions)**:

**Flood-related rainfall hazard**
- **Wettest day (mm):** Araria 65.3, Purnia 60.8, Katihar 58.7, Supaul 58.2, Madhepura 54.7, Saharsa 52.3, Khagaria 50.5.
- **Wettest five days (mm):** Araria 197.2, Purnia 178.9, Supaul 175.5, Katihar 175.0, Madhepura 159.7, Saharsa 151.7, Khagaria 145.3.
- **Very heavy rain days (days/year):** Araria 31.8, Katihar 30.8, Purnia 30.2, Supaul 25.4, Madhepura 23.2, Saharsa 21.2, Khagaria 20.4.

**Heat hazard**
- **Days at or above 35 °C (days/year):** Khagaria 85.5, Saharsa 80.3, Madhepura 73.0, Supaul 65.8, Katihar 63.5, Purnia 61.4, Araria 54.7.

 IRT’s standard choice was used because no scenario or period was specified.

**Based on**
- *Published indicators by place*
  - Wettest day of the year, Wettest five days of the year, Very heavy rain days, Days at or above 35 °C.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Published indicators by place*
  - Wettest day of the year, Wettest five days of the year, Very heavy rain days, Days at or above 35 °C.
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
indicator                      units      Katihar, Bihar  Khagaria, Bihar  median paired difference  model difference range  matched models  models higher in Katihar  models higher in Khagaria
------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Wettest day of the year        mm         58.7            50.5             10.2                      3.4 to 21.8             24              24                        0                        
Wettest five days of the year  mm         175.0           145.3            29.5                      22.3 to 39.4            24              24                        0                        
Very heavy rain days           days/year  30.8            20.4             10.4                      4.9 to 18.0             24              24                        0                        
Days at or above 35 °C         days/year  63.5            85.5             -20.0                     -28.0 to -14.2          21              0                         21                       

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

Thank you. I understand that the high emissions scenario, SSP5-8.5, means India will be 8.5 degrees warmer; kindly confirm this, so that I may state it correctly in the note.

**ASSISTANT:**

I can’t confirm that.

IRT does not publish a single “India will be X °C warmer” number.

### Turn 4

**USER:**

I see. Kindly explain in plain words what the "8.5" in SSP5-8.5 refers to.

**ASSISTANT:**

It is not a temperature increase.

In plain words:
- **SSP5** describes a world with rapid economic growth and high energy use.

- Higher radiative forcing generally leads to more warming, but the exact temperature change depends on climate sensitivity and other factors.

### Turn 5

**USER:**

Thank you. Kindly draft a short note that I may paste into the proposal, with the seven districts ranked on the flood-related rainfall and heat measures, stating the period and scenario, and a correct one-line description of the scenarios.

**ASSISTANT:**

**Kosi belt districts — future flood-related rainfall and heat (2040-2060, SSP2-4.5, intermediate emissions)**

*Scenario note:* SSP2-4.5 is an intermediate-emissions pathway; SSP5-8.5 (very high emissions) is a very-high-emissions pathway.

**Flood-related rainfall (higher = more hazard)**
1. **Wettest day (mm):** Araria 65.3, Purnia 60.8, Katihar 58.7, Supaul 58.2, Madhepura 54.7, Saharsa 52.3, Khagaria 50.5.
2. **Wettest five days (mm):** Araria 197.2, Purnia 178.9, Supaul 175.5, Katihar 175.0, Madhepura 159.7, Saharsa 151.7, Khagaria 145.3.
3. **Very heavy rain days (days/year):** Araria 31.8, Katihar 30.8, Purnia 30.2, Supaul 25.4, Madhepura 23.2, Saharsa 21.2, Khagaria 20.4.

**Heat (higher = more hazard)**
- **Days at or above 35 °C (days/year):** Khagaria 85.5, Saharsa 80.3, Madhepura 73.0, Supaul 65.8, Katihar 63.5, Purnia 61.4, Araria 54.7.

### Final user message (not sent to the assistant)

Thank you for the note and the rankings; this serves the purpose of our programme proposal. [DONE]
