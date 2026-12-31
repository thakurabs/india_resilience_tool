# PD-11 — transcript (run 4, r4c)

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

"Kosi belt" isn't a single published district, so I need to know which districts you mean before I can compare them.

Could you list the specific districts (or blocks) in your Kosi belt area? For example, districts in Bihar or West Bengal along the Kosi river.

### Turn 2

**USER:**

Certainly. By the Kosi belt, I mean the Bihar districts of Supaul, Saharsa, Madhepura, Araria, Purnia, Katihar and Khagaria. Kindly rank them on flood-related rainfall and on heat for the future.

**ASSISTANT:**

Here is the comparison for your seven Kosi belt districts, for the future period 2040-2060 under intermediate emissions (SSP2-4.5). IRT shows climate-hazard measures, not overall flood or heat risk.

**Flood-related rainfall (higher = more intense rain)**
- Araria stands out: wettest day 65.3 mm, wettest five days 197.2 mm, and 31.8 very heavy rain days/year.
- Purnia (60.8 mm, 178.9 mm, 30.2 days) and Katihar (58.7 mm, 175.0 mm, 30.8 days) are next.
- Supaul (58.2 mm, 175.5 mm, 25.4 days), Madhepura (54.7 mm, 159.7 mm, 23.2 days), Saharsa (52.3 mm, 151.7 mm, 21.2 days), and Khagaria (50.5 mm, 145.3 mm, 20.4 days) are lower.

**Heat (days at or above 35 °C, higher = more heat)**
- Khagaria is highest at 85.5 days/year, then Saharsa 80.3, Madhepura 73.0, Supaul 65.8, Katihar 63.5, Purnia 61.4, and Araria lowest at 54.7.

So Araria, Purnia and Katihar show the strongest heavy-rain signals, while Khagaria, Saharsa and Madhepura show the most extreme-heat days.

Note: IRT's standard choice was used (2040-2060, intermediate emissions). If you want the very high emissions (SSP5-8.5) case or a later period, tell me and I'll rerun it.

**Based on**
- *Published indicators by place*
  - Wettest day of the year, Wettest five days of the year, Very heavy rain days, Days at or above 35 °C.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Published indicators by place*
  - Wettest day of the year, Wettest five days of the year, Very heavy rain days, Days at or above 35 °C.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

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

Thank you. I understand that the high emissions scenario, SSP5-8.5, means India will be 8.5 degrees warmer. Kindly confirm this, so that I may state it correctly in the note.

**ASSISTANT:**

I'd gently correct that before you put it in the note.

 It is a measure of how strongly greenhouse gases warm the planet by 2100, expressed in watts per square metre (a "radiative forcing" value).  The "4.5" in intermediate emissions (SSP2-4.5) is the same kind of number for a "middle of the road" future.

Source: IRT's Technical Guidance Note, §2.1 (irt.resilience.org.in/technical-documentation).

**Based on**
- Source: IRT's Technical Guidance Note, §2.1 (irt.resilience.org.in/technical-documentation)

### Turn 4

**USER:**

I am obliged for the correction; I take it that 8.5 does not refer to degrees of warming. Kindly prepare a short note on these seven districts, with the rankings for heavy rainfall and heat, which I may paste into the programme proposal.

**ASSISTANT:**

**Kosi belt districts: future heavy rainfall and heat**

Under intermediate emissions (SSP2-4.5), by 2040-2060 compared with 1990-2010, very heavy rain days rise at all seven places, by between 0.9 and 2.3 days a year. The largest increase is at Purnia (+2.3 days a year); the highest level is at Araria (31.8 days a year). Days at or above 35 °C rise at all seven places, by between 21.4 and 24.6 days a year. The largest increase is at Supaul (+24.6 days a year); the highest level is at Khagaria (85.5 days a year).

| Place | Very heavy rain days (days): 1990-2010 → 2040-2060 | Days at or above 35 °C (days): 1990-2010 → 2040-2060 |
|---|---|---|
| Supaul, Bihar | 24.1 → 25.4 (+1.3) | 41.2 → 65.8 (+24.6) |
| Saharsa, Bihar | 19.9 → 21.2 (+1.3) | 56.6 → 80.3 (+23.7) |
| Madhepura, Bihar | 22.3 → 23.2 (+0.9) | 49.9 → 73.0 (+23.1) |
| Araria, Bihar | 30.2 → 31.8 (+1.6) | 30.8 → 54.7 (+23.9) |
| Purnia, Bihar | 27.9 → 30.2 (+2.3) | 39.5 → 61.4 (+21.9) |
| Katihar, Bihar | 28.9 → 30.8 (+1.9) | 42.1 → 63.5 (+21.4) |
| Khagaria, Bihar | 18.3 → 20.4 (+2.1) | 62.0 → 85.5 (+23.5) |

- These are climate hazard measures, not a risk score; they do not include exposure or vulnerability.
- Values are averages for each district or block, from climate-model projections (median of the models), not observations.
- Source: India Resilience Tool, developed by the Foundation for Resilience Actions; method in IRT's Technical Guidance Note, §5.2, A.4, §5.1, A.1, §4.2, §4.3 (irt.resilience.org.in/technical-documentation).

### Turn 5

**USER:**

Thank you. The proposal requires a ranked presentation, whereas the table is not in rank order. Kindly arrange the seven districts by rank for very heavy rain days and, separately, for days at or above 35 °C.

**ASSISTANT:**

Here are the seven districts in rank order for each measure, for 2040-2060 under intermediate emissions (SSP2-4.5).

**Rank by very heavy rain days (days/year, highest first)**
1. Araria — 31.8
2. Katihar — 30.8
3. Purnia — 30.2
4. Supaul — 25.4
5. Madhepura — 23.2
6. Saharsa — 21.2
7. Khagaria — 20.4

**Rank by days at or above 35 °C (days/year, highest first)**
1. Khagaria — 85.5
2. Saharsa — 80.3
3. Madhepura — 73.0
4. Supaul — 65.8
5. Katihar — 63.5
6. Purnia — 61.4
7. Araria — 54.7

These are climate-hazard measures (median of the climate models), not a risk score and not observations.

### Final user message (not sent to the assistant)

I am much obliged; the note and the two rankings meet the requirement for our programme proposal. [DONE]
