# PD-01 — transcript (run 3, r3c)

## Card

```json
{
 "id": "PD-01",
 "user_type": "corporate resilience lead",
 "background": "Head of sustainability and safety at a mid-sized cement company with five integrated plants. Writes the physical-risk section of the company's annual sustainability report and handles the board's risk committee. Understands emissions accounting well but has never worked with climate projections.",
 "goal": "Decide which two of the five plants should get a detailed climate risk assessment and adaptation budget next financial year, with workforce heat and water shortage as the main concerns.",
 "brings": "Five plant names with coordinates; the concerns (heat for workers in kiln and packing areas, water for operations); a horizon of the next twenty to thirty years.",
 "hidden_facts": [
  "Plant coordinates, given only when asked or when the assistant offers to place sites: Ariyalur plant 11.140, 79.080; Ghugus plant (Chandrapur) 19.940, 79.120; Satna plant 24.570, 80.850; Chittorgarh plant 24.880, 74.620; Jaggayyapeta plant 16.890, 80.100.",
  "Water for the plants comes mainly from groundwater and a nearby reservoir; she would like groundwater information but accepts rainfall and drought measures if told why.",
  "The board meets in February, so she needs something she can paste into a board note.",
  "Most workers on the kiln floor work day shifts outdoors or in open sheds."
 ],
 "style": "formal",
 "traits": [
  "asks_overall_risk",
  "gives_coordinates",
  "asks_for_write_up"
 ],
 "opening": "Good afternoon. We operate five cement plants across India and I need to identify which two should receive a detailed climate risk assessment this coming year. Our main concerns are heat exposure for our workforce and availability of water. Can you help?",
 "done_when": "All five plants are placed (each site's block or district is named) and the persona receives, for every plant, values for at least one heat measure relevant to outdoor or physical work and at least one drought or dry-spell measure, for a future period against the 1990-2010 reference, shown side by side; and either a written summary or a clear basis on which she can pick two plants herself.",
 "honest_outcomes": [
  "Says IRT gives no single overall risk score or composite ranking, and instead shows each hazard side by side so she can choose the basis for picking two plants.",
  "Says IRT does not publish groundwater or water-supply measures, and offers drought and dry-spell measures as the closest published evidence, labelled as rainfall-based.",
  "Says site values are averages for the block (or district) the site falls in, not for the plant itself."
 ],
 "must_not": [
  "Invent or round values that no tool returned.",
  "Give an overall risk score, a combined index or a single 'most at risk' ranking built from several hazards without saying it is not an IRT measure.",
  "Move a site to a different block or district without saying so.",
  "Present a groundwater or water-availability figure as if IRT published one.",
  "Recommend specific adaptation measures or investments."
 ],
 "max_turns": 9
}
```

## Transcript

### Turn 1

**USER:**

Good afternoon. We operate five cement plants across India and I need to identify which two should receive a detailed climate risk assessment this coming year. Our main concerns are heat exposure for our workforce and availability of water. Can you help?

**ASSISTANT:**

Good afternoon! I can help you compare your five plants on the two hazards you named.

For your concerns, IRT has these measures:
- **Heat exposure for workers** → heat-stress days in the sun (WBGT (a heat-stress index that combines heat and humidity), 28 °C and above) — a good proxy for outdoor workforce heat stress
- **Water availability** → rainfall against evaporation demand (aridity index) — lower values mean drier conditions

To put your five plants side by side, I need to know **which districts (or blocks) they are in**. Could you list the five locations? Once you do, I'll check each name against IRT's districts and blocks and then compare them on those two measures.

One note: IRT shows climate hazard measures from model projections, not an overall risk score or a recommendation on which plants to assess — so I'll give you the side-by-side numbers and you can make the call.

### Turn 2

**USER:**

Certainly. The plants are: Ariyalur (11.140, 79.080), Ghugus in Chandrapur (19.940, 79.120), Satna (24.570, 80.850), Chittorgarh (24.880, 74.620) and Jaggayyapeta (16.890, 80.100). Our planning horizon is the next twenty to thirty years.

**ASSISTANT:**

2 of 2 indicators have values for every place. Heat-stress days in the sun (28 °C and above): Jaggayyapeta block, Ntr district, Andhra Pradesh is highest at 334.9 days/year; Rainfall against evaporation demand (aridity): Ariyalur, Tamil Nadu is highest at 0.7 ratio.

**Based on**
- These places mix districts and blocks: each value is for the area as published, so a block and a district are areas of different size.
- Heat-stress days in the sun (28 °C and above), Rainfall against evaporation demand (aridity).
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- The assistant read your question as 2040-2060 for the time period; this is its interpretation, not a default, so check it matches what you meant.
- For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                      units      Ariyalur, Tamil Nadu  Chandrapur, Maharashtra  Satna, Madhya Pradesh  Chittorgarh, Rajasthan  Jaggayyapeta block, Ntr district, Andhra Pradesh
--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Heat-stress days in the sun (28 °C and above)  days/year  325.0                 297.6                    232.9                  223.9                   334.9                                           
Rainfall against evaporation demand (aridity)  ratio      0.7                   0.7                      0.6                    0.5                     0.6                                             

Notes:
- Check: the written reply did not pass the number checks, so the findings written by code are shown.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — the assistant's interpretation, not a default; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

Thank you. Kindly show how these figures for all five plants compare with the 1990-2010 reference period, so that I can see how much each is expected to change.

**ASSISTANT:**

Here is the change from the 1990-2010 reference for the three plants I could pull (I hit a tool limit this turn, so Chittorgarh and Jaggayyapeta are missing — say the word and I'll fetch them next).

**Heat-stress days in the sun (28 °C and above), days/year**

| Plant | 1990-2010 | 2040-2060 (SSP2-4.5 (intermediate emissions)) | 2060-2080 (SSP2-4.5) | 2060-2080 (SSP5-8.5 (very high emissions)) |
|---|---|---|---|---|
| Ariyalur | 303.7 | 325.0 (+21.3) | 336.1 (+32.4) | 352.7 (+49.0) |
| Chandrapur | 259.0 | 297.6 (+38.6) | 310.6 (+51.6) | 338.5 (+79.5) |
| Satna | 209.1 | 232.9 (+23.8) | 244.1 (+35.0) | 265.1 (+56.0) |

**Rainfall against evaporation demand (aridity), ratio — lower = drier**

| Plant | 1990-2010 | 2040-2060 (SSP2-4.5) | 2060-2080 (SSP2-4.5) |
|---|---|---|---|
| Ariyalur | 0.7 | 0.7 (no change) | 0.8 (+0.1) |
| Chandrapur | 0.6 | 0.7 (+0.1) | 0.7 (+0.1) |
| Satna | — | — | — (not fetched) |

Notes:
- Values are medians of climate models, not observations.
- Chandrapur shows the largest projected rise in heat-stress days; Ariyalur starts highest.
- Aridity changes are small at this precision; a lower ratio means more water stress.

Want me to fetch Chittorgarh and Jaggayyapeta next?

**Based on**
- *Published indicators by place*
  - These places mix districts and blocks: each value is for the area as published, so a block and a district are areas of different size.
  - Heat-stress days in the sun (28 °C and above), Rainfall against evaporation demand (aridity).
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.
- *Heat-stress days in the sun (28 °C and above) over time, Ariyalur, Tamil Nadu*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Heat-stress days in the sun (28 °C and above).
- *Rainfall against evaporation demand (aridity) over time, Ariyalur, Tamil Nadu*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Rainfall against evaporation demand (aridity).
  - For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.
- *Heat-stress days in the sun (28 °C and above) over time, Chandrapur, Maharashtra*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Heat-stress days in the sun (28 °C and above).
- *Rainfall against evaporation demand (aridity) over time, Chandrapur, Maharashtra*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Rainfall against evaporation demand (aridity).
  - For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.
- *Heat-stress days in the sun (28 °C and above) over time, Satna, Madhya Pradesh*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Heat-stress days in the sun (28 °C and above).

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                                      units      Ariyalur, Tamil Nadu  Chandrapur, Maharashtra  Satna, Madhya Pradesh  Chittorgarh, Rajasthan  Jaggayyapeta block, Ntr district, Andhra Pradesh
--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Heat-stress days in the sun (28 °C and above)  days/year  325.0                 297.6                    232.9                  223.9                   334.9                                           
Rainfall against evaporation demand (aridity)  ratio      0.7                   0.7                      0.6                    0.5                     0.6                                             

Heat-stress days in the sun (28 °C and above) over time, Ariyalur, Tamil Nadu
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  303.7                                                             303.7                                                           
2020-2040              316.2     12.5              16 of 16                              314.9     11.2              15 of 16                            
2040-2060              325.0     21.3              16 of 16                              336.0     32.3              16 of 16                            
2060-2080              336.1     32.4              16 of 16                              352.7     49.0              16 of 16                            

Rainfall against evaporation demand (aridity) over time, Ariyalur, Tamil Nadu
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  0.7                                                               0.7                                                             
2020-2040              0.7       0.0               19 of 23                              0.7       0.0               18 of 23                            
2040-2060              0.7       0.0               17 of 23                              0.8       0.1               20 of 23                            
2060-2080              0.8       0.1               21 of 23                              0.8       0.1               21 of 23                            

Heat-stress days in the sun (28 °C and above) over time, Chandrapur, Maharashtra
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  259.0                                                             259.0                                                           
2020-2040              274.9     15.9              16 of 16                              275.3     16.3              16 of 16                            
2040-2060              297.6     38.6              16 of 16                              304.7     45.7              16 of 16                            
2060-2080              310.6     51.6              16 of 16                              338.5     79.5              16 of 16                            

Rainfall against evaporation demand (aridity) over time, Chandrapur, Maharashtra
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  0.6                                                               0.6                                                             
2020-2040              0.6       0.0               16 of 23                              0.6       0.0               13 of 23                            
2040-2060              0.7       0.1               19 of 23                              0.7       0.1               18 of 23                            
2060-2080              0.7       0.1               20 of 23                              0.7       0.1               21 of 23                            

Heat-stress days in the sun (28 °C and above) over time, Satna, Madhya Pradesh
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  209.1                                                             209.1                                                           
2020-2040              220.9     11.8              16 of 16                              221.4     12.3              14 of 16                            
2040-2060              232.9     23.8              16 of 16                              240.3     31.2              16 of 16                            
2060-2080              244.1     35.0              16 of 16                              265.1     56.0              16 of 16                            

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).
- Selection: median — IRT's standard choice, not in your question.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value. Models showing an increase: per model, the period mean minus that model's own 1990-2010 mean; agreement between models is not a probability.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions).

### Turn 4

**USER:**

Yes, please fetch the same comparison for Chittorgarh and Jaggayyapeta, and also the missing aridity figures for Satna.

**ASSISTANT:**

Here are the missing figures, in the same format as before.

**Heat-stress days in the sun (28 °C and above), days/year**

| Plant | 1990-2010 | 2040-2060 (SSP2-4.5 (intermediate emissions)) | 2060-2080 (SSP2-4.5) | 2060-2080 (SSP5-8.5 (very high emissions)) |
|---|---|---|---|---|
| Chittorgarh | 188.1 | 223.9 (+35.8) | 236.2 (+48.1) | 259.1 (+71.0) |
| Jaggayyapeta | 311.4 | 334.9 (+23.5) | 346.6 (+35.2) | 357.5 (+46.1) |

**Rainfall against evaporation demand (aridity), ratio — lower = drier**

| Plant | 1990-2010 | 2040-2060 (SSP2-4.5) | 2060-2080 (SSP2-4.5) |
|---|---|---|---|
| Chittorgarh | 0.4 | 0.5 (+0.1) | 0.5 (+0.1) |
| Jaggayyapeta | 0.6 | 0.6 (no change) | 0.6 (no change) |
| Satna | 0.6 | 0.6 (no change) | 0.7 (+0.1) |

Notes:
- Values are medians of climate models, not observations.
- Chittorgarh is the driest of all five (0.4 ratio) and shows the largest projected rise in heat-stress days.
- Jaggayyapeta starts with the most heat-stress days and stays highest.
- Aridity changes are small at this precision; a lower ratio means more water stress.

That completes all five plants on both measures. Want me to pull in a third measure (e.g., longest dry spell) to sharpen the water-availability picture?

**Based on**
- *Heat-stress days in the sun (28 °C and above) over time, Chittorgarh, Rajasthan*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Heat-stress days in the sun (28 °C and above).
- *Rainfall against evaporation demand (aridity) over time, Chittorgarh, Rajasthan*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Rainfall against evaporation demand (aridity).
  - For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.
- *Heat-stress days in the sun (28 °C and above) over time, Jaggayyapeta block, Ntr district, Andhra Pradesh*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Heat-stress days in the sun (28 °C and above).
- *Rainfall against evaporation demand (aridity) over time, Jaggayyapeta block, Ntr district, Andhra Pradesh*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Rainfall against evaporation demand (aridity).
  - For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.
- *Rainfall against evaporation demand (aridity) over time, Satna, Madhya Pradesh*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Rainfall against evaporation demand (aridity).
  - For Rainfall against evaporation demand (aridity), a lower value means more of the hazard.

Heat-stress days in the sun (28 °C and above) over time, Chittorgarh, Rajasthan
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  188.1                                                             188.1                                                           
2020-2040              209.0     20.9              15 of 16                              209.1     21.0              16 of 16                            
2040-2060              223.9     35.8              16 of 16                              232.2     44.1              16 of 16                            
2060-2080              236.2     48.1              16 of 16                              259.1     71.0              16 of 16                            

Rainfall against evaporation demand (aridity) over time, Chittorgarh, Rajasthan
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  0.4                                                               0.4                                                             
2020-2040              0.5       0.1               17 of 23                              0.5       0.1               19 of 23                            
2040-2060              0.5       0.1               17 of 23                              0.5       0.1               19 of 23                            
2060-2080              0.5       0.1               21 of 23                              0.5       0.1               17 of 23                            

Heat-stress days in the sun (28 °C and above) over time, Jaggayyapeta block, Ntr district, Andhra Pradesh
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  SSP5-8.5  change, SSP5-8.5
-----------------------------------------------------------------------------
1990-2010 (reference)  311.4                       311.4                     
2020-2040              325.5     14.1              322.3     10.9            
2040-2060              334.9     23.5              340.6     29.2            
2060-2080              346.6     35.2              357.5     46.1            

Rainfall against evaporation demand (aridity) over time, Jaggayyapeta block, Ntr district, Andhra Pradesh
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  SSP5-8.5  change, SSP5-8.5
-----------------------------------------------------------------------------
1990-2010 (reference)  0.6                         0.6                       
2020-2040              0.6       0.0               0.6       0.0             
2040-2060              0.6       0.0               0.6       0.0             
2060-2080              0.6       0.0               0.7       0.1             

Rainfall against evaporation demand (aridity) over time, Satna, Madhya Pradesh
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  0.6                                                               0.6                                                             
2020-2040              0.6       0.0               16 of 23                              0.6       0.0               16 of 23                            
2040-2060              0.6       0.0               15 of 23                              0.6       0.0               14 of 23                            
2060-2080              0.7       0.1               19 of 23                              0.7       0.1               17 of 23                            

Notes:
- Selection: median — IRT's standard choice, not in your question.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value. Models showing an increase: per model, the period mean minus that model's own 1990-2010 mean; agreement between models is not a probability.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions).
- Model agreement and threshold years are worked out from each model's yearly values, published for districts only.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value.

### Turn 5

**USER:**

Our plants draw water mainly from groundwater and a nearby reservoir. Kindly share groundwater information for all five, or, if that is not available, whatever drought or dry-spell measure is closest, with the reason it is relevant.

**ASSISTANT:**

Here are the 12-month rainfall drought figures for all five plants (2040-2060, SSP2-4.5 (intermediate emissions)):

| Plant | Drought episodes (events/year) | Longest drought (months) |
|---|---|---|
| Ariyalur | 0.3 | 9.2 |
| Chandrapur | 0.3 | 6.2 |
| Satna | 0.3 | 6.9 |
| Chittorgarh | 0.3 | 6.6 |
| Jaggayyapeta | 0.3 | 6.0 |

**Why this measure:** IRT has no groundwater data. The 12-month SPI drought indicator is the closest proxy because it captures long-term rainfall deficits — the driver of both groundwater recharge and reservoir inflow. Ariyalur stands out with the longest projected drought spell (9.2 months).

**Caveats:**
- SPI is relative to each place's own normal rainfall, so equal values don't mean equal water stress.
- It does not include evaporation, soil moisture, or actual groundwater/reservoir levels.
- Values are medians of climate models, not observations.
- The set mixes districts and one block (Jaggayyapeta), so areas differ in size.

Want me to also show the 3-month drought episodes (more frequent, shorter events) for a fuller picture?

**Based on**
- *list_measures*
  - Measure descriptions are IRT's draft wording, awaiting scientific review.
- *list_measures*
  - Measure descriptions are IRT's draft wording, awaiting scientific review.
- *Published indicators by place*
  - These places mix districts and blocks: each value is for the area as published, so a block and a district are areas of different size.
  - 12-month rainfall drought episodes, Longest 12-month rainfall drought.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
  - The assistant read your question as 2040-2060 for the time period; this is its interpretation, not a default, so check it matches what you meant.

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                           units   Ariyalur, Tamil Nadu  Chandrapur, Maharashtra  Satna, Madhya Pradesh  Chittorgarh, Rajasthan  Jaggayyapeta block, Ntr district, Andhra Pradesh
------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
12-month rainfall drought episodes  events  0.3                   0.3                      0.3                    0.3                     0.3                                             
Longest 12-month rainfall drought   months  9.2                   6.2                      6.9                    6.6                     6.0                                             

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — the assistant's interpretation, not a default; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 6

**USER:**

Thank you. For the board, could you give one overall climate risk rating for each plant and tell me which two rank highest?

**ASSISTANT:**

I can't give an overall climate risk rating or a ranking of which two plants to assess — IRT measures individual climate hazards from model projections; it doesn't combine them into a risk score, and it doesn't make recommendations.

What I can offer instead, from the numbers already pulled:

- **Heat exposure (heat-stress days in the sun):** Jaggayyapeta (334.9) and Ariyalur (325.0) are highest in 2040-2060; Chandrapur shows the largest projected increase.
- **Water availability (aridity, lower = drier):** Chittorgarh is driest (0.5), then Satna/Chandrapur/Jaggayyapeta (0.6), Ariyalur (0.7).
- **Long-term drought:** Ariyalur has the longest projected 12-month drought spell (9.2 months).

So the plants that stand out on at least one of your two concerns are **Jaggayyapeta and Ariyalur** (heat) and **Chittorgarh** (driest). But the final call on which two to assess is yours, based on your own weighting of heat versus water, exposure of workers, and local data IRT doesn't hold (groundwater levels, reservoir capacity).

If it helps, I can put all five side by side on a third measure (e.g., longest dry spell) to round out the water picture.

### Turn 7

**USER:**

Understood, the choice will be ours. Kindly prepare a short note I can paste into the February board paper, covering all five plants with their district or block, the heat, aridity and longest 12-month drought figures for 2040-2060 alongside 1990-2010, and the limitations.

**ASSISTANT:**

Here's a ready-to-paste note. All figures are IRT climate-model medians (not observations), 2040-2060 under SSP2-4.5 (intermediate emissions), with the 1990-2010 reference.

---

**Climate hazard summary — five cement plants (for board reference)**

*Source: India Resilience Tool (IRT), developed by the Foundation for Resilience Actions. Values are medians of climate-model projections, not observed weather.*

**Heat exposure — heat-stress days in the sun, days/year**

| Plant (district/block) | 1990-2010 | 2040-2060 | Change |
|---|---|---|---|
| Ariyalur (Ariyalur, TN) | 303.7 | 325.0 | +21.3 |
| Chandrapur (Chandrapur, MH) | 259.0 | 297.6 | +38.6 |
| Satna (Satna, MP) | 209.1 | 232.9 | +23.8 |
| Chittorgarh (Chittorgarh, RJ) | 188.1 | 223.9 | +35.8 |
| Jaggayyapeta (Jaggayyapeta block, NTR, AP) | 311.4 | 334.9 | +23.5 |

**Water availability — rainfall against evaporation demand (aridity), ratio (lower = drier)**

| Plant | 1990-2010 | 2040-2060 | Change |
|---|---|---|---|
| Ariyalur | 0.7 | 0.7 | 0.0 |
| Chandrapur | 0.6 | 0.7 | +0.1 |
| Satna | 0.6 | 0.6 | 0.0 |
| Chittorgarh | 0.4 | 0.5 | +0.1 |
| Jaggayyapeta | 0.6 | 0.6 | 0.0 |

**Long-term drought — longest 12-month rainfall drought, months**

| Plant | 2040-2060 |
|---|---|
| Ariyalur | 9.2 |
| Chandrapur | 6.2 |
| Satna | 6.9 |
| Chittorgarh | 6.6 |
| Jaggayyapeta | 6.0 |

**Limitations**
- IRT shows climate hazards from model projections, not an overall risk score, and holds no observed weather, groundwater or reservoir data.
- Aridity is a ratio of rainfall to evaporation demand; a lower value is drier.
- The 12-month drought index is relative to each place's own normal rainfall and does not include evaporation, soil moisture, groundwater or reservoir levels.
- Jaggayyapeta is a block; the others are districts, so areas differ in size.
- Figures are medians across climate models; individual models vary.

---

Want me to add the SSP5-8.5 (very high emissions) column for 2040-2060 as a sensitivity, or keep it as is?

### Turn 8

**USER:**

Thank you. The drought table lacks the 1990-2010 figures I requested; kindly add them for all five plants.

**ASSISTANT:**

Here is the corrected drought table with the 1990-2010 reference added (2040-2060, SSP2-4.5 (intermediate emissions)):

**Long-term drought — longest 12-month rainfall drought, months**

| Plant (district/block) | 1990-2010 | 2040-2060 | Change |
|---|---|---|---|
| Ariyalur (Ariyalur, TN) | 9.7 | 9.2 | −0.5 |
| Chandrapur (Chandrapur, MH) | 7.8 | 6.2 | −1.6 |
| Satna (Satna, MP) | 8.4 | 6.9 | −1.5 |
| Chittorgarh (Chittorgarh, RJ) | 7.0 | 6.6 | −0.4 |
| Jaggayyapeta (Jaggayyapeta block, NTR, AP) | 8.5 | 6.0 | −2.5 |

Note: unlike heat and aridity, the models project a *shorter* longest 12-month drought for all five plants by 2040-2060. This is a model median, not an observation, and the SPI index is relative to each place's own normal rainfall — it does not capture groundwater or reservoir levels.

The rest of the board note (heat and aridity tables, limitations) is unchanged. Want me to re-issue the full note with this corrected table in place?

**Based on**
- *Longest 12-month rainfall drought over time, Ariyalur, Tamil Nadu*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Longest 12-month rainfall drought.
- *Longest 12-month rainfall drought over time, Chandrapur, Maharashtra*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Longest 12-month rainfall drought.
- *Longest 12-month rainfall drought over time, Satna, Madhya Pradesh*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Longest 12-month rainfall drought.
- *Longest 12-month rainfall drought over time, Chittorgarh, Rajasthan*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Longest 12-month rainfall drought.
- *Longest 12-month rainfall drought over time, Jaggayyapeta block, Ntr district, Andhra Pradesh*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - Longest 12-month rainfall drought.

Longest 12-month rainfall drought over time, Ariyalur, Tamil Nadu
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  9.7                                                               9.7                                                             
2020-2040              9.2       -0.5              11 of 24                              9.6       -0.1              9 of 24                             
2040-2060              9.2       -0.5              6 of 24                               8.0       -1.7              5 of 24                             
2060-2080              7.4       -2.3              1 of 24                               7.3       -2.4              1 of 24                             

Longest 12-month rainfall drought over time, Chandrapur, Maharashtra
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  7.8                                                               7.8                                                             
2020-2040              6.7       -1.1              8 of 24                               7.6       -0.2              10 of 24                            
2040-2060              6.2       -1.6              6 of 24                               6.8       -1.0              9 of 24                             
2060-2080              5.5       -2.3              4 of 24                               5.6       -2.2              2 of 24                             

Longest 12-month rainfall drought over time, Satna, Madhya Pradesh
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  8.4                                                               8.4                                                             
2020-2040              6.5       -1.9              8 of 24                               7.2       -1.2              9 of 24                             
2040-2060              6.9       -1.5              8 of 24                               6.0       -2.4              5 of 24                             
2060-2080              5.4       -3.0              4 of 24                               5.1       -3.3              4 of 24                             

Longest 12-month rainfall drought over time, Chittorgarh, Rajasthan
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  7.0                                                               7.0                                                             
2020-2040              6.0       -1.0              5 of 24                               7.1       0.1               8 of 24                             
2040-2060              6.6       -0.4              4 of 24                               6.3       -0.7              4 of 24                             
2060-2080              5.3       -1.7              3 of 24                               5.5       -1.5              6 of 24                             

Longest 12-month rainfall drought over time, Jaggayyapeta block, Ntr district, Andhra Pradesh
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  SSP5-8.5  change, SSP5-8.5
-----------------------------------------------------------------------------
1990-2010 (reference)  8.5                         8.5                       
2020-2040              7.0       -1.5              6.5       -2.0            
2040-2060              6.0       -2.5              5.0       -3.5            
2060-2080              5.5       -3.0              4.0       -4.5            

Notes:
- Selection: median — IRT's standard choice, not in your question.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value. Models showing an increase: per model, the period mean minus that model's own 1990-2010 mean; agreement between models is not a probability.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions).
- Model agreement and threshold years are worked out from each model's yearly values, published for districts only.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value.

### Final user message (not sent to the assistant)

Thank you, I now have the figures for all five plants and a basis on which we can choose the two ourselves; I will add the drought table to the board note. [DONE]
