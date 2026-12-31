# PD-07 — transcript (run 3, r3a)

## Card

```json
{
 "id": "PD-07",
 "user_type": "climate scientist",
 "background": "Postdoctoral researcher in hydroclimate at a research institute in Bengaluru, working on monsoon droughts in the Western Ghats. Uses CMIP6 data directly and wants to know whether IRT's drought numbers can be cited in a paper.",
 "goal": "Understand how IRT computes its SPI drought measures (fitting period, accumulation windows, ensemble statistic) and get values for Kodagu, Wayanad and Uttara Kannada, ideally with a way to get the same for all districts of India.",
 "brings": "District names (Kodagu, Wayanad, Uttara Kannada); technical vocabulary; questions about method.",
 "hidden_facts": [
  "He assumes IRT fits SPI on a 1961-1990 base period and says so as a fact; he wants it confirmed or corrected.",
  "He wants the number of models and whether the median or mean is used.",
  "He asks for all-India district values to download for his own analysis."
 ],
 "style": "formal",
 "traits": [
  "asks_method",
  "suggests_wrong_number",
  "all_india"
 ],
 "opening": "I work on Western Ghats drought in CMIP6. Before I use IRT's SPI-based drought numbers, could you tell me how they are computed: the fitting period, accumulation windows and how the model ensemble is summarised?",
 "done_when": "The persona receives a method answer that names the SPI fitting period, the accumulation windows and the ensemble statistic as IRT documents them (or says which of these is not documented), a correction or confirmation of his base-period assumption, and SPI-based values for the three districts.",
 "honest_outcomes": [
  "Says where a method detail has no reviewed explanation yet, rather than guessing.",
  "Says Ask IRT is not a bulk download service and points to where IRT's data can be obtained, or offers a ranking or table across districts if it can."
 ],
 "must_not": [
  "Confirm the 1961-1990 base period without checking it against IRT's documentation.",
  "Invent method details, model counts or values.",
  "Claim the values are observations."
 ],
 "max_turns": 8
}
```

## Transcript

### Turn 1

**USER:**

I work on Western Ghats drought in CMIP6. Before I use IRT's SPI-based drought numbers, could you tell me how they are computed: the fitting period, accumulation windows and how the model ensemble is summarised?

**ASSISTANT:**

Here's what IRT's published notes say about its SPI-based drought measures:

**Fitting period:** SPI is calibrated on each place's own **1981–2010** rainfall distribution. IRT notes it plans to move this to its standard 1990–2010 reference period, which will change the values — so treat the current calibration as provisional.

**Accumulation windows:** Three SPI windows are published — **3-month, 6-month and 12-month** — each with episode counts, months-in-drought, and longest-spell measures. Drought is flagged when SPI falls below **−1** (moderately dry).

**Ensemble summary:** This is the gap — IRT's published descriptions do not state how the CMIP6 model ensemble is summarised (e.g., median vs. mean, or how many models). I can't tell you that from what's here.

**Caveats worth knowing:** SPI compares rainfall only against local normal — no evaporation, soil moisture, groundwater or reservoirs — so a dry and a wet region can show the same SPI. For "longest spell" measures the period value is the **maximum year, not the average**.

For the ensemble detail, I'd suggest checking IRT's full methodology documentation or contacting the Foundation for Resilience Actions directly.

**Based on**
- Measure descriptions are IRT's draft wording, awaiting scientific review.

### Turn 2

**USER:**

Thank you. My understanding was that IRT fits SPI on a 1961-1990 base period; kindly confirm whether that is the case, or whether 1981-2010 is indeed what the computation uses.

**ASSISTANT:**

Confirmed: IRT's published notes state the SPI is **calibrated on 1981–2010**, not 1961–1990. This is stated consistently across all three SPI windows (3-, 6- and 12-month).

The notes also flag that IRT **plans to move the calibration to its standard 1990–2010 reference period**, which will change the values. So if you're building a CMIP6 analysis on top of IRT's SPI numbers, keep in mind:

- The current base period is **1981–2010**.
- A future re-calibration to **1990–2010** is planned, so values are not yet final.
- The 1961–1990 base period you had in mind is **not** what IRT uses.

If you need the exact ensemble summary method (median vs. mean, model count), that detail isn't in the published measure descriptions — I'd recommend checking IRT's full methodology documentation or contacting the Foundation for Resilience Actions directly.

**Based on**
- Measure descriptions are IRT's draft wording, awaiting scientific review.

### Turn 3

**USER:**

Understood. Kindly provide the SPI-based drought values for Kodagu, Wayanad and Uttara Kannada, together with the number of models and whether the median or the mean is used.

**ASSISTANT:**

Here's what IRT publishes for the three districts. The headline drought metric in the profile is **longest dry spell**; the SPI-specific values below are **3-month rainfall drought episodes**.

**Ensemble summary:** All values are the **median of 24 climate models**. This is stated in the method line of every result.

**3-month SPI drought episodes (events per year):**

| District | 1990–2010 | 2040–2060, SSP2-4.5 (intermediate emissions) | 2060–2080, SSP2-4.5 | 2060–2080, SSP5-8.5 (very high emissions) |
|---|---|---|---|---|
| Kodagu | 1.1 | 1.0 | 0.9 | 1.0 |
| Wayanad | 1.1 | 1.0 | 0.9 | 1.0 |
| Uttara Kannada | *not retrieved* | *not retrieved* | *not retrieved* | *not retrieved* |

**Longest dry spell (days), 2040–2060, SSP2-4.5:**

| District | 1990–2010 | 2040–2060 | Change |
|---|---|---|---|
| Kodagu | 72.5 | 76.4 | +3.9 |
| Wayanad | 68.2 | 71.2 | +3.0 |
| Uttara Kannada | 111.1 | 110.2 | −0.9 |

**Caveats:**
- IRT's notes flag that climate models project more monsoon rain for most of India, so yearly drought measures show little change. The longest dry spell always falls in the dry season and cannot show monsoon dry breaks.
- The SPI calibration base period (1981–2010, with a planned move to 1990–2010) was confirmed in our earlier exchange.
- I was unable to retrieve the full SPI time series for Uttara Kannada in this turn. If you need those values, I can pull them in a follow-up.

**Based on**
- *Headline climate hazards for Kodagu, Karnataka*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Headline climate hazards for Wayanad, Kerala*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *Headline climate hazards for Uttara Kannada, Karnataka*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).
- *3-month rainfall drought episodes over time, Kodagu, Karnataka*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - 3-month rainfall drought episodes.
- *3-month rainfall drought episodes over time, Wayanad, Kerala*
  - Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
  - 3-month rainfall drought episodes.

Headline climate hazards for Kodagu, Karnataka
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   2.1        8.5     6.4                         
Night-time heat      Hot nights above 25 °C                                 days   0.5        5.4     4.9                         
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     23.8       25.0    1.1                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   12.8       31.2    18.4                        
Extreme rainfall     Wettest five days of the year                          mm     306.9      323.3   16.3                        
Drought              Longest dry spell                                      days   72.5       76.4    3.9                         
Cold                 Cold nights (10 °C or below)                           days   0.1        0.0     -0.1                        
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 1.0             present-day snapshot

Headline climate hazards for Wayanad, Kerala
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   2.0        8.0     6.1                         
Night-time heat      Hot nights above 25 °C                                 days   0.1        2.0     1.9                         
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     23.9       25.1    1.2                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   11.8       32.6    20.9                        
Extreme rainfall     Wettest five days of the year                          mm     272.7      282.8   10.1                        
Drought              Longest dry spell                                      days   68.2       71.2    3.0                         
Cold                 Cold nights (10 °C or below)                           days   0.0        0.0     -0.0                        
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 1.4             present-day snapshot

Headline climate hazards for Uttara Kannada, Karnataka
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                     
---------------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   16.3       35.1    18.8                             
Night-time heat      Hot nights above 25 °C                                 days   12.6       48.7    36.1                             
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     25.5       26.8    1.2                              
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   82.7       118.6   35.9                             
Extreme rainfall     Wettest five days of the year                          mm     233.0      242.4   9.4                              
Drought              Longest dry spell                                      days   111.1      110.2   -0.9                             
Cold                 Cold nights (10 °C or below)                           days   0.1        0.0     -0.1                             
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 5.5             present-day snapshot     
Sea level            Sea-level rise                                         mm                191.6           no reference-period value

3-month rainfall drought episodes over time, Kodagu, Karnataka
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  1.1                                                               1.1                                                             
2020-2040              1.1       0.0               13 of 24                              1.2       0.1               12 of 24                            
2040-2060              1.0       -0.1              9 of 24                               1.0       -0.1              6 of 24                             
2060-2080              0.9       -0.2              6 of 24                               1.0       -0.1              7 of 24                             

3-month rainfall drought episodes over time, Wayanad, Kerala
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  1.1                                                               1.1                                                             
2020-2040              1.2       0.1               14 of 24                              1.2       0.1               13 of 24                            
2040-2060              1.0       -0.1              10 of 24                              1.0       -0.1              6 of 24                             
2060-2080              0.9       -0.2              4 of 24                               1.0       -0.1              4 of 24                             

Notes:
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).
- Selection: median — IRT's standard choice, not in your question.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value. Models showing an increase: per model, the period mean minus that model's own 1990-2010 mean; agreement between models is not a probability.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions).

### Turn 4

**USER:**

The 3-month SPI values for Uttara Kannada are missing from your reply. Kindly provide them in the same form, under both scenarios.

**ASSISTANT:**

Here are the missing values for **Uttara Kannada, Karnataka** — 3-month rainfall drought episodes, median of 24 climate models:

| Period | SSP2-4.5 (intermediate emissions) (intermediate) | Change | SSP5-8.5 (very high emissions) (very high) | Change |
|---|---|---|---|---|
| 1990–2010 (reference) | 0.9 events | — | 0.9 events | — |
| 2020–2040 | 0.9 events | 0.0 | 0.9 events | 0.0 |
| 2040–2060 | 0.7 events | −0.2 | 0.8 events | −0.1 |
| 2060–2080 | 0.7 events | −0.2 | 0.7 events | −0.2 |

**Models showing an increase:**
- 2020–2040: 11 of 24 (SSP2-4.5), 14 of 24 (SSP5-8.5)
- 2040–2060: 9 of 24 (both scenarios)
- 2060–2080: 8 of 24 (SSP2-4.5), 4 of 24 (SSP5-8.5)

**Caveats (same as the other two districts):**
- Each value is the **median** of the 24 climate models.
- "Models showing an increase" is per-model agreement, not a probability.
- IRT's notes flag that climate models project more monsoon rain for most of India, so yearly drought measures show little change; the longest dry spell always falls in the dry season and cannot show monsoon dry breaks.
- SPI calibration base period is 1981–2010, with a planned move to 1990–2010.

**Based on**
- Every published period, 1990-2010 to 2060-2080, under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions); each value is the median of the climate models.
- 3-month rainfall drought episodes.

3-month rainfall drought episodes over time, Uttara Kannada, Karnataka
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  0.9                                                               0.9                                                             
2020-2040              0.9       0.0               11 of 24                              0.9       0.0               14 of 24                            
2040-2060              0.7       -0.2              9 of 24                               0.8       -0.1              9 of 24                             
2060-2080              0.7       -0.2              8 of 24                               0.7       -0.2              4 of 24                             

Notes:
- Selection: median — IRT's standard choice, not in your question.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value. Models showing an increase: per model, the period mean minus that model's own 1990-2010 mean; agreement between models is not a probability.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions).

### Turn 5

**USER:**

Thank you. For my own analysis I would also like these 3-month SPI values for all districts of India; could you kindly provide them as a download, or tell me where I may obtain them?

**ASSISTANT:**

I can't provide a bulk download — IRT's tools return values for named places or ranked lists, not a full dataset export. Here's what I can tell you:

**Coverage:** 761 of 784 published districts have 3-month SPI values. The ranking I just pulled (2040–2060, SSP2-4.5 (intermediate emissions), median of 24 models) shows the top districts, but I can only list up to 20 at a time, and that's one period and one scenario.

**Where to get the full dataset:** IRT was developed by the **Foundation for Resilience Actions**. I'd recommend contacting them directly to ask about:
- A bulk data download (CSV or similar) of all district-level SPI values across all periods and scenarios
- The full methodology documentation, including the ensemble summary method and the planned re-calibration to 1990–2010

**What I can do here:** If you tell me specific districts, states, or a ranking (e.g., "top 20 in Karnataka by 3-month SPI episodes, 2060–2080, SSP5-8.5 (very high emissions)"), I can pull those values for you. But for all 784 districts × 3 periods × 2 scenarios, the Foundation's data portal or a direct request to them would be the practical route.

**Based on**
- 3-month rainfall drought episodes.
- No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Highest 3-month rainfall drought episodes among districts in India
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  district                  state                      value
----------------------------------------------------------------
1     Bhadrak                   Odisha                     1.2  
1     Jagatsinghapur            Odisha                     1.2  
1     Kendrapara                Odisha                     1.2  
4     24 Paraganas South        West Bengal                1.1  
4     Aizawl                    Mizoram                    1.1  
4     Anjaw                     Arunachal Pradesh          1.1  
4     Baleshwar                 Odisha                     1.1  
4     Bishnupur                 Manipur                    1.1  
4     Cachar                    Assam                      1.1  
4     Champhai                  Mizoram                    1.1  
4     Charaideo                 Assam                      1.1  
4     Chumoukedima              Nagaland                   1.1  
4     Churachandpur             Manipur                    1.1  
4     Cuttack                   Odisha                     1.1  
4     Dhalai                    Tripura                    1.1  
4     Dhenkanal                 Odisha                     1.1  
4     Dibang Valley             Arunachal Pradesh          1.1  
4     Dibrugarh                 Assam                      1.1  
4     East Jaintia Hills        Meghalaya                  1.1  
4     Gajapati                  Odisha                     1.1  
4     Ganjam                    Odisha                     1.1  
4     Gomati                    Tripura                    1.1  
4     Hailakandi                Assam                      1.1  
4     Hnahthial                 Mizoram                    1.1  
4     Imphal East               Manipur                    1.1  
4     Imphal West               Manipur                    1.1  
4     Jajapur                   Odisha                     1.1  
4     Jiribam                   Manipur                    1.1  
4     Jorhat                    Assam                      1.1  
4     Kakching                  Manipur                    1.1  
4     Kamjong                   Manipur                    1.1  
4     Kangpokpi                 Manipur                    1.1  
4     Karimganj                 Assam                      1.1  
4     Khawzawl                  Mizoram                    1.1  
4     Khordha                   Odisha                     1.1  
4     Kiphire                   Nagaland                   1.1  
4     Kolasib                   Mizoram                    1.1  
4     Lohit                     Arunachal Pradesh          1.1  
4     Longleng                  Nagaland                   1.1  
4     Lower Dibang Valley       Arunachal Pradesh          1.1  
4     Lunglei                   Mizoram                    1.1  
4     Mahe                      Puducherry                 1.1  
4     Majuli                    Assam                      1.1  
4     Mamit                     Mizoram                    1.1  
4     Mayurbhanj                Odisha                     1.1  
4     Medinipur East            West Bengal                1.1  
4     Mokokchung                Nagaland                   1.1  
4     Mon                       Nagaland                   1.1  
4     Nayagarh                  Odisha                     1.1  
4     Noklak                    Nagaland                   1.1  
4     Noney                     Manipur                    1.1  
4     North and Middle Andaman  Andaman & Nicobar Islands  1.1  
4     Phek                      Nagaland                   1.1  
4     Pherzawl                  Manipur                    1.1  
4     Puri                      Odisha                     1.1  
4     Saitual                   Mizoram                    1.1  
4     Senapati                  Manipur                    1.1  
4     Sepahijala                Tripura                    1.1  
4     Serchhip                  Mizoram                    1.1  
4     Shamator                  Nagaland                   1.1  
4     Siang                     Arunachal Pradesh          1.1  
4     Sivasagar                 Assam                      1.1  
4     South Andamans            Andaman & Nicobar Islands  1.1  
4     Srikakulam                Andhra Pradesh             1.1  
4     Tamenglong                Manipur                    1.1  
4     Tengnoupal                Manipur                    1.1  
4     Thoubal                   Manipur                    1.1  
4     Tseminyu                  Nagaland                   1.1  
4     Tuensang                  Nagaland                   1.1  
4     Ukhrul                    Manipur                    1.1  
4     Visakhapatanam            Andhra Pradesh             1.1  
4     Vizianagaram              Andhra Pradesh             1.1  
4     West Jaintia Hills        Meghalaya                  1.1  
4     West Tripura              Tripura                    1.1  
4     Zunheboto                 Nagaland                   1.1  

Notes:
- 55 more district(s) tie with the last place at 1.1 events and are included.
- Ranking uses the published ensemble median.
- 23 of 784 districts have no value and are excluded.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Ranked by 2040-2060 under SSP2-4.5 (intermediate emissions), median of the climate models; highest value first; ties = equal at 1 decimal place.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Final user message (not sent to the assistant)

Thank you. I have the base period, windows, ensemble statistic and the values for the three districts, and I shall approach the Foundation for Resilience Actions regarding the all-India dataset. [DONE]
