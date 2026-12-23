# PD-07 — transcript (run 4, r4a)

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

Here's how IRT computes its SPI-based drought numbers:

**Fitting period** — The Standardised Precipitation Index compares each month's rainfall with a gamma distribution fitted, for each calendar month and timescale (3, 6 or 12 months), on the 1990–2010 baseline; the fitted distribution is kept unchanged for the future periods.

**Accumulation windows** — IRT publishes SPI at three timescales: 3-month, 6-month and 12-month.

**Ensemble summary** — For each place, scenario and period, IRT takes the middle value of the climate models' results; half the models give a higher value and half a lower one. Models without a valid value are left out, so the number of models behind a value can be fewer than 24 for some measures.

Citations: IRT's Technical Guidance Note, §5.3.3, A.3 (SPI fitting) and §4.3, §5.3.2, §5.4.4 (ensemble median) — irt.resilience.org.in/technical-documentation.

One caveat for your CMIP6 work: IRT reports the median of its model set, not the full ensemble distribution, so you can't recover spread or individual model values from IRT's published numbers.

**Based on**
- *explain_term*
  - Source: IRT's Technical Guidance Note, §5.3.3, A.3 (irt.resilience.org.in/technical-documentation)
- *explain_term*
  - Source: IRT's Technical Guidance Note, §4.3, §5.3.2, §5.4.4 (irt.resilience.org.in/technical-documentation)

### Turn 2

**USER:**

I had understood that IRT fits SPI on a 1961-1990 base period. Kindly confirm which is correct, and state how many models enter the SPI median.

**ASSISTANT:**

The 1990–2010 base period is correct, not 1961–1990. IRT's SPI gamma distribution is fitted, for each calendar month and timescale (3, 6 or 12 months), on the 1990–2010 baseline, and that fitted distribution is kept unchanged for the future periods. 1990–2010 is IRT's historical baseline throughout — the climate models' simulation of those years.

On the model count: IRT takes the median of the climate models' results, and models without a valid value are left out, so the number of models behind a value can be fewer than 24 for some measures. IRT does not publish a fixed count for SPI specifically — the Technical Guidance Note gives the details (§4.3; aridity §5.3.2).

Citations: IRT's Technical Guidance Note, §5.3.3, A.3 (SPI fitting) and §2.2, §5.1 (baseline) — irt.resilience.org.in/technical-documentation.

**Based on**
- Source: IRT's Technical Guidance Note, §2.2, §5.1 (irt.resilience.org.in/technical-documentation)

### Turn 3

**USER:**

Thank you. Kindly provide the SPI-based drought values for Kodagu, Wayanad and Uttara Kannada.

**ASSISTANT:**

Here are the SPI-based drought values for the three districts, for 2040–2060 under intermediate emissions (SSP2-4.5), median of the climate models:

| SPI measure | Units | Kodagu | Wayanad | Uttara Kannada |
|---|---|---|---|---|
| 3-month drought episodes | events | 1.0 | 1.0 | 0.7 |
| Longest 3-month drought | months | 4.0 | 4.0 | 3.6 |
| 6-month drought episodes | events | 0.6 | 0.6 | 0.6 |
| Longest 6-month drought | months | 5.6 | 5.9 | 5.3 |

Kodagu and Wayanad are nearly identical on the 3-month measures; Wayanad has the longest 6-month drought (5.9 months).

Two notes:
- IRT also publishes 12-month SPI measures (episodes and longest spell) if you want the full set.
- IRT's standard choice was used here (2040–2060, intermediate emissions (SSP2-4.5)); say the word if you'd rather see very high emissions (SSP5-8.5) or the end-of-century period.

**Based on**
- *Headline climate hazards for Kodagu, Karnataka*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Headline climate hazards for Wayanad, Kerala*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Headline climate hazards for Uttara Kannada, Karnataka*
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Published indicators by place*
  - 3-month rainfall drought episodes, Longest 3-month rainfall drought, 6-month rainfall drought episodes, Longest 6-month rainfall drought.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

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

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                          units   Kodagu, Karnataka  Wayanad, Kerala  Uttara Kannada, Karnataka
--------------------------------------------------------------------------------------------------------
3-month rainfall drought episodes  events  1.0                1.0              0.7                      
Longest 3-month rainfall drought   months  4.0                4.0              3.6                      
6-month rainfall drought episodes  events  0.6                0.6              0.6                      
Longest 6-month rainfall drought   months  5.6                5.9              5.3                      

Notes:
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 4

**USER:**

Thank you. For my own analysis, kindly provide these SPI values for all districts of India in a downloadable form, or advise where I may obtain them.

**ASSISTANT:**

I can't generate a downloadable file, and IRT doesn't publish a bulk data download — its published values are the district and block figures you see in the tool, not a dataset file. What IRT does not publish includes values below block level and years after 2080, but the all-India district SPI values themselves are within what it does publish.

What I can do here is list the SPI values for all Indian districts in a table you can copy into a spreadsheet. IRT publishes four SPI measures (3-month, 6-month and 12-month episodes and longest spells); tell me which one(s) you want and I'll rank all districts on it.

For your own CMIP6 analysis, the better route is the underlying source: IRT's values are the median of the climate-model simulations, and the Technical Guidance Note (irt.resilience.org.in/technical-documentation) describes the data and method. If you need the full ensemble or raw model output rather than IRT's medians, you'd go to the model data directly (e.g. CMIP6 via ESGF) and apply the same SPI fitting IRT describes.

Which SPI measure(s) would you like me to list across all districts?

**Based on**
- Source: IRT's Technical Guidance Note, §1, §2.2 (irt.resilience.org.in/technical-documentation)

### Turn 5

**USER:**

Kindly list the 3-month drought episodes for all districts, under the same scenario and period.

**ASSISTANT:**

I can list up to 20 districts at a time, and the all-India ranking is long (761 of 784 published districts have values). Here are the top 20 by 3-month drought episodes, for 2040–2060 under intermediate emissions (SSP2-4.5), median of the climate models:

| Rank | District | State | Episodes (events) |
|---|---|---|---|
| 1 | Bhadrak | Odisha | 1.2 |
| 1 | Jagatsinghapur | Odisha | 1.2 |
| 1 | Kendrapara | Odisha | 1.2 |
| 4 | 24 Paraganas South | West Bengal | 1.1 |
| 4 | Aizawl | Mizoram | 1.1 |
| 4 | Anjaw | Arunachal Pradesh | 1.1 |
| 4 | Baleshwar | Odisha | 1.1 |
| 4 | Bishnupur | Manipur | 1.1 |
| 4 | Cachar | Assam | 1.1 |
| 4 | Champhai | Mizoram | 1.1 |
| 4 | Charaideo | Assam | 1.1 |
| 4 | Chumoukedima | Nagaland | 1.1 |
| 4 | Churachandpur | Manipur | 1.1 |
| 4 | Cuttack | Odisha | 1.1 |
| 4 | Dhalai | Tripura | 1.1 |
| 4 | Dhenkanal | Odisha | 1.1 |
| 4 | Dibang Valley | Arunachal Pradesh | 1.1 |
| 4 | Dibrugarh | Assam | 1.1 |
| 4 | East Jaintia Hills | Meghalaya | 1.1 |
| 4 | Gajapati | Odisha | 1.1 |

Note: 55 more districts tie at 1.1 events, so this is a top-20 slice, not the full list.

For your analysis, a full all-India table isn't something I can output here (it's capped at 20 rows per list, and IRT doesn't publish a bulk download). The practical route is the Technical Guidance Note (irt.resilience.org.in/technical-documentation), which describes the data and method, or the underlying CMIP6 model data directly if you need the full ensemble.

Want me to list a specific state's districts, or the next 20 in the ranking?

**Based on**
- 3-month rainfall drought episodes.
- No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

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

Thank you. I now have the method details, the correction on the base period, the values for the three districts and a clear answer on all-India access. [DONE]
