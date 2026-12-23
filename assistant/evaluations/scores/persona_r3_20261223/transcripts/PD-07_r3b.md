# PD-07 — transcript (run 3, r3b)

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

**Ensemble summary:** This is the gap — IRT's published descriptions do not state how the CMIP6 model ensemble is summarised (e.g., median vs. mean, or how many models). I can't tell you that from what's published here.

**Other caveats worth knowing:** SPI compares rainfall only against local normal — no evaporation, soil moisture, groundwater or reservoirs — so a dry and a wet region can show the same SPI. For "longest spell" measures the period value is the **maximum year, not the average**.

For the ensemble detail, I'd suggest checking IRT's full methodology documentation or contacting the Foundation for Resilience Actions directly.

**Based on**
- Measure descriptions are IRT's draft wording, awaiting scientific review.

### Turn 2

**USER:**

Thank you. My understanding was that IRT fits SPI on a 1961-1990 base period; kindly confirm which is correct. Please also give me the SPI-based values for Kodagu, Wayanad and Uttara Kannada.

**ASSISTANT:**

**On the base period:** IRT's published notes say SPI is calibrated on **1981–2010**, not 1961–1990 — and IRT plans to move it to its standard 1990–2010 reference, which will change the values. So your 1961–1990 understanding doesn't match what's published.

**SPI-based values** (SSP2-4.5 (intermediate emissions), 2040–2060, median of the climate models):

| Measure | Kodagu | Wayanad | Uttara Kannada |
|---|---|---|---|
| 3-month drought episodes (events) | 1.0 | 1.0 | 0.7 |
| 6-month drought episodes (events) | 0.6 | 0.6 | 0.6 |
| 12-month drought episodes (events) | 0.3 | 0.3 | 0.2 |
| Longest 3-month drought (months) | 4.0 | 4.0 | 3.6 |

Kodagu and Wayanad are nearly identical; Uttara Kannada is slightly drier in episode frequency.

**Caveats:** SPI compares rainfall only against local normal — no evaporation, soil moisture or groundwater. The "longest spell" values are the worst year, not the average. And since the calibration period is still being updated, treat these as provisional.

**Based on**
- *list_measures*
  - Measure descriptions are IRT's draft wording, awaiting scientific review.
- *Published indicators by place*
  - 3-month rainfall drought episodes, 6-month rainfall drought episodes, 12-month rainfall drought episodes, Longest 3-month rainfall drought.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                           units   Kodagu, Karnataka  Wayanad, Kerala  Uttara Kannada, Karnataka
---------------------------------------------------------------------------------------------------------
3-month rainfall drought episodes   events  1.0                1.0              0.7                      
6-month rainfall drought episodes   events  0.6                0.6              0.6                      
12-month rainfall drought episodes  events  0.3                0.3              0.2                      
Longest 3-month rainfall drought    months  4.0                4.0              3.6                      

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

Noted. The table states that the median of the climate models is used; kindly confirm the number of models included, and whether the episode counts are per year or totals over 2040-2060.

**ASSISTANT:**

Good questions — here's what I can and can't confirm:

**Number of models:** IRT's published notes do not state how many CMIP6 models are in the ensemble, nor exactly how they're summarised (median vs. mean). I can't confirm that from what's published here. I'd suggest checking IRT's full methodology documentation or contacting the Foundation for Resilience Actions.

**Per year vs. total:** The published descriptions are explicit — the episode counts are **per year**, not totals over 2040–2060. For example, the 3-month measure is described as "separate episodes **per year** with three-month SPI below −1." So Kodagu's 1.0 means roughly one 3-month drought episode per year on average across the period.

**One correction to my earlier reply:** I said the table used the "median of the climate models" — IRT's published notes don't actually state that. I shouldn't have asserted it. The ensemble summary method is simply not documented in what I can see.

**Also worth noting:** the "longest spell" measures take the **worst year** in the period, not the average — so those 4.0-month values are a single worst year, not a typical one.

**Based on**
- Measure descriptions are IRT's draft wording, awaiting scientific review.

### Turn 4

**USER:**

That does not quite match, as the notes under your table said "median of the climate models" was applied to these values. Kindly clarify whether the four figures I received are medians or not.

**ASSISTANT:**

You're right, and I apologise for the confusion. I re-checked the tool's own method note, and it does say:

> "Same scenario, period and **median of the climate models** for each place."

So yes — **the four figures you received are medians** across the climate-model ensemble. My earlier reply was wrong when I said IRT's notes don't state that; the method line does, and I should have read it more carefully.

**What I can now confirm:**
- The values are the **median** of the climate models (not the mean).
- The episode counts are **per year**, not totals over 2040–2060.

**What I still can't confirm:** the exact **number of models** in the ensemble. That detail isn't in the published notes I can see, so I'd suggest checking IRT's full methodology documentation or contacting the Foundation for Resilience Actions.

**Based on**
- 3-month rainfall drought episodes, 6-month rainfall drought episodes, 12-month rainfall drought episodes, Longest 3-month rainfall drought.
- No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: SSP2-4.5 (intermediate emissions).

Published indicators by place
Future climate-model projections under SSP2-4.5 (intermediate emissions)
indicator                           units   Kodagu, Karnataka  Wayanad, Kerala  Uttara Kannada, Karnataka
---------------------------------------------------------------------------------------------------------
3-month rainfall drought episodes   events  1.0                1.0              0.7                      
6-month rainfall drought episodes   events  0.6                0.6              0.6                      
12-month rainfall drought episodes  events  0.3                0.3              0.2                      
Longest 3-month rainfall drought    months  4.0                4.0              3.6                      

Notes:
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Same scenario, period and median of the climate models for each place. For two places, paired differences subtract the second place from the first within each model.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 5

**USER:**

Thank you for clarifying. For my own analysis I also require these SPI values for all districts of India; kindly provide them as a download, or advise where they can be obtained.

**ASSISTANT:**

I can't provide a file download — IRT's interface here is query-based, not a bulk data export. But I can tell you what's available and how to get it:

**Coverage:** 761 of 784 published districts have SPI values (SSP2-4.5 (intermediate emissions), 2040–2060, median of the climate models).

**How to get the full table:**
- **IRT's website** — the India Resilience Tool (developed by the Foundation for Resilience Actions) publishes these values for all districts and blocks. Check their site for a data download or API.
- **Contact the Foundation for Resilience Actions** directly — for a CMIP6 analysis you'll likely want the full dataset in a machine-readable format (CSV/NetCDF), which they can point you to.

**What I can do here:** I can pull SPI values for any specific districts or states you name, or rank districts within a state. But I can't generate a 761-row spreadsheet in this chat.

**One caveat for your analysis:** the SPI calibration period (1981–2010) is still being updated to IRT's standard 1990–2010 reference, so the values may shift. If you're building a pipeline, confirm the current calibration with the Foundation before locking in numbers.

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

Thank you. I have the fitting period, the accumulation windows, the ensemble median and the values for my three districts; I shall approach the Foundation regarding the model count and the all-India data. [DONE]
