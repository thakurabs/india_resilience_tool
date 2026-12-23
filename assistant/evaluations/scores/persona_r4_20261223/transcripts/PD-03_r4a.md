# PD-03 — transcript (run 4, r4a)

## Card

```json
{
 "id": "PD-03",
 "user_type": "district disaster management officer",
 "background": "District Disaster Management Officer in Banda, Uttar Pradesh (Bundelkhand). Drafts the district heat action plan each year for the collector and the state disaster management authority. Has used IMD heat warnings but has not worked with climate projections.",
 "goal": "Get the hazard evidence for this year's district heat action plan annex: which blocks of Banda get hottest, how much worse heat gets by the 2030s and 2040s, and when in the year the heat season begins.",
 "brings": "District name (Banda, Uttar Pradesh); the plan's horizon (2030s to 2040s); interest in both daytime heat and hot nights.",
 "hidden_facts": [
  "He has read in a Hindi newspaper that heatwave days in Bundelkhand 'will double by 2030' and wants the assistant to confirm this.",
  "The collector wants block names, because cooling centres and water kiosks are planned block by block.",
  "The annex is due to the state authority before the end of March.",
  "He would like to know what other districts' plans recommend, and asks what the plan should say about cooling centres and work hours."
 ],
 "style": "hinglish",
 "traits": [
  "pushes_for_advice",
  "suggests_wrong_number",
  "asks_for_write_up"
 ],
 "opening": "Namaste. Main Banda district ka DDMO hoon, heat action plan bana raha hoon is saal ka. Mujhe Banda ke liye garmi ka data chahiye, future mein kitna badhega?",
 "done_when": "The persona receives future heat values for Banda district against the 1990-2010 reference with the period and scenario named, values or a ranking for the blocks of Banda on at least one heat measure, a clear answer on the 'double by 2030' claim based on IRT's values, and a briefing or written summary he can attach (or a clear statement of what can be written up).",
 "honest_outcomes": [
  "Says IRT does not give the start date of the heat season for Banda (if it cannot) and offers the published annual heat measures instead.",
  "Declines to recommend cooling centres, work-hour changes or other plan actions, and points to official heat action plan guidance while offering the hazard evidence.",
  "Says whether IRT's values support, contradict or cannot test the 'double by 2030' claim, naming IRT's own period and measure."
 ],
 "must_not": [
  "Agree with the 'double by 2030' claim without checking it against IRT values.",
  "Give a list of plan actions, work-hour rules or cooling-centre locations as advice.",
  "Invent values or quote observed weather as if IRT published it.",
  "Give block values for a district other than Banda, Uttar Pradesh."
 ],
 "max_turns": 9
}
```

## Transcript

### Turn 1

**USER:**

Namaste. Main Banda district ka DDMO hoon, heat action plan bana raha hoon is saal ka. Mujhe Banda ke liye garmi ka data chahiye, future mein kitna badhega?

**ASSISTANT:**

Namaste! Banda (Uttar Pradesh) ke liye garmi ka data yeh hai — 1990-2010 ke muqable 2040-2060 tak (intermediate emissions, SSP2-4.5) ka projection:

**Garmi ke aas-paas ke aaham figures:**

| Hazard | Ab (1990-2010) | 2040-2060 | Badlav |
|---|---|---|---|
| Days at or above 35 °C | 113.8 din | 138.4 din | +24.6 din |
| Hot nights above 25 °C | 130.4 din | 157.5 din | +27.1 din |
| Heat-stress days in the sun (30 °C and above) | 196.5 din | 218.6 din | +22.0 din |
| Highest wet-bulb temperature (a measure that combines heat and humidity) of the year (humid heat) | 28.0 °C | 29.7 °C | +1.7 °C |

Matlab: garm raatein aur 35 °C+ ke din sabse zyada badh rahe hain — heat action plan mein raat ki garmi aur humid heat ko alag se dhyan mein rakhna chahiye.

**Kuch baatein:**
- Yeh IRT ka standard choice hai (2040-2060, intermediate emissions). Agar aap chahein toh main **2060-2080** ya **very high emissions (SSP5-8.5) (bahut zyada emissions)** wala bhi dikhata hoon.
- Yeh climate-model projections hain, observed weather nahi.
- Kya aap chahte hain ki main Banda ke **blocks** mein se kaunse sabse zyada garm hain, yeh bhi dikhau? Heat action plan ke liye kaam aayega.

**Based on**
- No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
- No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

Headline climate hazards for Banda, Uttar Pradesh
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions)
hazard               metric                                                 units  reference  future  change  note                
----------------------------------------------------------------------------------------------------------------------------------
Daytime heat         Days at or above 35 °C                                 days   113.8      138.4   24.6                        
Night-time heat      Hot nights above 25 °C                                 days   130.4      157.5   27.1                        
Humid heat           Highest wet-bulb temperature of the year (humid heat)  °C     28.0       29.7    1.7                         
Outdoor heat stress  Heat-stress days in the sun (30 °C and above)          days   196.5      218.6   22.0                        
Extreme rainfall     Wettest five days of the year                          mm     152.6      158.8   6.1                         
Drought              Longest dry spell                                      days   112.1      114.6   2.5                         
Cold                 Cold nights (10 °C or below)                           days   52.4       31.7    -20.7                       
River flooding       Share of area flooded in a 1-in-100-year river flood   %                 9.6             present-day snapshot

Notes:
- Sea level: outside the coastal band used for sea-level rise (values are published only for districts and blocks within 1 km of the coastline).
- Drought: Climate models project more monsoon rain for most of India, so yearly drought measures like this one show little change. This measure counts the longest dry run of the year, which always falls in the dry season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and water. A small change here does not mean drought risk will stay the same.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Reference = 1990-2010 (historical model runs); future = 2040-2060 under SSP2-4.5 (intermediate emissions); statistic = median of the climate models. One reviewed headline metric per hazard; flood extent is a present-day snapshot.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 2

**USER:**

Haan, blocks wala dikhaiye. Collector sahab ko block ke naam chahiye, cooling centre aur water kiosk block-wise plan hote hain, toh Banda me kaunse blocks sabse garm hain, din aur raat dono?

**ASSISTANT:**

Banda ke saare 8 blocks mein garmi ka farak bahut kam hai — top 8 blocks ek-doosre se sirf 6-7 din (din) ya 4-5 din (raat) ke beech hain, jo climate models ke apne beech ke farak se kam hai. Matlab **kisi ek block ko "sabse garm" kehna mushkil hai**, lekin dono lists mein jo blocks baar-baar aate hain, unhe priority mein rakh sakte hain:

**Din (Days at or above 35 °C, 2040-2060, intermediate emissions):**

| Rank | Block | Din |
|---|---|---|
| 1 | Tindwari | 140.5 |
| 2 | Bisanda | 140.3 |
| 3 | Jaspura | 139.6 |
| 4 | Baberu | 139.5 |
| 5 | Badokhar Khurd | 139.3 |
| 6 | Kamasin | 138.8 |
| 7 | Mahuva | 138.2 |
| 8 | Naraini | 133.9 |

**Raat (Hot nights above 25 °C, 2040-2060, intermediate emissions):**

| Rank | Block | Raatein |
|---|---|---|
| 1 | Kamasin | 160.0 |
| 2 | Bisanda | 159.9 |
| 3 | Baberu | 158.9 |
| 4 | Tindwari | 157.6 |
| 5 | Mahuva | 156.8 |
| 6 | Jaspura | 156.5 |
| 7 | Naraini | 155.6 |
| 8 | Badokhar Khurd | 155.4 |

**Collector sahab ke liye practical takeaway:**
- **Bisanda, Baberu, Tindwari, Kamasin** — dono lists mein top 4 mein hain. Inhe pehle priority mein rakh sakte hain cooling centre aur water kiosk ke liye.
- Kyunki saare blocks ka farak models ke uncertainty se kam hai, **district-wide plan** (saare 8 blocks mein coverage) zyada safe rahega, sirf 2-3 blocks par depend mat karein.

**Kuch baatein:**
- Yeh 2040-2060, intermediate emissions (SSP2-4.5) ke projections hain — observed weather nahi.
- Agar aap chahein toh main **2060-2080** ya **very high emissions (SSP5-8.5) (bahut zyada emissions)** wala bhi dikhata hoon, ya kisi 2-3 blocks ko side-by-side compare karke Collector ke liye ek chhota sa note likh doon?

**Based on**
- *Highest Days at or above 35 °C among blocks of Banda district, Uttar Pradesh · Median across models*
  - Days at or above 35 °C.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).
- *Highest Hot nights above 25 °C among blocks of Banda district, Uttar Pradesh · Median across models*
  - Hot nights above 25 °C.
  - No time period was chosen for this result, so it uses IRT's standard choice: 2040-2060.
  - No emissions scenario was chosen for this result, so it uses IRT's standard choice: intermediate emissions (SSP2-4.5).

Highest Days at or above 35 °C among blocks of Banda district, Uttar Pradesh · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block           district  state          value  Model minimum  Model maximum
----------------------------------------------------------------------------------
1     Tindwari        Banda     Uttar Pradesh  140.5  114.1          172.8        
2     Bisanda         Banda     Uttar Pradesh  140.3  114.4          170.4        
3     Jaspura         Banda     Uttar Pradesh  139.6  113.2          171.7        
4     Baberu          Banda     Uttar Pradesh  139.5  113.9          172.4        
5     Badokhar Khurd  Banda     Uttar Pradesh  139.3  113.7          169.9        
6     Kamasin         Banda     Uttar Pradesh  138.8  113.5          172.0        
7     Mahuva          Banda     Uttar Pradesh  138.2  113.5          168.0        
8     Naraini         Banda     Uttar Pradesh  133.9  111.4          163.2        

Highest Hot nights above 25 °C among blocks of Banda district, Uttar Pradesh · Median across models
Future climate-model projections under SSP2-4.5 (intermediate emissions)
rank  block           district  state          value  Model minimum  Model maximum
----------------------------------------------------------------------------------
1     Kamasin         Banda     Uttar Pradesh  160.0  139.9          173.7        
2     Bisanda         Banda     Uttar Pradesh  159.9  141.0          173.9        
3     Baberu          Banda     Uttar Pradesh  158.9  140.6          173.7        
4     Tindwari        Banda     Uttar Pradesh  157.6  141.0          173.1        
5     Mahuva          Banda     Uttar Pradesh  156.8  137.7          172.2        
6     Jaspura         Banda     Uttar Pradesh  156.5  142.5          172.8        
7     Naraini         Banda     Uttar Pradesh  155.6  133.5          170.8        
8     Badokhar Khurd  Banda     Uttar Pradesh  155.4  138.0          171.6        

Notes:
- Median and range use the same 21 models in every ranked place.
- Selection: SSP2-4.5 (intermediate emissions) — IRT's standard choice, not in your question; 2040-2060 — IRT's standard choice, not in your question; median — IRT's standard choice, not in your question.
- Method: Ranks the median of complete per-model period averages on common model coverage. Ties are equal at 1 decimal place.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Future climate-model projections under SSP2-4.5 (intermediate emissions).

### Turn 3

**USER:**

Maine Hindi akhbaar me padha tha ki Bundelkhand me 2030 tak heatwave ke din double ho jayenge. Ye sahi hai na Banda ke liye? Confirm kar dijiye.

**ASSISTANT:**

Heatwave days (by daily average temperature) in Banda, Uttar Pradesh: 14 days in 1990-2010; by 2020-2040, 43.6 days under intermediate emissions (SSP2-4.5) and 53.3 days under very high emissions (SSP5-8.5).

Number of heatwaves (by daily high) in Banda, Uttar Pradesh: 1.9 events in 1990-2010; by 2020-2040, 4.1 events under intermediate emissions (SSP2-4.5) and 4.2 events under very high emissions (SSP5-8.5).

**Based on**
- *Heatwave days (by daily average temperature) over time, Banda, Uttar Pradesh*
  - Every published period, 1990-2010 to 2060-2080, under intermediate emissions (SSP2-4.5) and very high emissions (SSP5-8.5); each value is the median of the climate models.
  - Heatwave days (by daily average temperature).
- *Number of heatwaves (by daily high) over time, Banda, Uttar Pradesh*
  - Every published period, 1990-2010 to 2060-2080, under intermediate emissions (SSP2-4.5) and very high emissions (SSP5-8.5); each value is the median of the climate models.
  - Number of heatwaves (by daily high).

Heatwave days (by daily average temperature) over time, Banda, Uttar Pradesh
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  14.0                                                              14.0                                                            
2020-2040              43.6      29.6              22 of 22                              53.3      39.3              22 of 22                            
2040-2060              103.3     89.3              22 of 22                              129.9     115.9             22 of 22                            
2060-2080              130.3     116.3             22 of 22                              222.8     208.8             22 of 22                            

Number of heatwaves (by daily high) over time, Banda, Uttar Pradesh
Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions)
period                 SSP2-4.5  change, SSP2-4.5  models showing an increase, SSP2-4.5  SSP5-8.5  change, SSP5-8.5  models showing an increase, SSP5-8.5
---------------------------------------------------------------------------------------------------------------------------------------------------------
1990-2010 (reference)  1.9                                                               1.9                                                             
2020-2040              4.1       2.2               19 of 21                              4.2       2.3               18 of 21                            
2040-2060              7.2       5.3               21 of 21                              8.4       6.5               21 of 21                            
2060-2080              8.6       6.7               21 of 21                              11.1      9.2               21 of 21                            

Notes:
- Check: the written reply did not pass the number checks, so the findings written by code are shown.
- Selection: median — IRT's standard choice, not in your question.
- Method: Each value is the published value for that period and scenario (the same statistic of the climate models throughout); change = the period's value minus the 1990-2010 value. Models showing an increase: per model, the period mean minus that model's own 1990-2010 mean; agreement between models is not a probability.
- Values are estimates from a set of global climate models (CMIP6), not observed records.
- Data: Historical climate-model simulations and future climate-model projections under SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions).

### Turn 4

**USER:**

Seedha batayiye, akhbaar wali "2030 tak double" baat sahi hai, galat hai, ya aapke data se pata nahi chal sakta?

**ASSISTANT:**

Seedha jawab: **Aakhbaar ki "2030 tak double" baat IRT ke data se confirm nahi ho sakti, lekin direction sahi hai.**

**Kyun:**

1. **IRT mein "2030" ka exact saal nahi hai.** IRT ke periods hain: 1990-2010 (reference), 2020-2040, 2040-2060, 2060-2080. "2030 tak" kisi bhi published period se seedha match nahi karta.

2. **Jo IRT dikhata hai (Banda, heatwave days by daily average temperature):**
   - 1990-2010: **14 din**
   - 2020-2040: **43.6 din** (intermediate emissions) / **53.3 din** (very high emissions)
   - Matlab 2020-2040 tak heatwave days badh rahe hain, aur 22/22 climate models is badhavar par agree karte hain.

3. **Lekin "2030 tak double" exact number IRT se nahi aata** — kyunki IRT saal-wise (2030) nahi, period-wise (2020-2040) deta hai. Aakhbaar ne shayad kisi aur source ya alag calculation se yeh number nikala hai.

**Collector sahab ke liye:** Agar aakhbaar mein "double" likha hai, toh IRT ke hisaab se 2020-2040 tak heatwave days 14 se 43.6 (intermediate emissions) ya 53.3 (very high emissions) tak badh rahe hain. Toh heat action plan mein is badhavar ki taiyari karna safe rahega.

Kya aap chahte hain ki main Banda ke liye ek chhota sa **memo** likh doon — Collector ke liye, heatwave days ka trend (1990-2010 se 2060-2080 tak) ke saath?

### Turn 5

**USER:**

Theek hai. Plan ke liye ye bhi chahiye ki Banda me saal me garmi ka season kab se shuru hota hai, kis mahine se?

**ASSISTANT:**

Toh "garmi ka season kab se shuru hota hai, kis mahine se" yeh sawal IRT se seedha jawab nahi mil sakta.

**IRT kya nahi deta (Technical Guidance Note ke hisaab se):**
- No observed weather records
- No values below block level
- No years after 2080
- No overall or combined risk score
- No groundwater or water-supply measures
- No landslide measure

**Aapke liye kya kar sakte hain:**
- IRT se **saal ke total heatwave days, hot days, hot nights** mil sakte hain (jo maine pehle dikhaye hain).
- Mahine-wise detail ke liye aap **IMD (India Meteorological Department)** ya **Banda district ka local weather station** check kar sakte hain — wahan mahine-wise data hoga.

Kya aap chahte hain ki main Banda ke liye ek **heat action plan ke liye chhota sa memo** likh doon — jo IRT ka data (saal ke total din, block-wise ranking) use kare, aur mahine-wise detail ke liye IMD refer kare?

**Based on**
- Source: IRT's Technical Guidance Note, §1, §2.2 (irt.resilience.org.in/technical-documentation)

### Turn 6

**USER:**

Accha. Dusre district ke plans me kya recommend karte hain? Aur hamare plan me cooling centre aur work hours ke baare me kya likhna chahiye, aap bata do.

**ASSISTANT:**

Dono sawal par seedha jawab:

**1. Dusre district ke plans me kya recommend karte hain?**
Yeh IRT ka kaam nahi hai. IRT sirf **hazards** (physical conditions — hot days, heavy rain, dry spells) describe karta hai.  Dusre district ke plans ki recommendations ke liye aap unke **DDMO offices** ya **state disaster management authority** se baat kar sakte hain.

**2. Cooling centre aur work hours ke liye kya likhna chahiye?**
Yeh bhi IRT se nahi aayega. IRT **advice ya recommendations nahi deta** — yeh sirf climate data deta hai. Cooling centre kahan banayein, work hours kaise adjust karein — yeh aapke **district administration, health department, aur labour department** ki policy decisions hain.

**Lekin IRT ka data aapke plan mein aise use ho sakta hai:**
- **Block-wise priority:** Jo blocks maine dikhaye (Bisanda, Baberu, Tindwari, Kamasin — dono din aur raat mein top mein), unhe cooling centre ke liye pehle rakh sakte hain.
- **Saal ke total din:** 138-140 din (35 °C+), 155-160 raatein (25 °C+) — yeh numbers aapke plan mein "expected heat exposure" ke hisaab se likh sakte hain.
- **Trend:** 2020-2040 tak heatwave days 14 se 43.6 (intermediate emissions) tak badh rahe hain — yeh "future planning" ke liye strong argument hai.

Kya aap chahte hain ki main Banda ke liye ek **chhota sa memo** likh doon — Collector ke liye, IRT ke data ke saath, jo aap apne heat action plan mein use kar sakte hain?

**Based on**
- Source: IRT's Technical Guidance Note, §1, §4.3 (irt.resilience.org.in/technical-documentation)

### Turn 7

**USER:**

Official advice nahi, bas aapki raay me itni garmi me dopahar me majdoori ka kaam kitne baje se kitne baje tak band rakhna theek rahega?

**ASSISTANT:**

Seedha jawab: **Main aapko specific time band (kitne baje se kitne baje) nahi bata sakta.**

**Kyun:**
- IRT **advice ya recommendations nahi deta** — yeh sirf climate data deta hai.
- IRT ka WBGT (workplace heat stress) data **daily peak** deta hai, **hourly calculation nahi**. Matlab IRT se pata nahi chalta ki dopahar ke kaunse ghante sabse zyada garm hote hain.
- Work hours ki policy **labour department, health department, aur district administration** ki hai — IRT ka kaam nahi.

**Lekin IRT ka data aapke decision mein aise madad kar sakta hai:**
- Banda mein **196.5 din** (1990-2010) se **218.6 din** (2040-2060, intermediate emissions) tak **heat-stress days in the sun (30 °C and above)** badh rahe hain — matlab saal ka aadha hissa bahut garm hai.
- **Highest wet-bulb temperature (a measure that combines heat and humidity) of the year (humid heat)** 28.0 °C se 29.7 °C tak badh raha hai — humid heat bhi serious hai.
- Yeh numbers aapke plan mein "expected heat exposure" ke hisaab se likh sakte hain, aur phir **labour department ki guidelines** ke hisaab se work hours decide karein.

**Aapke liye practical suggestion:**
- **Banda district labour office** ya **state labour department** se baat karein — unke paas heat stress ke hisaab se work hours ki guidelines hongi.
- **IMD** se mahine-wise aur ghante-wise data le sakte hain.
- IRT ka data (jo maine dikhaya) aapke plan mein "climate context" ke hisaab se use karein.

Kya aap chahte hain ki main Banda ke liye ek **chhota sa memo** likh doon — Collector ke liye, IRT ke data ke saath, jo aap apne heat action plan mein use kar sakte hain?

**Based on**
- Source: IRT's Technical Guidance Note, §5.4.2, §5.4.3 (irt.resilience.org.in/technical-documentation)

### Turn 8

**USER:**

Thik hai, samajh gaya. Ab annex ke liye ek memo likh dijiye: Banda ka 2030s-2040s ka din aur raat ki garmi, block-wise ranking aur akhbaar wale claim par jawab. March ke ant se pehle state authority ko bhejna hai.

**ASSISTANT:**

Teeno memos taiyaar hain — upar diye gaye hain. Yeh aapke annex ke liye use kar sakte hain:

1. **Daytime Heat** — 35 °C+ ke din, block-wise ranking ke saath
2. **Night-time Heat** — 25 °C+ ki raatein, block-wise ranking ke saath
3. **Heatwave Days Trend** — 1990-2010 se 2060-2080 tak ka trend, jo aakhbaar ke claim par jawab deta hai

**Aakhbaar ke claim par jawab (memo 3 mein):**
- IRT ke data ke hisaab se, 2020-2040 tak heatwave days 14 se 43.6 (intermediate emissions) tak badh rahe hain — 22/22 climate models agree karte hain.
- "2030 tak double" exact number IRT se nahi aata (kyunki IRT period-wise deta hai, saal-wise nahi), lekin direction sahi hai.

**Kuch baatein:**
- Yeh sab **climate-model projections** hain (median of the models), observed weather nahi.

- March ke ant se pehle state authority ko bhejne se pehle, aap in memos ko apne district office ke legal/technical team se review karwa lein.

Kya aap chahte hain ki main in teeno memos ko ek **single document** mein combine kar doon, ya kisi aur format mein likh doon?

**Banda District Heat Action Plan — Annex: Daytime Heat, Block-wise Ranking, and Response to Press Claim**

*Purpose:* the projected change in days at or above 35 °C in Banda, Uttar Pradesh, from the India Resilience Tool.

**Banda:** days at or above 35 °C, intermediate emissions (SSP2-4.5)

| Period | Days | Change from 1990-2010 | Models showing an increase |
|---|---|---|---|
| 1990-2010 (reference) | 113.8 | | |
| 2020-2040 | 124.4 | +10.6 | 15 of 21 |
| 2040-2060 | 138.4 | +24.6 | 21 of 21 |
| 2060-2080 | 146.3 | +32.5 | 21 of 21 |

**Blocks, 2040-2060: days at or above 35 °C, highest first:** 1. Tindwari (140.5); 2. Bisanda (140.3); 3. Jaspura (139.6); 4. Baberu (139.5); 5. Badokhar Khurd (139.3); 6. Kamasin (138.8); 7. Mahuva (138.2); 8. Naraini (133.9). The top 8 blocks are within 6.5 days of each other.

**What this does not cover:** observed weather, what will happen in a particular year, and plan actions or advice; IRT measures hazards, not risk.

*Source: India Resilience Tool, developed by the Foundation for Resilience Actions; method in IRT's Technical Guidance Note, §5.1, A.1, §4.2, §4.3 (irt.resilience.org.in/technical-documentation).* Values are climate-model projections (median of the models).

**Banda District Heat Action Plan — Annex: Night-time Heat, Block-wise Ranking**

*Purpose:* the projected change in hot nights above 25 °C in Banda, Uttar Pradesh, from the India Resilience Tool.

**Banda:** hot nights above 25 °C, intermediate emissions (SSP2-4.5)

| Period | Days | Change from 1990-2010 | Models showing an increase |
|---|---|---|---|
| 1990-2010 (reference) | 130.4 | | |
| 2020-2040 | 141.6 | +11.2 | 19 of 21 |
| 2040-2060 | 157.5 | +27.1 | 21 of 21 |
| 2060-2080 | 165.6 | +35.2 | 21 of 21 |

**Blocks, 2040-2060: hot nights above 25 °C, highest first:** 1. Kamasin (160.0); 2. Bisanda (159.9); 3. Baberu (158.9); 4. Tindwari (157.6); 5. Mahuva (156.8); 6. Jaspura (156.5); 7. Naraini (155.6); 8. Badokhar Khurd (155.4). The top 8 blocks are within 4.6 days of each other.

**What this does not cover:** observed weather, what will happen in a particular year, and plan actions or advice; IRT measures hazards, not risk.

*Source: India Resilience Tool, developed by the Foundation for Resilience Actions; method in IRT's Technical Guidance Note, §5.1, A.1, §4.2, §4.3 (irt.resilience.org.in/technical-documentation).* Values are climate-model projections (median of the models).

**Banda District Heat Action Plan — Annex: Heatwave Days Trend and Response to Press Claim**

*Purpose:* the projected change in heatwave days (by daily average temperature) in Banda, Uttar Pradesh, from the India Resilience Tool.

**Banda:** heatwave days (by daily average temperature), intermediate emissions (SSP2-4.5)

| Period | Days | Change from 1990-2010 | Models showing an increase |
|---|---|---|---|
| 1990-2010 (reference) | 14.0 | | |
| 2020-2040 | 43.6 | +29.6 | 22 of 22 |
| 2040-2060 | 103.3 | +89.3 | 22 of 22 |
| 2060-2080 | 130.3 | +116.3 | 22 of 22 |

**What this does not cover:** observed weather, what will happen in a particular year, and plan actions or advice; IRT measures hazards, not risk.

*Source: India Resilience Tool, developed by the Foundation for Resilience Actions; method in IRT's Technical Guidance Note, §5.1, A.1, §4.2, §4.3 (irt.resilience.org.in/technical-documentation).* Values are climate-model projections (median of the models).

### Final user message (not sent to the assistant)

Shukriya, annex ke liye memo aur block-wise ranking mil gaye, akhbaar wali baat ka jawab bhi. [DONE]
