# Vendor comment: US 11 (Phase 2 User Stories V1.1)

Plain text, ready to paste.

```text
US 11: Photon-Based Place Search

Tested on dev, 29 Dec 2026, with about 60 place names. Partial names, India-only results, speed, and resolving a place to its State, District and Block are working well. Please reopen for the following:

1. Places are not ranked by importance (main issue)

- "Hitech City": the first result is a road in Coimbatore, Tamil Nadu. The Hyderabad suburb (HITEC City) is not listed.
- "T Nagar": the Chennai locality is not listed. It appears only for "Thyagaraya Nagar".
- "IISc Bangalore": only staff quarters and a medical school are listed, not the main campus. "Indian Institute of Science" does find it.
- "Dharavi" and "Nampally": most of the 5 results are stations, stops or duplicates.

Please rank cities, towns, villages, suburbs, localities and administrative areas above roads, stations, bus stops and shops, and remove near-duplicates. Requesting more results from Photon and re-ranking them before showing the top 5 may help. Please also add common short names such as Hitech City, T Nagar and IISc.

2. Exact matches are buried in Administrative Units

Steps: search "Manda" (a block in Prayagraj, Uttar Pradesh).
Expected: the block Manda is listed first.
Actual: it is not listed. 20 other blocks containing "manda" are shown instead.
"Dhar" (block in Madhya Pradesh) has the same problem, and "Rampur" lists Balrampur first.
Please show exact matches first, then names that start with the text, then other matches, and apply the 20-result limit after sorting.

3. Place results are hard to tell apart

The second line repeats the place name and is cut off before the city and State, e.g. "Gachibowli, Ward 105 Gachibowli, Serilinga...". Please show only the locality or city and the State, e.g. "Serilingampalle, Telangana". Please also show the type (Suburb, Village, Station) instead of "Place" for every result.

4. No message when nothing is found

Searching "zzzzqq" shows nothing at all. Please show "No results found".

5. Keyboard selection does not work

The arrow keys and Enter do not select a result. Please support them.

Please confirm: is Photon running on a self-hosted instance in the IRT cloud, and not on the public demo service? How often will its OpenStreetMap data be updated?
```
