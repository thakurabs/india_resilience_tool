# Vendor comment: US 20 (Phase 2 User Stories V1.1)

Plain text, ready to paste. Follow-up to `read_more_links_vendor_note.md`, retested on dev on 30 December 2026.

```text
US 20: Read the Docs

Thank you. The Risk Domain links are correct for all 15 domains, and the links now open the Resources page. These points are still open:

1. Metric links: these still follow the risk domain, not the metric. For example, Drought Risk > Aridity Index opens 5.3 and should open 5.3.2. Agricultural Risk > TXx opens section 5 and should open 5.1. Please use the "metric" list in read_more_link_map.json for every domain, including the sector-wise ones.

2. Scenario, Period and Map Mode links: Scenario should open 2.1. For Riverine Flood, Scenario and Period should both open 2.4; for Sea Level Rise, both should open 2.5. Map Mode needs a "Read More" link to 2.2.

3. Documentation page: the fixes for section links and the covered heading are on the old page (/dashboard/data/Technical_documentation_IRT.html) only. Please apply both to /technical-documentation/, then redirect the old page there.

4. Dates: the Period pop-up should say 2020-2040, 2040-2060 and 2060-2080. In the Map Mode pop-up, the example sentence "If TXx is 42°C in 2041-2060 and 40°C in baseline, change = +2°C" should say 2040-2060.
```
