# Vendor comment: US 24 (Phase 2 User Stories V1.1)

Plain text, ready to paste.

```text
US 24: Pin Clustering and Pin States

Tested on dev, 29 Dec 2026, with 28 uploaded sites. Clustering, splitting on zoom, and the Default and Hover states are working. The jump animation when a pin is selected can stay as it is, even though the story asked to remove it.

Please reopen for the following:

1. A site selected from the list can stay hidden inside a cluster (main issue)

Steps:
1. Upload several sites that are close together, e.g. in Mumbai.
2. Click the pin icon next to a site in My Uploaded Coordinates.

Expected: the site's pin is visible and shown as Selected.
Actual: the box with the site's values (Block, District, State, Value, Baseline, Rank) opens, but the map shows only the cluster, not the pin. This happened for 4 of the 5 sites we tried.
Please zoom in until the selected pin separates, or always show the selected pin outside its cluster.

2. The label popup does not work as described

The white name labels show for every unclustered pin all the time, overlap when pins are close, and have no close button. Please show the label only for the selected pin, with the site name, District and State, and a close button. The label currently shows the Block and State, without the District.

3. The box that opens when a pin is selected does not show the site name

It shows the Block, District, State and values, but not which site was selected. Two sites in the same block look identical. Please add the site name at the top of the box.
```
