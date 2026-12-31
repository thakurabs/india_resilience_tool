# Vendor comment: US 15 (Phase 2 User Stories V1.1)

Plain text, ready to paste.

```text
US 15: Legend Click Filtering on Map and Opacity Slider

Tested on dev, 29 Dec 2026, with Hot Days (TX ≥ 30°C), Business as usual, Mid-century. The opacity slider works from 0 to 100%, and clicking a single legend colour selects its locations. Please reopen for the following:

1. A second colour replaces the first instead of adding to it (main issue)

Steps:
1. In the India view, click the lightest yellow in the legend. 94 districts are selected.
2. Click orange.

Expected: 154 districts are selected (94 yellow + 60 orange).
Actual: only the 60 orange districts are selected.
The same happens in the National, Selection-based and User Defined modes, and for blocks. Please keep earlier colours selected, show every active colour as selected in the legend, and remove a colour only when the user clicks it again.

2. Only locations visible on screen are selected

In the India view, clicking orange selects 60 districts. After zooming in 3 times, the same click selects only 13. Please select all matching locations, whatever the zoom or map position.

3. Clearing a colour also removes districts the user selected by hand

Steps:
1. Select Kerala, then Alappuzha and Ernakulam.
2. Click dark red in the legend. Both districts are dark red, and more districts are added.
3. Click dark red again to clear it.

Expected: Alappuzha and Ernakulam stay selected.
Actual: no districts are selected.

4. States stay selected after their districts are removed

When a legend click adds districts from new States, those States stay in Select State(s) after the colour is cleared. Please remove States that were added only by the legend click.

5. Clarification: keep legend clicks within the States the user has selected

With only Telangana selected, one legend click added districts from 4 other States. Please use this rule:
- If the user has selected one or more States, add matching locations from those States only.
- If no State is selected, add matching locations from all of India.
- States added by a legend click should not limit the next click. Only States the user selected should.

6. In Selection-based mode, the colours change after each click

The colour range is recalculated from the new selection, so the districts just selected change colour. For example, after clicking dark red, many of the selected districts turn orange or yellow. Please keep the colour range fixed while the user is selecting from the legend.
```
