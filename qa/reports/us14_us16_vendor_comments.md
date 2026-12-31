# Vendor comments: US 14 and US 16 (Phase 2 User Stories V1.1)

Tested on dev.resilience.org.in, 29 December 2026.

## US 14: My Analysis and Resilience Profile Updates

Tested on dev, 29 Dec 2026. Two-decimal values, Hide Columns, top scroller, Heatmap rename, download icons and expand
buttons are working. One point is open:

**State Memory: selections are lost when the user leaves the page and returns.**

Steps:
1. Add 3 districts to My Analysis.
2. Refresh the page, or open the Technical Documentation page and press Back.

Expected: My Portfolio, Compare Portfolio selections and expanded/collapsed sections are as the user left them.

Actual: My Portfolio is empty and the selections are reset. They are kept only when switching tabs or views within the
dashboard.

Please also fix in the Heatmap:
- The titles still say "Portfolio Comparison: Score" and "Risk / Pressure Score". The composite score was removed
  (US 09), so please drop "Score".
- Values on dark red cells are hard to read. Please use light text on dark colours.

## US 16: Saved Analysis

Tested on dev, 29 Dec 2026, with a logged-in account. The Saved Analysis tab, the list details, and the restore of
My Portfolio locations and Compare Portfolio domain, metrics, scenarios and periods are working. Please reopen for the
following:

**1. Reloading a saved analysis restores the wrong Resilience Filters (main issue).**

Steps:
1. With Hot Days (TX ≥ 30°C), Business as usual, Mid-century, Mean and Absolute value selected, add 3 districts to
   My Analysis.
2. Change the filters to Extreme Heat Days (TX ≥ 35°C), Pessimistic, Late century, Median and Change from 1990-2010
   baseline.
3. Click Save Analysis, reload the page and open the saved analysis.

Expected: the filters from step 2.

Actual: the filters from step 1.

Cause: the save request sends only the filters stored with each location when it was added. Please also save the filters
on screen when the user clicks Save, and restore those.

**2. The selected geography is not fully restored.** With 4 districts selected and 3 of them added to My Analysis, only
3 are selected after reload. Please save and restore the current geography selection.

**3. Hidden columns are not restored.** Columns hidden in the Compare Portfolio table are visible again after reload.

**Please confirm:** the system adds text to the name the user enters, e.g. "Test" becomes
"Test - Multi District - 29 Dec, 2026, 11:59 AM". Is this intended? We would prefer to keep the name as entered, since
the list already shows the date and locations.
