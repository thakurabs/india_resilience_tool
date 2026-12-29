# Vendor comment: US 13 (Phase 2 User Stories V1.1)

Plain text, ready to paste.

```text
US 13: Lat-Long Input from Map by Click

Tested on dev, 29 Dec 2026. Clicking the map fills in the correct Latitude and Longitude, shows a pin, and the location can be added to My Analysis with its custom name. Please make the following changes:

1. Change request: add a separate mode for picking a location on the map

Today, every map click sets the coordinates whenever Coordinate Analysis > Add Coordinates is open. Users are not told this, and a click made while exploring the map replaces the values they entered.

Please add a "Pick on map" button next to the Latitude and Longitude fields:
- It is off by default. When it is off, a map click must not change the coordinates or move the pin.
- When it is on, highlight the button, change the cursor to a crosshair, and show a short message on the map: "Click a location on the map to get its coordinates".
- Each click updates the Latitude, Longitude and pin. The mode stays on, so the user can adjust the point or add several locations.
- It turns off when the user clicks the button again, presses Esc, or leaves Add Coordinates.
- Dragging or zooming the map must not count as a click.

2. The map zooms out when the user clicks while zoomed in

Steps:
1. Open Coordinate Analysis > Add Coordinates and click a location on the map.
2. Zoom in 4 times to find an exact spot.
3. Click that spot.

Expected: the map stays at the same zoom, so the user can check or adjust the location.
Actual: the map zooms back out by 4 levels. The coordinates are correct, but the user has to zoom in again to check or correct them.
Please keep the current zoom if the user is already zoomed in closer.

3. Adding from the box on the map creates a duplicate pin

Steps:
1. Click a location on the map and click Add Coordinate.
2. In the box that opens next to the pin (Block, District, State, Value), click Add to Analysis.

Expected: one pin.
Actual: the same site now has two pins, shown as a cluster of 2.
The Add to Analysis button in the left panel works correctly.

4. No message for a location outside India

Clicking the sea or a neighbouring country does nothing. Please show a short message, such as "Please select a location within India".
```
