// Capture the coastal side-by-side for the IRT 101 deck Wins slide (CHG-0925):
// Climate Central Coastal Risk Screening Tool vs the IRT bathtub web map (national run v4),
// same view and settings: 100-year flood + AR6 median SLR (COAST-RP), SSP2-4.5, 2050, connected areas only.
// Usage: node qa/harness/irt101-coastal-compare.mjs <out_dir> [recon]
import { chromium } from 'playwright';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
const OUT = process.argv[2];
const RECON = process.argv[3] === 'recon';
const VIEW = { lon: 86.9, lat: 20.9, zoom: 8 };           // Odisha to the Hooghly mouth
const W = 1400, H = 1000;
const CC = `https://coastal.climatecentral.org/map/${VIEW.zoom}/${VIEW.lon}/${VIEW.lat}/?theme=sea_level_rise&map_type=year`
  + '&basemap=roadmap&contiguous=true&elevation_model=best_available&forecast_year=2050&pathway=ssp2rcp45'
  + '&percentile=p50&return_level=return_level_100&rl_model=coast_rp&slr_model=ipcc_2021_med';
const IRT = pathToFileURL(path.resolve('scratch/coastal/national_india_20261110_v4/webmap/index.html')).href;
const browser = await chromium.launch();
const page = await browser.newPage({ viewport: { width: W, height: H } });
const errs = []; page.on('pageerror', (e) => errs.push(String(e)));
await page.goto(CC, { waitUntil: 'networkidle', timeout: 120000 });
await page.waitForTimeout(8000);
// Hide the US-only cards notice and the Download/Embed/Share buttons; keep the scenario title and legend.
await page.evaluate(() => {
  const hideUp = (needle, levels) => {
    const el = [...document.querySelectorAll('body *')].find((n) => n.children.length === 0 && n.textContent.includes(needle));
    let t = el; for (let i = 0; t && i < levels; i++) t = t.parentElement;
    if (t) t.style.visibility = 'hidden';
    return !!el;
  };
  const card = [...document.querySelectorAll('body *')].filter((n) => n.textContent.includes('available for U.S. locations only'))
    .sort((a, b) => a.textContent.length - b.textContent.length);
  let box = card.find((n) => n.getBoundingClientRect().width > 300);
  // climb to the outer card (the tinted box with the collapse chevron)
  while (box && box.parentElement && box.parentElement.getBoundingClientRect().width < 560) box = box.parentElement;
  if (box) box.style.display = 'none';
  for (const lab of ['Download', 'Embed', 'Share']) {
    const b = [...document.querySelectorAll('button, a')].find((n) => n.textContent.trim() === lab);
    if (b) b.style.visibility = 'hidden';
  }
});
await page.waitForTimeout(500);
await page.screenshot({ path: path.join(OUT, RECON ? 'cc_recon.png' : 'coastal_left_raw.png') });
console.log('CC url', page.url());
if (!RECON) {
  await page.goto(IRT, { waitUntil: 'networkidle', timeout: 120000 });
  await page.evaluate(({ lon, lat, zoom }) => {
    document.querySelector('input[name=method][value=lower]').click();
    [...document.querySelectorAll('#scen button')].find((b) => b.textContent === 'SSP2-4.5').click();
    [...document.querySelectorAll('#year button')].find((b) => b.textContent === '2050').click();
    map.setView([lat, lon], zoom, { animate: false });
    document.getElementById('panel').style.display = 'none';
    document.querySelectorAll('.leaflet-control-layers').forEach((n) => { n.style.display = 'none'; });
  }, VIEW);
  await page.waitForTimeout(6000);
  await page.screenshot({ path: path.join(OUT, 'coastal_right_raw.png') });
}
console.log('errors', errs.length, errs.slice(0, 3));
await browser.close();
