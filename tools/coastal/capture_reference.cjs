/** Capture the public Paradip map for qualitative comparison; no tile scraping. */
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const { chromium } = require('playwright');

async function main() {
  const directory = process.argv[2];
  if (!directory || process.argv.length !== 3) {
    throw new Error('Usage: node tools/coastal/capture_reference.cjs <study-directory>');
  }
  const root = path.resolve(directory);
  const study = JSON.parse(fs.readFileSync(path.join(root, 'study.json'), 'utf8'));
  const output = path.join(root, 'reference');
  if (fs.existsSync(output)) throw new Error(`Refusing to overwrite ${output}`);
  const browser = await chromium.launch({ headless: true });
  try {
    const viewport = { width: 1440, height: 1000 };
    const page = await browser.newPage({ viewport });
    await page.goto(study.reference.map_url, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await page.getByText('Select a scenario', { exact: true }).waitFor({ timeout: 30000 });
    await page.waitForFunction(() => document.body.innerText.includes('A 100-year flood in 2050')
      && document.body.innerText.includes('unchecked heat-trapping pollution'), null, { timeout: 20000 });
    const expected = new URL(study.reference.map_url);
    // Scenario labels can update before the flood layer finishes. Do not accept
    // an image of the loading veil or a partially rendered map as a reference.
    await page.waitForFunction(() => {
      const visible = el => {
        const r = el.getBoundingClientRect(), s = getComputedStyle(el);
        return r.width > 0 && r.height > 0 && r.bottom > 0 && r.right > 0
          && r.top < innerHeight && r.left < innerWidth && s.visibility !== 'hidden'
          && s.display !== 'none' && Number(s.opacity) > 0;
      };
      const loading = [...document.querySelectorAll('[class]')].some(el =>
        /(^|[-_\s])(loader|loading|spinner)([-_\s]|$)/i.test(el.getAttribute('class'))
        && visible(el));
      const loadingImage = [...document.images].some(el => /load/i.test(el.alt) && visible(el));
      const tiles = [...document.images].filter(el => el.src.includes('earthengine-legacy/maps/') && visible(el));
      const map = document.querySelector('.gm-style');
      if (!map || loading || loadingImage || !tiles.length) return false;
      const r = map.getBoundingClientRect();
      const centre = document.elementFromPoint(r.left + r.width/2, r.top + r.height/2);
      return centre?.closest('.gm-style') && tiles.every(el => el.complete && el.naturalWidth > 0);
    }, null, { timeout: 45000 });
    await page.waitForTimeout(1000);
    const actual = new URL(page.url());
    for (const key of ['forecast_year', 'pathway', 'percentile', 'return_level', 'rl_model',
      'slr_model', 'contiguous', 'elevation_model', 'mapType', 'theme', 'x', 'y', 'z']) {
      if (actual.searchParams.get(key) !== expected.searchParams.get(key)) {
        throw new Error(`Map changed ${key} from ${expected.searchParams.get(key)} to ${actual.searchParams.get(key)}; do not accept this reference`);
      }
    }
    const loadedMapImages = await page.locator('img').evaluateAll(images => images.filter(el =>
      el.src.includes('earthengine-legacy/maps/') && el.complete && el.naturalWidth > 0).length);
    fs.mkdirSync(output);
    const filename = path.join(output, 'climate_central.png');
    await page.screenshot({ path: filename, fullPage: false });
    const capture = {
      captured_utc: new Date().toISOString(),
      reference_url: study.reference.map_url,
      actual_url: page.url(),
      scenario_verified: true,
      map_render_verified: true,
      loaded_map_images: loadedMapImages,
      displayed_scenario: 'A 100-year flood in 2050',
      displayed_pathway: 'unchecked heat-trapping pollution',
      viewport,
      browser_version: browser.version(),
      playwright_version: require('playwright/package.json').version,
      image_sha256: crypto.createHash('sha256').update(fs.readFileSync(filename)).digest('hex'),
      georeferenced: false,
      numeric_flood_raster: false,
      comparison: 'Qualitative extent reference only; includes basemap, labels and UI; no pixel-area or depth inference',
      attribution: 'Climate Central Coastal Risk Finder; Google Maps attribution retained in image',
      scientific_validation: false,
    };
    fs.writeFileSync(path.join(output, 'capture.json'), JSON.stringify(capture, null, 2) + '\n');
    console.log(JSON.stringify(capture, null, 2));
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error.message); process.exitCode = 1; });
