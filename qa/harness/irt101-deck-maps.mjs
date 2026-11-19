// Capture national map screenshots (1990-2010 vs SSP5-8.5 2060-2080) for the IRT 101 deck slide 9 popups.
// Usage: node qa/harness/irt101-deck-maps.mjs docs/presentations/irt_101/assets/maps 0,1,2,3,4
import { withSession, APP_URL } from './lib/session.mjs';
const OUT = process.argv[2];
const which = (process.argv[3] || '0').split(',').map(Number);
const PAIRS = [
  { key: 'txge35', domain: 'Heat Risk', metric: 'Extreme Heat Days (TX ≥ 35°C) (days)' },
  { key: 'twb_max', domain: 'Heat Stress', metric: 'Wet-Bulb Temperature (Annual Max) (°C)' },
  { key: 'r20mm', domain: 'Extreme Rainfall | Flash Flood Risk', metric: 'Very Heavy Precipitation Days (R20mm) (days)' },
  { key: 'spi6', domain: 'Drought Risk', metric: 'SPI6: Count of drought events with SPI < -1 (events)' },
  { key: 'aridity', domain: 'Drought Risk', metric: 'Aridity Index (P/PET) (ratio)' },
];
await withSession(async (page) => {
  const log = [];
  await page.goto(APP_URL, { waitUntil: 'networkidle', timeout: 90000 });
  await page.waitForTimeout(2500);
  const btn = (name) => page.getByRole('button', { name, exact: true }).first();
  const choose = async (name, value) => {
    const b = btn(name);
    if ((await b.innerText()).trim() === value) return 'kept';
    if (await b.isDisabled().catch(() => false)) return 'disabled:' + (await b.innerText()).trim();
    await b.click(); await page.waitForTimeout(600);
    const opt = page.getByRole('option', { name: value, exact: true }).first();
    await opt.click(); await page.waitForTimeout(1200);
    return (await b.innerText()).trim();
  };
  const openFilters = async () => {
    if (!(await btn('Risk Domain').isVisible().catch(() => false))) { await page.getByText(/Select Resilience Filters/i).first().click(); await page.waitForTimeout(900); }
  };
  const closeFilters = async () => {
    if (await btn('Risk Domain').isVisible().catch(() => false)) { await page.getByText(/Select Resilience Filters/i).first().click(); await page.waitForTimeout(900); }
  };
  // collapse the left spatial panel for a wider map
  const collapse = page.getByRole('button', { name: /collapse|hide/i }).first();
  for (const i of which) {
    const p = PAIRS[i];
    for (const [scen, per, tag] of [['Historical', null, 'hist'], ['Pessimistic', 'Late century', 'ssp585_late']]) {
      await openFilters();
      const r = {};
      r.domain = await choose('Risk Domain', p.domain);
      r.metric = await choose('Metric', p.metric);
      r.scenario = await choose('Scenario', scen);
      if (per) r.period = await choose('Period', per); else r.period = (await btn('Period').innerText().catch(()=>'')).trim();
      r.stat = await choose('Statistic', 'Mean');
      r.mode = await choose('Map Mode', 'Absolute value');
      await closeFilters();
      await page.waitForLoadState('networkidle').catch(() => {});
      await page.waitForTimeout(4000);
      r.legend = await page.evaluate(() => { const el = [...document.querySelectorAll('div')].find(d => /^National •/.test(d.innerText||'') && d.innerText.length < 300); return el ? el.innerText.replace(/\n+/g,' | ') : null; });
      await page.evaluate(() => {
        const legend = [...document.querySelectorAll('div')].find(d => /^National •/.test(d.innerText||'') && d.innerText.length < 300);
        const box = legend ? legend.closest('div') : null;
        document.querySelectorAll('button').forEach(b => { const r = b.getBoundingClientRect(); if (r.left >= 345 && r.top > 54 && !(box && box.parentElement && box.parentElement.contains(b))) { b.style.visibility = 'hidden'; let par = b.parentElement; for (let k = 0; k < 2 && par; k++) { const pr = par.getBoundingClientRect(); if (pr.width < 80 && pr.height < 200) par.style.visibility = 'hidden'; par = par.parentElement; } } });
        [...document.querySelectorAll('div')].filter(d => /^(Select Resilience Filters|Resilience Profile)/.test((d.innerText||'').trim())).forEach(d => { const r = d.getBoundingClientRect(); if (r.height < 70 && r.left > 352) d.style.visibility = 'hidden'; });
        if (legend) { const pen = legend.parentElement && legend.parentElement.querySelector('button'); if (pen) pen.style.visibility = 'hidden'; }
      });
      await page.waitForTimeout(300);
      const file = `${OUT}/${p.key}_${tag}.png`;
      await page.screenshot({ path: file, clip: { x: 352, y: 150, width: 920, height: 750 } });
      await page.evaluate(() => document.querySelectorAll('[style*="visibility: hidden"]').forEach(e => e.style.visibility = ''));
      log.push({ pair: p.key, tag, ...r, file });
    }
  }
  console.log(JSON.stringify(log, null, 1));
}, { viewport: { width: 1440, height: 900 } });
