// Capture national map screenshots (1990-2010 vs SSP5-8.5 2060-2080) for the IRT 101 deck slide 9 popups.
// Usage: node qa/harness/irt101-deck-maps.mjs docs/presentations/irt_101/assets/maps 0,1,2,3,4,5
// Indexes: 0 txge35, 1 twb_max, 2 r20mm, 3 r95ptot, 4 spi6, 5 aridity
import { withSession, APP_URL } from './lib/session.mjs';
const OUT = process.argv[2];
const which = (process.argv[3] || '0').split(',').map(Number);
const PAIRS = [
  { key: 'txge35', domain: 'Heat Risk', metric: 'Extreme Heat Days (TX ≥ 35°C) (days)' },
  { key: 'twb_max', domain: 'Heat Stress', metric: 'Wet-Bulb Temperature (Annual Max) (°C)' },
  { key: 'r20mm', domain: 'Extreme Rainfall | Flash Flood Risk', metric: 'Very Heavy Precipitation Days (R20mm) (days)' },
  { key: 'r95ptot', domain: 'Extreme Rainfall | Flash Flood Risk', metric: 'Very Wet Day Contribution (R95pTOT) (%)' },
  { key: 'spi6', domain: 'Drought Risk', metric: 'SPI6: Count of drought events with SPI < -1 (events)' },
  // UNEP aridity classes (arid <0.2, semi-arid <0.5, dry sub-humid <0.65, humid), plus a 1.0 split.
  // Min/max are 0.07/6.18 because the app only accepts values inside the data range, and values
  // above the maximum are left uncoloured (they would look like missing data).
  { key: 'aridity', domain: 'Drought Risk', metric: 'Aridity Index (P/PET) (ratio)', custom: ['0.07', '0.2', '0.5', '0.65', '1', '6.18'] },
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
      if (p.custom) {
        const labels = ['Minimum value', 'Divider 1 value', 'Divider 2 value', 'Divider 3 value', 'Divider 4 value', 'Maximum value'];
        const current = async () => page.evaluate((ls) => ls.map(l => (document.querySelector(`input[aria-label="${l}"]`) || {}).value ?? null), labels);
        let vals = await current();
        const setMode = async (mode) => {
          await page.getByRole('button', { name: 'Open legend settings' }).click(); await page.waitForTimeout(800);
          await page.locator(`input[value="${mode}"]`).check(); await page.waitForTimeout(400);
          await page.getByRole('button', { name: 'Apply Settings' }).click(); await page.waitForTimeout(1800);
        };
        r.legendBeforeSet = (await current()).join(' | ');
        if (vals[0] === null) { await setMode('custom'); vals = await current(); }
        if (vals[0] === null) { await setMode('automatic'); await setMode('custom'); vals = await current(); }
        if (vals[0] === null) throw new Error('User Defined legend inputs did not appear');
        if (vals.join('|') !== p.custom.join('|')) {
          for (let k = 0; k < labels.length; k++) {
            const inp = page.locator(`input[aria-label="${labels[k]}"]`);
            await inp.fill(p.custom[k]); await inp.press('Enter'); await page.waitForTimeout(500);
          }
          const apply = page.getByRole('button', { name: 'Apply', exact: true }).first();
          if (await apply.isVisible().catch(() => false)) { await apply.click(); }
          await page.waitForTimeout(2500);
        }
        r.customLegend = (await current()).join(' | ');
        r.legendColours = await page.evaluate(() => {
          const title = [...document.querySelectorAll('div')].find(d => /^National •/.test(d.innerText||'') && d.innerText.length < 600);
          let box = title; for (let k = 0; k < 4 && box && !box.querySelector('input'); k++) box = box.parentElement;
          if (!box) return [];
          const seen = [];
          box.querySelectorAll('*').forEach(e => { const cs = getComputedStyle(e); const bg = cs.backgroundColor; const r = e.getBoundingClientRect();
            if (bg && bg !== 'rgba(0, 0, 0, 0)' && r.height > 2 && r.height < 16 && r.width > 2) seen.push([Math.round(r.left), bg]); });
          return seen.sort((a, b) => a[0] - b[0]).map(x => x[1]);
        });
      }
      await page.waitForLoadState('networkidle').catch(() => {});
      await page.waitForTimeout(4000);
      r.legend = await page.evaluate(() => { const el = [...document.querySelectorAll('div')].find(d => /^National •/.test(d.innerText||'') && d.innerText.length < 300); return el ? el.innerText.replace(/\n+/g,' | ') : null; });
      await page.evaluate(() => {
        const legend = [...document.querySelectorAll('div')].find(d => /^National •/.test(d.innerText||'') && d.innerText.length < 300);
        const box = legend ? legend.closest('div') : null;
        document.querySelectorAll('button').forEach(b => { const r = b.getBoundingClientRect(); if (r.left >= 345 && r.top > 54 && !(box && box.parentElement && box.parentElement.contains(b))) { b.style.visibility = 'hidden'; let par = b.parentElement; for (let k = 0; k < 2 && par; k++) { const pr = par.getBoundingClientRect(); if (pr.width < 80 && pr.height < 200) par.style.visibility = 'hidden'; par = par.parentElement; } } });
        [...document.querySelectorAll('div')].filter(d => /^(Select Resilience Filters|Resilience Profile)/.test((d.innerText||'').trim())).forEach(d => { const r = d.getBoundingClientRect(); if (r.height < 70 && r.left > 352) d.style.visibility = 'hidden'; });
        if (legend) { const pen = legend.parentElement && legend.parentElement.querySelector('button'); if (pen) pen.style.visibility = 'hidden'; }
        if (document.querySelector('input[aria-label="Minimum value"]')) {
          // User Defined legends are always in edit mode: hide the whole box, keep only the title line.
          let lb = legend; for (let k = 0; k < 4 && lb && !lb.querySelector('input'); k++) lb = lb.parentElement;
          if (lb) {
            lb.style.visibility = 'hidden';
            const leaf = [...lb.querySelectorAll('*')].find(e => e.children.length === 0 && /^National •/.test((e.textContent || '').trim()));
            if (leaf) { leaf.style.visibility = 'visible'; leaf.style.background = 'rgba(245,242,234,0.92)'; leaf.style.padding = '4px 8px'; leaf.style.borderRadius = '6px'; }
          }
        }
      });
      await page.waitForTimeout(300);
      const file = `${OUT}/${p.key}_${tag}.png`;
      await page.screenshot({ path: file, clip: { x: 352, y: 150, width: 920, height: 750 } });
      await page.evaluate(() => document.querySelectorAll('[style*="visibility"]').forEach(e => { e.style.visibility = ''; }));
      log.push({ pair: p.key, tag, ...r, file });
    }
  }
  console.log(JSON.stringify(log, null, 1));
}, { viewport: { width: 1440, height: 900 } });
