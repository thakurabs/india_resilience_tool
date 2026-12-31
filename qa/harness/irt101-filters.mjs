// Read-only capture of the web app's "Select Resilience Filters" panel for the IRT 101 deck (CHG-0950).
// Records every option of each cascading control, picks a worked example, and screenshots the panel.
// Usage: node qa/harness/irt101-filters.mjs <out_dir>
// Writes <out_dir>/filters_options.json, filters_panel.png (clip around the controls), filters_full.png.
import fs from 'node:fs';
import path from 'node:path';
import { withSession, APP_URL } from './lib/session.mjs';

const OUT = process.argv[2];
if (!OUT) throw new Error('usage: node qa/harness/irt101-filters.mjs <out_dir>');
fs.mkdirSync(OUT, { recursive: true });

// Worked example on the slide: each entry is [control, preferred option (string or RegExp)].
const PICKS = [
  ['Risk Domain', 'Heat Risk'],
  ['Metric', /TX\s*≥\s*35/],
  ['Scenario', 'Pessimistic'],
  ['Period', /Late|End/],
  ['Statistic', 'Median'],
  ['Map Mode', /Change/],
];

await withSession(async (page) => {
  await page.goto(APP_URL, { waitUntil: 'networkidle', timeout: 90000 });
  await page.waitForTimeout(2500);
  const btn = (name) => page.getByRole('button', { name, exact: true }).first();
  if (!(await btn('Risk Domain').isVisible().catch(() => false))) {
    await page.getByText(/Select Resilience Filters/i).first().click();
    await page.waitForTimeout(900);
  }
  const result = { app: APP_URL, captured: new Date().toISOString(), controls: [] };
  for (const [name, want] of PICKS) {
    const b = btn(name);
    const entry = { control: name, disabled: await b.isDisabled().catch(() => null) };
    if (entry.disabled) { entry.value = (await b.innerText()).trim(); result.controls.push(entry); continue; }
    await b.click();
    await page.waitForTimeout(700);
    const opts = page.getByRole('option');
    entry.options = (await opts.allInnerTexts()).map((t) => t.trim()).filter(Boolean);
    const target = typeof want === 'string'
      ? opts.filter({ hasText: want }).first()
      : opts.filter({ hasText: want }).first();
    if (await target.count()) { await target.click(); } else { await opts.first().click(); entry.note = 'preferred option not found; picked first'; }
    await page.waitForTimeout(1300);
    entry.value = (await b.innerText()).trim();
    result.controls.push(entry);
  }
  await page.waitForLoadState('networkidle').catch(() => {});
  await page.waitForTimeout(3000);
  // Clip around the six controls (plus the panel heading).
  const boxes = [];
  for (const [name] of PICKS) { const bb = await btn(name).boundingBox(); if (bb) boxes.push(bb); }
  const head = await page.getByText(/Select Resilience Filters/i).first().boundingBox();
  if (head) boxes.push(head);
  const x0 = Math.max(0, Math.min(...boxes.map((b) => b.x)) - 24);
  const y0 = Math.max(0, Math.min(...boxes.map((b) => b.y)) - 24);
  const x1 = Math.max(...boxes.map((b) => b.x + b.width)) + 24;
  const y1 = Math.max(...boxes.map((b) => b.y + b.height)) + 24;
  result.panelClip = { x: Math.round(x0), y: Math.round(y0), width: Math.round(x1 - x0), height: Math.round(y1 - y0) };
  await page.screenshot({ path: path.join(OUT, 'filters_panel.png'), clip: result.panelClip });
  await page.screenshot({ path: path.join(OUT, 'filters_full.png') });
  fs.writeFileSync(path.join(OUT, 'filters_options.json'), JSON.stringify(result, null, 2));
  console.log(JSON.stringify(result, null, 2));
});
