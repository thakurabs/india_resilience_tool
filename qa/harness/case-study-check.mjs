// Check a website case study page (docs/artifacts/<name>/index.html or its *_for_website.html) in a browser.
// Reports script errors, sideways overflow, broken images and pointer names at desktop, tablet and phone width, and saves
// full-page screenshots. Reads local files only; no login.
// Usage: node qa/harness/case-study-check.mjs <page.html> <out_dir>
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { chromium } from 'playwright';

const [, , page, out] = process.argv;
if (!page || !out) throw new Error('usage: node qa/harness/case-study-check.mjs <page.html> <out_dir>');
fs.mkdirSync(out, { recursive: true });
const url = pathToFileURL(path.resolve(page)).href;
const browser = await chromium.launch();
let failed = false;
await Promise.all([['desktop', 1440, 900], ['tablet', 768, 1000], ['phone', 375, 800]].map(async ([name, width, height]) => {
  const p = await browser.newPage({ viewport: { width, height } });
  const errors = [];
  p.on('pageerror', (e) => errors.push(e.message));
  await p.goto(url);
  await p.waitForTimeout(1000);
  const last = p.locator('.pair svg').last();
  if (await last.count()) await last.scrollIntoViewIfNeeded(); // starts the one-time animation
  await p.waitForTimeout(4200);
  const state = await p.evaluate(() => ({
    overflow: document.documentElement.scrollWidth - innerWidth,
    broken: [...document.images].filter((i) => !i.naturalWidth).length,
    words: document.querySelector('main').innerText.split(/\s+/).length,
  }));
  let pointed = 0; let unnamed = 0;
  if (name === 'desktop') {
    for (const svg of await p.$$('.pair svg, svg.map')) {
      if (!(await svg.isVisible())) continue; // a figure behind a button; scrolling to it would wait for ever
      await svg.scrollIntoViewIfNeeded();
      const dots = await svg.$$('circle.c');
      for (let i = 0; i < dots.length; i += Math.max(1, Math.floor(dots.length / 30))) {
        const b = await dots[i].boundingBox();
        if (!b || b.y < 60 || b.y > height - 10) continue;
        await p.mouse.move(b.x + b.width / 2, b.y + b.height / 2);
        pointed += 1;
        if (await p.evaluate(() => { const t = document.getElementById('tip'); return t.hidden || !t.textContent || !document.querySelector('circle.hov'); })) unnamed += 1;
      }
    }
    await p.mouse.move(2, 2);
  }
  await p.evaluate(() => scrollTo(0, 0));
  await p.waitForTimeout(300);
  await p.screenshot({ path: path.join(out, `${name}.png`), fullPage: true });
  const bad = errors.length || state.overflow > 0 || state.broken || unnamed;
  if (bad) failed = true;
  console.log(bad ? 'FAIL' : 'ok  ', name, JSON.stringify({ ...state, pointed, unnamed, errors }));
}));
await browser.close();
process.exit(failed ? 1 : 0);
