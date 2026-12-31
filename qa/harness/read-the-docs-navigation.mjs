/** Check reading-position history and mobile navigation in the offline document. */
import assert from 'node:assert/strict';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { resolve } from 'node:path';
import { chromium } from 'playwright';

const repoRoot = fileURLToPath(new URL('../../', import.meta.url));
const documentUrl = pathToFileURL(resolve(repoRoot, 'india_resilience_tool/app/assets/read_the_docs.html')).href;
const browser = await chromium.launch({ headless: true });

try {
  for (const mobile of [false, true]) {
    const page = await browser.newPage({ viewport: mobile ? { width: 390, height: 844 } : { width: 1440, height: 1000 } });
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.goto(documentUrl);
    await page.evaluate(() => {
      document.addEventListener('click', event => {
        if (event.target.closest('a[href^="#"]')) {
          const reader = matchMedia('(max-width:760px)').matches
            ? document.querySelector('.doc-shell') : document.querySelector('.content-scroll');
          window.irtQaLinkOrigin = { sectionId: document.querySelector('.doc-section.active').dataset.sectionId, top: reader.scrollTop };
        }
      }, true);
    });
    const toggle = page.locator('.mobile-nav-toggle');
    const back = page.getByRole('button', { name: 'Back to previous view' });
    assert.equal(await back.isDisabled(), true);
    assert.equal(await toggle.isVisible(), mobile);

    async function openContents() {
      if (mobile && await toggle.getAttribute('aria-expanded') === 'false') {
        await toggle.click();
      }
    }

    async function readPosition() {
      return page.evaluate(() => {
        const reader = matchMedia('(max-width:760px)').matches
          ? document.querySelector('.doc-shell') : document.querySelector('.content-scroll');
        return { sectionId: document.querySelector('.doc-section.active').dataset.sectionId, top: reader.scrollTop };
      });
    }

    async function checkReturnedTo(position) {
      await page.waitForFunction(expected => {
        const reader = matchMedia('(max-width:760px)').matches
          ? document.querySelector('.doc-shell') : document.querySelector('.content-scroll');
        return document.querySelector('.doc-section.active').dataset.sectionId === expected.sectionId
          && Math.abs(reader.scrollTop - expected.top) < 3;
      }, position, { timeout: 5000 }).catch(async error => {
        throw new Error(`Expected ${JSON.stringify(position)}, got ${JSON.stringify(await readPosition())}: ${error.message}`);
      });
    }

    await openContents();
    await page.locator('a.toc-level-2').filter({ hasText: '5. Individual Metric Definitions' }).click();
    await openContents();
    await page.locator('a.toc-level-4').filter({ hasText: '5.3.2 Aridity' }).click();
    await page.waitForTimeout(800);
    if (mobile) {
      assert.equal(await toggle.getAttribute('aria-expanded'), 'false');
      const headingId = await page.locator('h4').filter({ hasText: '5.3.2 Aridity' }).getAttribute('id');
      await page.waitForFunction(id => Math.abs(document.getElementById(id).getBoundingClientRect().top - document.querySelector('.toc-panel').getBoundingClientRect().bottom) < 3, headingId);
      const headingTop = await page.locator('h4').filter({ hasText: '5.3.2 Aridity' }).evaluate(el => el.getBoundingClientRect().top);
      const panelBottom = await page.locator('.toc-panel').evaluate(el => el.getBoundingClientRect().bottom);
      assert.ok(Math.abs(headingTop - panelBottom) < 3, `Subsection must appear below sticky navigation: heading=${headingTop}, panel=${panelBottom}`);
    }

    const citation = page.locator('.doc-section.active a.citation-ref[href="#ref-allen-1998"]').first();
    await citation.scrollIntoViewIfNeeded();
    await page.waitForTimeout(400);
    const origin = await readPosition();
    await citation.click();
    await page.waitForTimeout(800);
    assert.equal((await readPosition()).sectionId, 'references');
    await openContents();
    const introductionLink = page.locator('a.toc-level-2').filter({ hasText: '1. Introduction and Framing' });
    await introductionLink.scrollIntoViewIfNeeded();
    const references = await readPosition();
    await introductionLink.click();
    await page.waitForTimeout(400);
    await back.click();
    await checkReturnedTo(references);
    await back.click();
    await checkReturnedTo(origin);

    await openContents();
    await page.getByRole('searchbox', { name: 'Search note' }).fill('Hargreaves');
    await page.waitForTimeout(800);
    const searchCitation = page.locator('.content a.citation-ref[href="#ref-hargreaves-1985"]').first();
    await searchCitation.scrollIntoViewIfNeeded();
    await page.waitForTimeout(400);
    await searchCitation.click();
    // Playwright may scroll a link below the sticky menu before clicking it.
    // Capture-phase sampling records the actual view before navigation runs.
    const searchOrigin = await page.evaluate(() => window.irtQaLinkOrigin);
    await page.waitForTimeout(600);
    assert.equal(await page.locator('.content').evaluate(el => el.classList.contains('searching')), false);
    await back.click();
    await checkReturnedTo(searchOrigin);
    assert.equal(await page.getByRole('searchbox', { name: 'Search note' }).inputValue(), 'Hargreaves');
    assert.ok(await page.locator('.search-hit').count() > 0);

    if (mobile) {
      await toggle.focus();
      await page.keyboard.press('Escape');
      assert.equal(await toggle.getAttribute('aria-expanded'), 'false');
      await page.keyboard.press('Enter');
      assert.equal(await toggle.getAttribute('aria-expanded'), 'true');
    }
    assert.deepEqual(errors, []);
    console.log(`PASS: ${mobile ? 'mobile' : 'desktop'} citation return, multi-step history, search restoration and navigation`);
    await page.close();
  }
} finally {
  await browser.close();
}
