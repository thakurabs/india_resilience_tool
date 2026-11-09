import test from 'node:test';
import assert from 'node:assert/strict';
import { cpSync, existsSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { chromium } from 'playwright';
import { collectUiEvidence, readPanelBaseline, readVisibleSurface, startUiObservation } from '../lib/ui-evidence.mjs';
import { createCampaign, runPrompt, runUiInspection } from '../lib/campaign.mjs';
import { loadConfiguration } from '../lib/config.mjs';
import { hashFile } from '../lib/canonical.mjs';
import { startSimulator } from '../lib/simulator.mjs';
import { observeResponse } from '../lib/browser.mjs';
import { verifyEvidenceFiles } from '../lib/review.mjs';

const root = resolve(new URL('..', import.meta.url).pathname);
const selectors = loadConfiguration(root).targets.selectors;
const base = `<main data-testid="active-conversation" data-conversation-id="C1"><div data-role="user">Test question</div><div data-role="assistant"><p>Current response</p></div></main><textarea></textarea><button type="submit">Send</button><span data-testid="quota">9 / 10</span>`;
const output = () => mkdtempSync(join(tmpdir(), 'cravis-ui-'));

async function withPage(html, fn) {
  const browser = await chromium.launch({ headless: true });
  const page = await browser.newPage({ acceptDownloads: true });
  try { await page.setContent(html); return await fn(page); } finally { await browser.close(); }
}

test('visible evidence excludes hidden/auth/form content and active HTML while preserving exposed SQL', async () => {
  await withPage(`<article><p>Visible evidence</p><pre>SELECT value\nFROM public.data;</pre><input value="password-secret"><textarea>private-field</textarea><p hidden>hidden-secret</p><details><summary>Closed</summary><p>collapsed-secret</p></details><a onclick="evil()" href="https://example.org/source?token=secret#fragment">Source</a><script>/* script-secret */</script><p>Contact user@example.com</p></article>`, async (page) => {
    const capture = await readVisibleSurface(page.locator('article'));
    const serialized = JSON.stringify(capture);
    for (const secret of ['password-secret', 'private-field', 'hidden-secret', 'collapsed-secret', 'script-secret', 'onclick', 'token=secret', 'user@example.com']) assert.ok(!serialized.includes(secret), secret);
    assert.match(capture.text, /SELECT value\nFROM public.data/);
    assert.equal(capture.links[0].href, 'https://example.org/source');
    const bounded = await readVisibleSurface(page.locator('article'), { maxTextChars: 10 });
    assert.equal(bounded.truncated, true);
    await assert.rejects(() => readVisibleSurface(page.locator('article'), { maxTextChars: 100001 }), /Invalid UI capture limit/);
  });
});

test('capture expands disclosures, preserves rounding and duplicate rows, and cannot click Send', async () => {
  await withPage(`${base}<aside data-testid="results-panel"><table><tr><td>A</td><td>0.9</td></tr><tr><td>A</td><td>0.9</td></tr></table><button type="button" aria-expanded="false" id="sql-control">Show SQL</button><pre hidden id="query">SELECT value FROM public.data;</pre></aside>`, async (page) => {
    await page.evaluate(() => {
      document.querySelector('#sql-control').onclick = () => { document.querySelector('#query').hidden = false; document.querySelector('#sql-control').setAttribute('aria-expanded', 'true'); };
      document.querySelector('[type=submit]').onclick = () => { globalThis.sent = true; };
    });
    const baseline = await readPanelBaseline(page, selectors);
    const capture = await collectUiEvidence(page, selectors, { outputRoot: output(), promptId: 'P01', baselinePanels: baseline, limits: { settleMs: 10 } });
    assert.equal(capture.guard.unchanged, true);
    assert.ok(capture.snapshots.some((s) => s.text.includes('SELECT value FROM public.data;')));
    assert.equal(capture.snapshots.find((s) => s.kind === 'response').association, 'current_response');
    const panel = capture.snapshots.find((s) => s.kind === 'panel-0-initial');
    assert.equal(panel.association, 'unchanged_since_before_send');
    assert.deepEqual(panel.tables[0].rows, [['A', '0.9'], ['A', '0.9']]);
    assert.equal(await page.evaluate(() => !!globalThis.sent), false);
    const dangerous = { ...selectors, evidence: { ...selectors.evidence, sqlToggle: 'button[type=submit]', resultsPanel: 'body' } };
    const rejected = await collectUiEvidence(page, dangerous, { outputRoot: output(), promptId: 'P02', limits: { settleMs: 10 } });
    assert.match(rejected.warnings.join(' '), /Unsafe capture control/);
    assert.equal(await page.evaluate(() => !!globalThis.sent), false);
  });
});

test('missing panels and repeated pagination remain explicit; resource bounds do not assert completeness', async () => {
  await withPage(base, async (page) => {
    const missing = await collectUiEvidence(page, selectors, { outputRoot: output(), promptId: 'P01', limits: { settleMs: 10 } });
    assert.match(missing.warnings.join(' '), /results panel not observable/);
    assert.equal(missing.coverage.exhaustive, false);
    await page.evaluate(() => {
      const panel = document.createElement('aside'); panel.dataset.testid = 'results-panel';
      panel.innerHTML = '<table><tr><td>duplicate page</td></tr></table><button type="button" aria-label="Next page">Next</button>';
      document.body.append(panel);
    });
    const repeated = await collectUiEvidence(page, selectors, { outputRoot: output(), promptId: 'P02', limits: { settleMs: 10, pageTimeoutMs: 30, maxScreenshots: 1 } });
    assert.match(repeated.warnings.join(' '), /did not expose different rows/);
    assert.equal(repeated.actions.filter((a) => a.label === 'next table page').length, 1);
    const bounded = await collectUiEvidence(page, selectors, { outputRoot: output(), promptId: 'P03', limits: { settleMs: 10, maxPages: 1 } });
    assert.match(bounded.warnings.join(' '), /resource limit/);
  });
});

test('quota or last-message drift stops inspection without silently continuing', async () => {
  await withPage(`${base}<aside data-testid="results-panel"><button type="button" id="drift">Show SQL</button></aside>`, async (page) => {
    await page.evaluate(() => { document.querySelector('#drift').onclick = () => { document.querySelector('[data-testid=quota]').textContent = '8 / 10'; }; });
    const capture = await collectUiEvidence(page, selectors, { outputRoot: output(), promptId: 'P01', limits: { settleMs: 10 } });
    assert.equal(capture.guard.unchanged, false);
    assert.match(capture.warnings.join(' '), /changed during evidence capture/);
    assert.equal(capture.actions.length, 1);
  });
});

test('partial responses and transient status/panel events survive a timeout', async () => {
  await withPage(`${base}<aside data-testid="results-panel">Old panel</aside><div aria-busy="true">Working</div>`, async (page) => {
    const baseline = await readPanelBaseline(page, selectors);
    const observer = startUiObservation(page, selectors, { baselinePanels: baseline, limits: { settleMs: 10, maxEvents: 2 } });
    await page.evaluate(() => {
      const answer = document.querySelector('[data-role=assistant]');
      answer.innerHTML = '<p>Partial substantive answer</p><span role="status">Resolving location</span>';
      setTimeout(() => { answer.querySelector('[role=status]').textContent = 'Reading data'; document.querySelector('aside').innerHTML = '<table><tr><td>New data</td></tr></table>'; }, 80);
      setTimeout(() => { answer.querySelector('[role=status]').textContent = 'Formatting results'; }, 160);
    });
    const result = await observeResponse(page, selectors, 0, { timeoutMs: 300, stableMs: 30, pollMs: 10 });
    const timeline = await observer.stop();
    assert.equal(result.outcome, 'timed_out');
    assert.equal(result.signals.busySeen, true);
    assert.match(result.responseText, /Partial substantive answer/);
    assert.match(result.responseHtml, /Partial substantive answer/);
    assert.ok(timeline.events.length <= 2);
    assert.ok(timeline.dropped > 0);
    assert.ok(timeline.firstPanelVisualAt !== null);
  });
});

test('campaign simulation captures external panels, all table pages, SQL, map tooltips, downloads and hashes', async () => {
  const fixture = output();
  cpSync(join(root, 'config'), join(fixture, 'config'), { recursive: true });
  const config = loadConfiguration(fixture);
  const simulator = await startSimulator();
  try {
    const { paths } = createCampaign(fixture, 'ui-campaign', config, { simulation: true, targetUrl: simulator.origin });
    const result = await runPrompt({ root: fixture, campaignId: 'ui-campaign', promptId: 'P01', confirmer: async () => 'SEND P01', browserOptions: { observation: { timeoutMs: 5000, stableMs: 500, pollMs: 50 } } });
    assert.equal(result.outcome, 'completed_automatic');
    const evidence = JSON.parse(readFileSync(join(paths.evidence, 'P01.json'), 'utf8'));
    const capture = JSON.parse(readFileSync(join(paths.root, evidence.uiEvidence.path), 'utf8'));
    assert.equal(capture.guard.unchanged, true);
    assert.equal(capture.guard.quotaBefore.current, 9);
    assert.ok(capture.snapshots.some((s) => s.kind === 'response-expanded' && s.text.includes('Read the synthetic index')));
    assert.ok(capture.snapshots.some((s) => s.kind.endsWith('mapTab') && s.text.includes('Low 0 — High 1')));
    assert.ok(capture.snapshots.some((s) => s.kind.endsWith('tooltip') && s.text.includes('District 1: 0.886')));
    assert.ok(capture.snapshots.some((s) => s.text.includes('SELECT district_name')));
    const pages = capture.snapshots.filter((s) => s.kind.includes('table-page'));
    assert.equal(pages.length, 4);
    const rows = pages.flatMap((s) => s.tables[0].rows.filter((row) => row[0].startsWith('District ')));
    assert.equal(rows.length, 33);
    assert.ok(capture.snapshots.find((s) => s.kind === 'panel-0-initial').association.startsWith('new_or_changed'));
    const downloaded = capture.downloads.find((d) => d.status === 'saved');
    assert.ok(downloaded);
    const csv = readFileSync(join(paths.evidence, 'P01-ui/downloads', downloaded.generatedName), 'utf8');
    assert.match(csv, /District 1,0.886/);
    assert.equal(csv.trim().split('\n').length, 34);
    assert.equal(capture.observation.firstPanelVisualAt !== null, true);
    const manifest = JSON.parse(readFileSync(paths.evidenceManifest, 'utf8'));
    assert.ok(manifest.some((e) => e.mediaType === 'image/png'));
    assert.ok(manifest.some((e) => e.mediaType === 'text/csv'));
    verifyEvidenceFiles(paths.evidenceManifest);
    const csvEntry = manifest.find((e) => e.mediaType === 'text/csv');
    assert.equal(hashFile(join(paths.root, csvEntry.path)), csvEntry.sha256);
    writeFileSync(join(paths.root, csvEntry.path), 'mutated');
    assert.throws(() => verifyEvidenceFiles(paths.evidenceManifest), /hash mismatch/);
    const ledger = readFileSync(paths.ledger, 'utf8').trim().split('\n').map(JSON.parse);
    assert.equal(ledger.filter((e) => e.state === 'click_dispatched').length, 1);
  } finally { await simulator.close(); }
});

test('existing-conversation inspection creates no campaign, send ledger or prompt submission', async () => {
  const fixture = output();
  cpSync(join(root, 'config'), join(fixture, 'config'), { recursive: true });
  const simulator = await startSimulator();
  try {
    const summary = await runUiInspection({ root: fixture, inspectionId: 'existing', simulation: true, simulatorOrigin: simulator.origin });
    assert.equal(summary.promptSubmissions, 0);
    assert.equal(summary.guard.unchanged, true);
    assert.equal(summary.guard.quotaBefore.current, 10);
    assert.equal(summary.guard.quotaAfter.current, 10);
    const inspectionRoot = join(fixture, 'runs/existing');
    assert.equal(existsSync(join(inspectionRoot, 'send-ledger.jsonl')), false);
    assert.equal(existsSync(join(inspectionRoot, 'campaign.json')), false);
    const capture = JSON.parse(readFileSync(join(inspectionRoot, summary.path), 'utf8'));
    assert.equal(capture.baselinePanels, null);
    assert.equal(capture.snapshots.find((s) => s.kind === 'panel-0-initial').association, 'baseline_unavailable');
    assert.match(capture.snapshots.find((s) => s.kind === 'conversation').text, /Welcome/);
    await assert.rejects(() => runUiInspection({ root: fixture, inspectionId: 'existing', simulation: true, simulatorOrigin: simulator.origin }), /already exists/);
  } finally { await simulator.close(); }
});

test('file evidence verification refuses traversal and incomplete records', () => {
  const directory = output();
  const manifest = join(directory, 'evidence-manifest.json');
  writeFileSync(manifest, JSON.stringify([{ id: 'escape', present: true, verifyFileHash: true, path: '../escape', sha256: 'x' }]));
  assert.throws(() => verifyEvidenceFiles(manifest), /outside/);
  writeFileSync(manifest, JSON.stringify([{ id: 'incomplete', verifyFileHash: true }]));
  assert.throws(() => verifyEvidenceFiles(manifest), /Incomplete/);
});
