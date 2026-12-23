import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { cpSync, existsSync, mkdtempSync, readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { chromium } from 'playwright';
import { attachContentCollector, observeResponse, readClientSettings, runRecon } from '../lib/browser.mjs';
import { createCampaign, resolveConversationTarget, runDomInspection, runPrompt } from '../lib/campaign.mjs';
import { findPrompt, loadConfiguration, selectorsFor, validateProbeConfig } from '../lib/config.mjs';
import { buildObservationSheet, describeSql, extractPlan, extractProcessingSteps, extractSqlStatements } from '../lib/observations.mjs';
import { collectUiEvidence, readPanelBaseline, startUiObservation } from '../lib/ui-evidence.mjs';
import { startSimulator } from '../lib/simulator.mjs';

const root = resolve(new URL('..', import.meta.url).pathname);
const config = loadConfiguration(root);
const live = selectorsFor(config, false);
const output = () => mkdtempSync(join(tmpdir(), 'cravis-probe-'));

// Mirrors the structure recorded from the signed-in page on 2026-11-09: no test hooks, a
// sidebar inside <main>, a plain-text "Processing Steps" heading, a copy button per finished
// answer, and a results panel anchored by its "Switch Message" button. All content is synthetic.
const answerBlock = (body, done = true) => `<div class="mui-0"><div class="mui-ns9irh"><div><div><p>Processing Steps </p></div><div class="steps"><div><p>Finding data sources</p></div><div><p>Querying the database</p></div></div></div><div class="mui-1rxp91b">${body}</div>${done ? '<div><button type="button" aria-label="Copy Message"></button></div>' : ''}</div></div>`;
const livePage = ({ conversation = true, quota = '9/10' } = {}) => `<main>
 <div class="drawer"><button type="button" aria-label="History">History</button><ul><div role="button"><p aria-label="Synthetic earlier question">Synthetic earlier question</p></div></ul><div><p>${quota}</p></div><div><button type="button" aria-label="Add dataset"></button></div><p>Limit resets on 29 Nov</p></div>
 <div class="chat"><div class="mui-wac1tu">${conversation ? `<div class="mui-1xp68mo"><p>Synthetic earlier question</p></div>${answerBlock('<p>Data action plan</p><p>I will use the synthetic index.</p><p>Assumption: higher means more risk.</p><p>Proceeding now.</p><p>Done. District 1 leads.</p>')}` : ''}</div>
  <form><textarea aria-label="Ask"></textarea><textarea aria-hidden="true" readonly style="visibility:hidden;position:absolute"></textarea><button type="button" aria-label="Send message"></button></form></div>
 <div class="results"><div class="panel"><div class="content"><div id="data-table-result-container"><table><thead><tr><th>District</th><th>Value</th></tr></thead><tbody><tr><td>District 1</td><td>0.9</td></tr></tbody></table></div>
   <div><p id="sql-toggle">Expand SQL script</p></div><div id="sql" hidden><pre><code>SELECT district_name, "heat risk value" AS v
FROM risk_index_data.heat_risk_index
WHERE state_name = 'X'
ORDER BY v DESC</code></pre></div></div>
  <div class="header"><div><div><button type="button" aria-label="Switch Message"></button></div></div><div><div role="tablist"><button type="button" role="tab" aria-selected="false">Map</button><button type="button" role="tab" aria-selected="true">Data</button></div></div></div></div></div>
</main>
<script>
 globalThis.sent = 0;
 document.querySelector('#sql-toggle').onclick = (e) => { document.querySelector('#sql').hidden = false; e.target.textContent = 'Collapse SQL script'; };
 document.querySelector('[aria-label="Send message"]').onclick = () => {
   globalThis.sent++;
   const list = document.querySelector('.mui-wac1tu');
   const user = document.createElement('div'); user.className = 'mui-1xp68mo'; user.innerHTML = '<p></p>'; user.firstChild.textContent = document.querySelector('textarea').value; list.append(user);
   const holder = document.createElement('div'); holder.innerHTML = ${JSON.stringify(answerBlock('<p>Working on the synthetic request now.</p>', false))}; const block = holder.firstChild; list.append(block);
   setTimeout(() => { block.querySelector('.steps').insertAdjacentHTML('beforeend', '<div><p>Generating map</p></div>'); }, 500);
   setTimeout(() => { block.querySelector('.mui-1rxp91b').innerHTML = '<p>Plan</p><p>Rank the synthetic districts.</p><p>Final synthetic answer with enough text.</p>'; block.querySelector('.mui-ns9irh').insertAdjacentHTML('beforeend', '<div><button type="button" aria-label="Copy Message"></button></div>'); }, 1300);
 };
</script>`;

async function withPage(html, fn) {
  const browser = await chromium.launch({ headless: true });
  const page = await browser.newPage({ acceptDownloads: true });
  try { await page.setContent(html); return await fn(page); } finally { await browser.close(); }
}

test('probe configuration is ordered, unique, and keeps follow-ups behind their parent', () => {
  assert.equal(config.probes.probes.length, 10);
  assert.deepEqual(config.probes.probes.filter((p) => p.conversation === 'follow').map((p) => [p.id, p.follows]), [['R04', 'R03']]);
  assert.equal(findPrompt(config, 'R01').kind, 'probe');
  assert.equal(findPrompt(config, 'P01').kind, 'fixed');
  assert.equal(findPrompt(config, 'R99'), null);
  const prompts = config.prompts;
  assert.throws(() => validateProbeConfig({ probes: [{ id: 'R01', text: 'a', conversation: 'follow', follows: 'R02' }] }, prompts), /earlier probe/);
  assert.throws(() => validateProbeConfig({ probes: [{ id: 'P01', text: 'a', conversation: 'fresh' }] }, prompts), /R01/);
  assert.throws(() => validateProbeConfig({ probes: [{ id: 'R01', text: 'a', conversation: 'fresh' }, { id: 'R01', text: 'b', conversation: 'fresh' }] }, prompts), /Duplicate/);
  assert.throws(() => validateProbeConfig({ probes: [{ id: 'R01', text: ' ', conversation: 'fresh' }] }, prompts), /no text/);
  assert.notEqual(selectorsFor(config, true), selectorsFor(config, false));
});

test('conversation target: fresh probes start a new chat, follow-ups need a saved distinct address', () => {
  const campaign = { targetUrl: 'https://cravis.ai/ask-cravis' };
  assert.deepEqual(resolveConversationTarget(campaign, {}, findPrompt(config, 'R03')), { mode: 'fresh', url: campaign.targetUrl, parentId: null });
  assert.equal(resolveConversationTarget(campaign, {}, findPrompt(config, 'P02')).mode, 'legacy');
  assert.throws(() => resolveConversationTarget(campaign, {}, findPrompt(config, 'R04')), /no saved conversation/);
  assert.throws(() => resolveConversationTarget(campaign, { conversations: { R03: { url: campaign.targetUrl, distinct: false } } }, findPrompt(config, 'R04')), /by hand/);
  const followed = resolveConversationTarget(campaign, { conversations: { R03: { url: 'https://cravis.ai/ask-cravis/abc', distinct: true } } }, findPrompt(config, 'R04'));
  assert.deepEqual(followed, { mode: 'follow', url: 'https://cravis.ai/ask-cravis/abc', parentId: 'R03' });
});

test('observation extractors read plan, assumptions, steps and SQL structure without executing anything', () => {
  const text = 'Tell me about heat\nProcessing Steps \nFinding data sources\nQuerying the database\nHi there — I can help with that.\nData action plan\nI’ll use the Heat Risk Index Dataset.\nAssumption: I’m treating “heat stress vulnerable” as highest index.\nIf that works for you, I’ll proceed.\nHere are the top 5.';
  const plan = extractPlan(text);
  assert.equal(plan.planSections.length, 1);
  assert.match(plan.planSections[0], /Heat Risk Index Dataset/);
  assert.equal(plan.assumptions.length, 1);
  assert.equal(plan.asksToProceed, true);
  assert.deepEqual(extractProcessingSteps(text), [['Finding data sources', 'Querying the database']]);
  const html = '<div><pre><code><span>SELECT</span> a.state_name, avg(b."heat risk value") AS v\nFROM risk_index_data.heat_risk_index b\nJOIN climate.rain a ON a.id = b.id\nGROUP BY 1 ORDER BY v DESC LIMIT 5</code></pre><pre>print("not sql")</pre></div>';
  const [sql, ...rest] = extractSqlStatements([html, html]);
  assert.equal(rest.length, 0);
  const shape = describeSql(sql);
  assert.deepEqual(shape.tables, ['climate.rain', 'risk_index_data.heat_risk_index']);
  assert.deepEqual(shape.schemas, ['climate', 'risk_index_data']);
  assert.deepEqual([shape.usesJoin, shape.usesGroupBy, shape.usesLimit, shape.usesWindow, shape.usesCte], [true, true, true, false, false]);
  assert.deepEqual(shape.aggregates, ['avg']);
  assert.deepEqual(describeSql('WITH t AS (SELECT x FROM s.raw) SELECT x, rank() OVER (ORDER BY x) FROM t').tables, ['s.raw']);
  const sheet = buildObservationSheet({ prompt: findPrompt(config, 'R03'), responseText: text, capture: { snapshots: [{ text, html, tables: [{ rows: [] }] }], downloads: [], warnings: [], observation: { stepEvents: [{ offsetMs: 1, steps: ['Finding data sources'] }] } },
    network: { records: [{ method: 'POST', origin: 'https://api.example', pathname: '/chat', responseBody: 'event: step\ndata: {"type":"tool_call","tool":"run_sql"}\n\nevent: done\ndata: {"type":"final"}\n' }], webSockets: [] }, clientSettings: { selected_model: 'x' } });
  assert.equal(sheet.observed.sqlStatements.length, 1);
  assert.equal(sheet.observed.outputs.table, true);
  assert.equal(sheet.observed.outputs.nonSqlCodeBlock, true);
  assert.deepEqual(sheet.observed.network.streamEventNames.map((e) => e.value).sort(), ['done', 'step']);
  assert.ok(sheet.observed.network.labelledValues.some((e) => e.value === 'tool=run_sql'));
  assert.equal(sheet.reviewer.evidenceOfCodeExecution, null);
  assert.equal(sheet.lookingFor, findPrompt(config, 'R03').observe);
});

test('content capture keeps configured API bodies, redacts secrets, skips auth and other origins, and is bounded', async () => {
  const server = createServer((request, response) => {
    if (request.url.startsWith('/auth/refresh')) { response.writeHead(200, { 'content-type': 'application/json' }); response.end('{"access":"auth-secret-value"}'); return; }
    if (request.url.startsWith('/api/stream')) { response.writeHead(200, { 'content-type': 'text/event-stream' }); response.write('event: step\ndata: {"step":"Querying the database"}\n\n'); setTimeout(() => response.end('event: done\ndata: {"token":"Bearer abc.def.ghi"}\n\n'), 60); return; }
    if (request.url.startsWith('/api/big')) { response.writeHead(200, { 'content-type': 'text/plain' }); response.end('x'.repeat(5000)); return; }
    response.writeHead(200, { 'content-type': 'text/html' }); response.end('<p>page</p>');
  });
  await new Promise((done) => server.listen(0, '127.0.0.1', done));
  const origin = `http://127.0.0.1:${server.address().port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.goto(origin);
    const collector = attachContentCollector(page, { origins: [origin], excludedPathPrefixes: ['/auth'], maxBodyBytes: 1000, maxRecords: 3, drainMs: 2000 });
    await page.evaluate(async () => {
      await fetch('/auth/refresh', { method: 'POST' });
      await (await fetch('/api/stream?conversation=secret-query', { method: 'POST', body: JSON.stringify({ message: 'hello', email: 'user@example.com' }) })).text();
      await (await fetch('/api/big')).text();
      await (await fetch('/api/big')).text();
      await (await fetch('/api/big')).text();
    });
    const result = await collector.stop();
    const serialized = JSON.stringify(result);
    assert.equal(result.records.length, 3);
    assert.equal(result.dropped, 1);
    assert.equal(result.complete, false);
    for (const secret of ['auth-secret-value', 'abc.def.ghi', 'user@example.com', 'secret-query']) assert.ok(!serialized.includes(secret), secret);
    const stream = result.records[0];
    assert.equal(stream.pathname, '/api/stream');
    assert.match(stream.requestBody, /"message":"hello"/);
    assert.match(stream.responseBody, /Querying the database/);
    assert.match(stream.responseBody, /event: done/);
    assert.equal(result.records[1].responseBody.length, 1000);
    assert.equal(result.records[1].responseBodyTruncated, true);
    const none = attachContentCollector(page, { origins: ['https://api.example'] });
    await page.evaluate(async () => { await (await fetch('/api/big')).text(); });
    assert.equal((await none.stop()).records.length, 0);
  } finally { await browser.close(); await new Promise((done) => server.close(done)); server.closeAllConnections?.(); }
});

test('draft live selectors resolve the recorded page structure and prove a zero-send recon', async () => {
  await withPage(livePage(), async (page) => {
    const recon = await runRecon(page, live, { settleMs: 20 });
    assert.equal(recon.zeroSendProven, true);
    assert.deepEqual([recon.quota.current, recon.quota.maximum], [9, 10]);
    assert.equal(recon.lastUserMessage.normalizedText, 'Synthetic earlier question');
    assert.equal(await page.evaluate(() => globalThis.sent), 0);
  });
  await withPage(livePage({ conversation: false, quota: '10/10' }), async (page) => {
    const recon = await runRecon(page, live, { settleMs: 20 });
    assert.equal(recon.lastUserMessage, null);
    assert.equal(recon.quota.current, 10);
  });
});

test('live-structure capture opens plain-text disclosures, reads SQL and steps, and never activates Send', async () => {
  await withPage(livePage(), async (page) => {
    const baseline = await readPanelBaseline(page, live);
    assert.equal(baseline.panelCount, 1);
    const capture = await collectUiEvidence(page, live, { outputRoot: output(), promptId: 'R01', baselinePanels: baseline, limits: { settleMs: 10 } });
    assert.equal(capture.guard.unchanged, true, capture.warnings.join('; '));
    assert.ok(capture.actions.some((a) => a.label === 'SQL disclosure'));
    assert.ok(capture.actions.some((a) => a.label === 'processing disclosure'));
    assert.ok(capture.snapshots.some((s) => s.text.includes('FROM risk_index_data.heat_risk_index')));
    assert.equal(await page.evaluate(() => globalThis.sent), 0);
    const sheet = buildObservationSheet({ prompt: findPrompt(config, 'R01'), capture });
    assert.deepEqual(sheet.observed.tablesTouched, ['risk_index_data.heat_risk_index']);
    assert.ok(sheet.observed.processingStepLists.some((list) => list.includes('Querying the database')));
    assert.equal(sheet.observed.statedAssumptions.length, 1);
    // A text toggle whose wording is not on the allowlist must be refused.
    const unsafe = { ...live, evidence: { ...live.evidence, safeToggleTexts: [] } };
    await page.evaluate(() => { document.querySelector('#sql-toggle').textContent = 'Expand SQL script'; });
    const refused = await collectUiEvidence(page, unsafe, { outputRoot: output(), promptId: 'R02', limits: { settleMs: 10 } });
    assert.match(refused.warnings.join(' '), /Unsafe capture control/);
  });
});

test('a page with no busy signal completes on the per-answer marker; step changes and every answer block are kept', async () => {
  await withPage(livePage(), async (page) => {
    const conversation = page.locator(live.activeConversation);
    const baselineResponseCount = await conversation.locator(live.response).count();
    const baselineCompleteCount = await conversation.locator(live.responseComplete).count();
    const baselinePanels = await readPanelBaseline(page, live);
    const observer = startUiObservation(page, live, { baselineResponseCount, baselinePanels, limits: { settleMs: 20 } });
    await page.locator('form textarea').first().fill('Synthetic new question');
    const t0 = performance.now();
    await page.locator(live.submit).click();
    const observed = await observeResponse(page, live, t0, { timeoutMs: 6000, stableMs: 300, pollMs: 40, baselineResponseCount, baselineCompleteCount });
    const timeline = await observer.stop();
    assert.equal(observed.outcome, 'completed_automatic');
    assert.deepEqual([observed.signals.busySeen, observed.signals.completionMarker], [false, true]);
    assert.match(observed.responseText, /Final synthetic answer/);
    assert.ok(timeline.stepEvents.length >= 2, JSON.stringify({ steps: timeline.stepEvents, errors: timeline.events.filter((e) => e.error) }));
    assert.deepEqual(timeline.stepEvents.at(-1).steps.slice(-3), ['Finding data sources', 'Querying the database', 'Generating map']);
    assert.equal(timeline.stepEvents[0].steps.includes('Generating map'), false);
  });
  // Without the marker the same page must not be reported complete.
  await withPage(livePage(), async (page) => {
    const noMarker = { ...live, responseComplete: undefined };
    const count = await page.locator(live.activeConversation).locator(live.response).count();
    await page.locator('form textarea').first().fill('Synthetic new question');
    await page.locator(live.submit).click();
    const observed = await observeResponse(page, noMarker, performance.now(), { timeoutMs: 2500, stableMs: 200, pollMs: 40, baselineResponseCount: count });
    assert.equal(observed.outcome, 'timed_out');
  });
});

test('simulated probe run writes an observation sheet and conversation record; a follow-up without its parent is refused', async () => {
  const fixture = output();
  cpSync(join(root, 'config'), join(fixture, 'config'), { recursive: true });
  const fixtureConfig = loadConfiguration(fixture);
  const simulator = await startSimulator();
  try {
    const { paths } = createCampaign(fixture, 'probe-campaign', fixtureConfig, { simulation: true, targetUrl: `${simulator.origin}/fresh` });
    await assert.rejects(() => runPrompt({ root: fixture, campaignId: 'probe-campaign', promptId: 'R04', confirmer: async () => 'SEND R04' }), /no saved conversation/);
    assert.equal(existsSync(paths.ledger), false);
    const result = await runPrompt({ root: fixture, campaignId: 'probe-campaign', promptId: 'R01', confirmer: async () => 'SEND R01', browserOptions: { observation: { timeoutMs: 5000, stableMs: 500, pollMs: 50 }, networkContent: { origins: [simulator.origin], resourceTypes: ['document', 'fetch', 'xhr'] } } });
    assert.equal(result.outcome, 'completed_automatic');
    assert.equal(result.observationSheet, 'observations/R01.json');
    const sheet = JSON.parse(readFileSync(join(paths.root, result.observationSheet), 'utf8'));
    assert.equal(sheet.promptId, 'R01');
    assert.deepEqual([sheet.observed.quota.before, sheet.observed.quota.after], [10, 9]);
    assert.ok(sheet.observed.sqlStatements.some((s) => s.tables.includes('synthetic.heat_index')));
    assert.equal(sheet.conversation.mode, 'fresh');
    const state = JSON.parse(readFileSync(paths.state, 'utf8'));
    assert.equal(state.conversations.R01.distinct, false);
    await assert.rejects(() => runPrompt({ root: fixture, campaignId: 'probe-campaign', promptId: 'R01', confirmer: async () => 'SEND R01' }), /already has a result/);
    const evidence = JSON.parse(readFileSync(join(paths.evidence, 'R01.json'), 'utf8'));
    assert.equal(evidence.promptKind, 'probe');
    const manifest = JSON.parse(readFileSync(paths.evidenceManifest, 'utf8'));
    assert.equal(manifest.some((e) => e.id === 'R01:network'), evidence.networkContent !== null);
  } finally { await simulator.close(); }
});

test('a counter that never moves still keeps the answer, ends the ledger at uncertain, and blocks the next send', async () => {
  const fixture = output();
  cpSync(join(root, 'config'), join(fixture, 'config'), { recursive: true });
  const fixtureConfig = loadConfiguration(fixture);
  const simulator = await startSimulator();
  try {
    const { paths } = createCampaign(fixture, 'stuck-campaign', fixtureConfig, { simulation: true, targetUrl: `${simulator.origin}/fresh-stuck` });
    const fast = { sleep: (ms) => new Promise((done) => setTimeout(done, Math.min(ms, 20))), graceReads: 3 };
    const result = await runPrompt({ root: fixture, campaignId: 'stuck-campaign', promptId: 'R01', confirmer: async () => 'SEND R01', browserOptions: { observation: { timeoutMs: 5000, stableMs: 500, pollMs: 50 }, quota: fast } });
    assert.equal(result.quotaConfirmed, false);
    assert.equal(result.furtherSendsBlocked, true);
    assert.equal(result.outcome, 'completed_automatic');
    const evidence = JSON.parse(readFileSync(join(paths.evidence, 'R01.json'), 'utf8'));
    assert.match(evidence.responseText, /Substantive simulated CRAVIS response/);
    assert.deepEqual([evidence.quota.confirmed, evidence.quota.reason, evidence.quota.after.current], [false, 'unchanged', 10]);
    const ledger = readFileSync(paths.ledger, 'utf8').trim().split('\n').map((line) => JSON.parse(line));
    assert.equal(ledger.at(-1).state, 'uncertain');
    assert.equal(ledger.at(-1).reason, 'quota_unchanged');
    assert.equal(existsSync(join(paths.root, result.observationSheet)), true);
    await assert.rejects(() => runPrompt({ root: fixture, campaignId: 'stuck-campaign', promptId: 'R02', confirmer: async () => 'SEND R02' }), /blocked/);
  } finally { await simulator.close(); }
});

test('read-only DOM inspection sends nothing and reports selector counts', async () => {
  const fixture = output();
  cpSync(join(root, 'config'), join(fixture, 'config'), { recursive: true });
  const simulator = await startSimulator();
  try {
    const summary = await runDomInspection({ root: fixture, inspectionId: 'dom-check', simulation: true, simulatorOrigin: simulator.origin, settleMs: 200 });
    assert.equal(summary.promptSubmissions, 0);
    assert.deepEqual(summary.blockedWrites, []);
    assert.equal(summary.selectorCounts['landing.quota'].visible, 1);
    assert.equal(summary.selectorCounts['landing.submit'].visible, 1);
    assert.ok(existsSync(join(fixture, 'runs/dom-check', summary.pages[0].file)));
    assert.equal(existsSync(join(fixture, 'runs/dom-check/send-ledger.jsonl')), false);
  } finally { await simulator.close(); }
});

test('client settings reader returns only allowlisted keys', async () => {
  const server = createServer((request, response) => { response.writeHead(200, { 'content-type': 'text/html' }); response.end('<p>x</p>'); });
  await new Promise((done) => server.listen(0, '127.0.0.1', done));
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.goto(`http://127.0.0.1:${server.address().port}`);
    await page.evaluate(() => { localStorage.setItem('selected_model', 'synthetic'); localStorage.setItem('private_token', 'do-not-read'); });
    assert.deepEqual(await readClientSettings(page, ['selected_model', 'thinking_mode']), { selected_model: 'synthetic', thinking_mode: null });
  } finally { await browser.close(); await new Promise((done) => server.close(done)); }
});
