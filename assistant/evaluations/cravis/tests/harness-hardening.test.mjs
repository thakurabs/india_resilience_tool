// Regression guards for CHG-0834..0839: blockers found by the 2026-11-12 dry run after R03.
import test from 'node:test';
import assert from 'node:assert/strict';
import { appendFileSync, cpSync, existsSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { chromium } from 'playwright';
import { createCampaign, importParentConversation, runPrompt } from '../lib/campaign.mjs';
import { findPrompt, loadConfiguration, selectorsFor } from '../lib/config.mjs';
import { canonicalJson } from '../lib/canonical.mjs';
import { promptIdentity } from '../lib/browser.mjs';
import { appendLedgerEvent, ledgerDigest } from '../lib/ledger.mjs';
import { buildObservationSheet, extractAgentTrace } from '../lib/observations.mjs';
import { collectUiEvidence, readPanelBaseline } from '../lib/ui-evidence.mjs';
import { startSimulator } from '../lib/simulator.mjs';

const root = resolve(new URL('..', import.meta.url).pathname);
const config = loadConfiguration(root);
const live = selectorsFor(config, false);
const output = () => mkdtempSync(join(tmpdir(), 'cravis-hardening-'));

// Synthetic page with the live structure as seen on 2026-11-12: the allowance is a bare "n/m"
// paragraph in the header row beside "Add dataset", and the SQL disclosure is plain text
// reading "See SQL script".
const page = ({ toggle = 'See SQL script', answerExtra = '', overlay = false } = {}) => `<main>
 <div class="drawer"><div><p>9/10</p></div><div><button type="button" aria-label="Add dataset"></button></div><p>Limit resets on 29 Nov</p></div>
 <div class="chat"><div class="mui-wac1tu"><div class="mui-1xp68mo"><p>Synthetic question</p></div>
  <div class="mui-0"><div class="mui-ns9irh"><div><div><p>Processing Steps </p></div></div><div><p>Synthetic answer.</p>${answerExtra}</div><div><button type="button" aria-label="Copy Message"></button></div></div></div></div>
  <form><textarea aria-label="Ask"></textarea><button type="button" aria-label="Send message"></button></form></div>
 <div class="results"><div class="panel"><div class="content"><table><thead><tr><th>District</th></tr></thead><tbody><tr><td>District 1</td></tr></tbody></table>
   <div><p id="sql-toggle">${toggle}</p></div><div id="sql" hidden><pre><code>SELECT district_name FROM risk_index_data.heat_risk_index</code></pre></div></div>
  <div class="header"><div><div><button type="button" aria-label="Switch Message"></button></div></div><div><div role="tablist"><button type="button" role="tab" aria-selected="false">Map</button><button type="button" role="tab" aria-selected="true">Data</button></div></div></div></div></div>
</main>${overlay ? '<div style="position:fixed;inset:0;z-index:99;background:transparent"></div>' : ''}
<script>
 globalThis.sent = 0;
 document.querySelector('#sql-toggle').onclick = (e) => { document.querySelector('#sql').hidden = false; e.target.textContent = 'Hide SQL script'; };
 document.querySelector('[aria-label="Send message"]').onclick = () => { globalThis.sent++; };
</script>`;

async function withPage(html, fn) {
  const browser = await chromium.launch({ headless: true });
  const tab = await browser.newPage();
  try { await tab.setContent(html); return await fn(tab); } finally { await browser.close(); }
}

test('CHG-0834: the live "See SQL script" disclosure is opened and its SQL captured', async () => {
  await withPage(page(), async (tab) => {
    const baseline = await readPanelBaseline(tab, live);
    const capture = await collectUiEvidence(tab, live, { outputRoot: output(), promptId: 'R03', baselinePanels: baseline, limits: { settleMs: 10 } });
    assert.equal(capture.guard.unchanged, true, capture.warnings.join('; '));
    assert.equal(capture.guard.partial, false);
    assert.ok(capture.actions.some((action) => action.label === 'SQL disclosure'));
    assert.ok(capture.snapshots.some((snapshot) => snapshot.text.includes('FROM risk_index_data.heat_risk_index')));
    assert.equal(await tab.evaluate(() => globalThis.sent), 0);
  });
});

test('CHG-0834: an answer line such as "3/5" is not mistaken for the allowance', async () => {
  await withPage(page({ answerExtra: '<div><p>3/5</p></div><p>30/365 days</p>' }), async (tab) => {
    const quotas = tab.locator(live.quota);
    let shown = 0;
    for (let index = 0; index < await quotas.count(); index += 1) if (await quotas.nth(index).isVisible()) shown += 1;
    assert.equal(shown, 1);
  });
});

test('CHG-0835: a refused control is skipped without blocking, and nothing is clicked', async () => {
  await withPage(page({ toggle: 'Reveal SQL script' }), async (tab) => {
    const capture = await collectUiEvidence(tab, live, { outputRoot: output(), promptId: 'R03', limits: { settleMs: 10 } });
    assert.equal(capture.guard.unchanged, true);
    assert.equal(capture.guard.partial, true);
    assert.match(capture.warnings.join(' '), /Unsafe capture control: SQL disclosure; not clicked/);
    assert.equal(capture.actions.some((action) => action.label === 'SQL disclosure'), false);
    assert.equal(await tab.evaluate(() => document.querySelector('#sql').hidden), true);
    assert.equal(await tab.evaluate(() => globalThis.sent), 0);
  });
});

test('CHG-0835: a click that times out ends the capture as partial, not blocked', async () => {
  await withPage(page({ overlay: true }), async (tab) => {
    const capture = await collectUiEvidence(tab, live, { outputRoot: output(), promptId: 'R03', limits: { settleMs: 10 } });
    assert.equal(capture.guard.unchanged, true, JSON.stringify(capture.guard));
    assert.equal(capture.guard.partial, true);
    assert.match(capture.guard.reason, /Timeout|intercepts pointer/i);
  });
});

// A shortened ADK-style stream with the shapes CRAVIS sent for R03; values are synthetic.
const event = (body) => `data: ${JSON.stringify(body)}\n\n`;
const stream = [
  event({ author: 'user', type: 'user', model: 'synthetic-model-1', content: { parts: [{ text: 'Q' }] } }),
  event({ author: 'agent_a', partial: true, model_version: 'synthetic-model-1', content: { parts: [{ text: 'I will' }] }, actions: { state_delta: { available_datasets: 'heat index, rainfall', user_profile: 'Private Person, Private Org' } } }),
  event({ author: 'agent_a', content: { parts: [{ function_call: { id: 'c1', name: 'build_sql_agent', args: { request: 'top five districts' } } }] } }),
  event({ author: 'agent_a', content: { parts: [{ function_response: { id: 'c1', name: 'build_sql_agent', response: { result: 'SELECT d FROM s.heat ORDER BY v DESC LIMIT 5' } } }] } }),
  event({ author: 'agent_a', content: { parts: [{ function_call: { id: 'c2', name: 'sql_loop_tool', args: { request: 'SELECT d FROM s.heat ORDER BY v DESC LIMIT 5' } } }] } }),
  event({ author: 'agent_a', content: { parts: [{ function_response: { id: 'c2', name: 'sql_loop_tool', response: { result: JSON.stringify({ status: 'success', total_rows: 5, truncated: false, columns: [{ name: 'd', type: 'text' }] }) } } }] }, actions: { transfer_to_agent: 'agent_b' } }),
  'data: {not json\n\n',
  event({ type: 'pipeline_completion', author: 'agent_a', pipeline_complete: true, processing_time: 18.7, stopped: false, error: null })
].join('');

test('CHG-0839: the agent stream yields ordered tool calls, SQL, state keys and completion; private state is not copied', () => {
  const trace = extractAgentTrace([{ responseBody: stream }]);
  assert.deepEqual(trace.toolSequence, ['build_sql_agent', 'sql_loop_tool']);
  assert.deepEqual(trace.streamSql, ['SELECT d FROM s.heat ORDER BY v DESC LIMIT 5']);
  assert.deepEqual(trace.toolCalls[1].response.columns, ['d:text']);
  assert.equal(trace.toolCalls[1].response.totalRows, 5);
  assert.deepEqual(trace.models, ['synthetic-model-1']);
  assert.deepEqual(trace.transfers, [{ to: 'agent_b', from: 'agent_a' }]);
  assert.equal(trace.completion.processingTime, 18.7);
  assert.equal(trace.unparsedEvents, 1);
  assert.ok(!JSON.stringify(trace).includes('Private Person'));
  assert.equal(trace.stateDeltaKeys.find((item) => item.key === 'user_profile').preview, '[private; not copied]');
  const sheet = buildObservationSheet({ prompt: findPrompt(config, 'R03'), network: { records: [{ method: 'POST', origin: 'https://x', pathname: '/m', responseBody: stream }] } });
  assert.deepEqual(sheet.observed.sqlStatements.map((item) => [item.source, item.tables]), [['stream', ['s.heat']]]);
  assert.deepEqual(sheet.observed.tablesTouched, ['s.heat']);
});

function provenSource(fixture, fixtureConfig, { blockReason = null, complete = true } = {}) {
  const { paths } = createCampaign(fixture, 'source', fixtureConfig, { simulation: true, targetUrl: 'http://127.0.0.1:9/fresh' });
  const hash = promptIdentity(findPrompt(fixtureConfig, 'R03').text).sha256;
  const states = ['prepared', 'armed_persisted', 'click_attempt_persisted', 'click_dispatched', 'prompt_observed', 'quota_confirmed', 'response_started', complete ? 'completed_automatic' : 'timed_out'];
  for (const state of states) appendLedgerEvent(paths.ledger, { campaignId: 'source', promptId: 'R03', state, ...(state === 'prepared' ? {} : { promptHash: hash }) });
  const sourceState = JSON.parse(readFileSync(paths.state, 'utf8'));
  sourceState.ledgerHash = ledgerDigest(paths.ledger);
  sourceState.conversations = { R03: { url: 'https://cravis.ai/ask-cravis?conversation_id=synthetic', distinct: true, mode: 'fresh', parentId: null } };
  if (blockReason) { sourceState.blocked = true; sourceState.blockReason = blockReason; }
  writeFileSync(paths.state, `${canonicalJson(sourceState)}\n`);
  return paths;
}

test('CHG-0837: a parent conversation is imported only when the source ledger proves it', () => {
  const fixtureA = output(); cpSync(join(root, 'config'), join(fixtureA, 'config'), { recursive: true });
  const configA = loadConfiguration(fixtureA);
  provenSource(fixtureA, configA, { blockReason: 'ui_capture_safety_unresolved' });
  const imported = importParentConversation(fixtureA, 'source', 'R03', configA);
  assert.equal(imported.url, 'https://cravis.ai/ask-cravis?conversation_id=synthetic');
  assert.equal(imported.importedFrom.campaignId, 'source');

  const fixtureB = output(); cpSync(join(root, 'config'), join(fixtureB, 'config'), { recursive: true });
  const configB = loadConfiguration(fixtureB);
  provenSource(fixtureB, configB, { blockReason: 'quota_unchanged' });
  assert.throws(() => importParentConversation(fixtureB, 'source', 'R03', configB), /blocked \(quota_unchanged\)/);

  const fixtureC = output(); cpSync(join(root, 'config'), join(fixtureC, 'config'), { recursive: true });
  const configC = loadConfiguration(fixtureC);
  provenSource(fixtureC, configC, { complete: false });
  assert.throws(() => importParentConversation(fixtureC, 'source', 'R03', configC), /does not prove/);

  const fixtureD = output(); cpSync(join(root, 'config'), join(fixtureD, 'config'), { recursive: true });
  const configD = loadConfiguration(fixtureD);
  const paths = provenSource(fixtureD, configD);
  writeFileSync(paths.ledger, `${readFileSync(paths.ledger, 'utf8')}${canonicalJson({ schemaVersion: 1, campaignId: 'source', promptId: 'R04', state: 'prepared', timestamp: 'x' })}\n`);
  assert.throws(() => importParentConversation(fixtureD, 'source', 'R03', configD), /does not match its state/);
});

test('CHG-0836: a prompt the page never shows still saves its evidence and blocks with a named reason', async () => {
  const fixture = output();
  cpSync(join(root, 'config'), join(fixture, 'config'), { recursive: true });
  const simulator = await startSimulator();
  try {
    const { paths } = createCampaign(fixture, 'hidden', loadConfiguration(fixture), { simulation: true, targetUrl: `${simulator.origin}/fresh-hidden` });
    const fast = { sleep: (ms) => new Promise((done) => setTimeout(done, Math.min(ms, 20))), graceReads: 3 };
    const result = await runPrompt({ root: fixture, campaignId: 'hidden', promptId: 'R01', confirmer: async () => 'SEND R01', browserOptions: { observation: { timeoutMs: 5000, stableMs: 500, pollMs: 50 }, quota: fast } });
    assert.equal(result.quotaConfirmed, false);
    assert.equal(result.furtherSendsBlocked, true);
    const ledger = readFileSync(paths.ledger, 'utf8').trim().split('\n').map((line) => JSON.parse(line));
    assert.deepEqual([ledger.at(-1).state, ledger.at(-1).reason], ['uncertain', 'prompt_not_observed']);
    assert.equal(ledger.filter((record) => record.state === 'uncertain').length, 1);
    assert.equal(JSON.parse(readFileSync(paths.state, 'utf8')).blockReason, 'prompt_not_observed');
    assert.ok(existsSync(join(paths.evidence, 'R01.json')));
  } finally { await simulator.close(); }
});

test('CHG-0836: an adjudicator that cannot answer keeps timed_out and the evidence', async () => {
  const fixture = output();
  cpSync(join(root, 'config'), join(fixture, 'config'), { recursive: true });
  const simulator = await startSimulator();
  try {
    const { paths } = createCampaign(fixture, 'timeout', loadConfiguration(fixture), { simulation: true, targetUrl: `${simulator.origin}/fresh` });
    const result = await runPrompt({ root: fixture, campaignId: 'timeout', promptId: 'R01', confirmer: async () => 'SEND R01',
      browserOptions: { observation: { timeoutMs: 30, stableMs: 500, pollMs: 10 }, adjudicator: async () => { throw new Error('stdin closed'); } } });
    assert.equal(result.outcome, 'timed_out');
    assert.ok(existsSync(join(paths.evidence, 'R01.json')));
    assert.equal(JSON.parse(readFileSync(paths.state, 'utf8')).conversations.R01.mode, 'fresh');
  } finally { await simulator.close(); }
});

test('CHG-0838: a ledger-level block lifts only with a resolution recorded against the current ledger', async () => {
  const fixture = output();
  cpSync(join(root, 'config'), join(fixture, 'config'), { recursive: true });
  const simulator = await startSimulator();
  try {
    const { paths } = createCampaign(fixture, 'stuck', loadConfiguration(fixture), { simulation: true, targetUrl: `${simulator.origin}/fresh-stuck` });
    const fast = { sleep: (ms) => new Promise((done) => setTimeout(done, Math.min(ms, 20))), graceReads: 3 };
    const options = { observation: { timeoutMs: 5000, stableMs: 500, pollMs: 50 }, quota: fast };
    await runPrompt({ root: fixture, campaignId: 'stuck', promptId: 'R01', confirmer: async () => 'SEND R01', browserOptions: options });
    const state = JSON.parse(readFileSync(paths.state, 'utf8'));
    state.blocked = false; delete state.blockReason;
    writeFileSync(paths.state, `${canonicalJson(state)}\n`);
    await assert.rejects(() => runPrompt({ root: fixture, campaignId: 'stuck', promptId: 'R02', confirmer: async () => 'SEND R02', browserOptions: options }), /blocked/);
    appendFileSync(paths.resolutions, `${canonicalJson({ promptId: 'R01', ledgerHash: 'stale' })}\n`);
    await assert.rejects(() => runPrompt({ root: fixture, campaignId: 'stuck', promptId: 'R02', confirmer: async () => 'SEND R02', browserOptions: options }), /blocked/);
    appendFileSync(paths.resolutions, `${canonicalJson({ promptId: 'R01', ledgerHash: state.ledgerHash })}\n`);
    const second = await runPrompt({ root: fixture, campaignId: 'stuck', promptId: 'R02', confirmer: async () => 'SEND R02', browserOptions: options });
    assert.equal(second.promptId, 'R02');
  } finally { await simulator.close(); }
});
