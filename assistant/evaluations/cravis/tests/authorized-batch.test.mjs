// Regression guards for CHG-0840..0843: one-time probe authorisation, the stop-on-doubt batch,
// and the consolidated digest. All runs use the loopback simulator; nothing reaches CRAVIS.
import test from 'node:test';
import assert from 'node:assert/strict';
import { cpSync, existsSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { authorizeSend, createAuthorization, readAuthorization } from '../lib/authorization.mjs';
import { campaignPaths, createCampaign, runAuthorizedBatch, runPrompt } from '../lib/campaign.mjs';
import { loadConfiguration } from '../lib/config.mjs';
import { buildDigest, summarizeHistory } from '../lib/digest.mjs';
import { startSimulator } from '../lib/simulator.mjs';

const root = resolve(new URL('..', import.meta.url).pathname);
const fixtureRoot = () => {
  const dir = mkdtempSync(join(tmpdir(), 'cravis-batch-'));
  cpSync(join(root, 'config'), join(dir, 'config'), { recursive: true });
  return dir;
};
const ledger = (paths) => readFileSync(paths.ledger, 'utf8').trim().split('\n').filter(Boolean).map((line) => JSON.parse(line));
const fast = { sleep: (ms) => new Promise((done) => setTimeout(done, Math.min(ms, 20))), graceReads: 3 };
const observation = { timeoutMs: 5000, stableMs: 500, pollMs: 50 };

test('authorisation: probes only, no duplicates, 30-day default, bounded, immutable and tamper-evident', () => {
  const dir = fixtureRoot();
  const config = loadConfiguration(dir);
  const { paths } = createCampaign(dir, 'auth', config, { simulation: true, targetUrl: 'http://127.0.0.1:9/fresh' });
  assert.throws(() => createAuthorization(paths, config, { campaignId: 'auth', probeIds: ['P01'], authorizedBy: 'operator' }), /scored prompt/);
  assert.throws(() => createAuthorization(paths, config, { campaignId: 'auth', probeIds: ['R05', 'R05'], authorizedBy: 'operator' }), /duplicates/);
  assert.throws(() => createAuthorization(paths, config, { campaignId: 'auth', probeIds: ['R05'], authorizedBy: 'operator', days: 91 }), /between 1 and 90/);
  assert.throws(() => createAuthorization(paths, config, { campaignId: 'auth', probeIds: ['R05'], authorizedBy: ' ' }), /--by/);
  const now = new Date('2026-11-12T00:00:00Z');
  const record = createAuthorization(paths, config, { campaignId: 'auth', probeIds: ['R05', 'R06'], authorizedBy: 'operator', now });
  assert.equal(record.expiresAt, '2026-12-12T00:00:00.000Z');
  assert.throws(() => createAuthorization(paths, config, { campaignId: 'auth', probeIds: ['R07'], authorizedBy: 'operator' }), /immutable/);
  const authorization = readAuthorization(paths, 'auth');
  assert.equal(authorizeSend(authorization, config, 'R05', [], now).confirmation, 'SEND R05');
  assert.throws(() => authorizeSend(authorization, config, 'R07', [], now), /not in the authorisation/);
  assert.throws(() => authorizeSend(authorization, config, 'R05', [], new Date('2026-12-12T00:00:01Z')), /expired/);
  assert.throws(() => authorizeSend(authorization, config, 'R05', [{ promptId: 'R05', state: 'click_attempt_persisted' }], now), /already sent/);
  const changed = JSON.parse(JSON.stringify(config));
  changed.probes.probes.find((item) => item.id === 'R05').text = 'Different question';
  assert.throws(() => authorizeSend(authorization, changed, 'R05', [], now), /text changed/);
  const path = join(paths.root, 'authorization.json');
  writeFileSync(path, readFileSync(path, 'utf8').replace('2026-12-12', '2027-12-12'));
  assert.throws(() => readAuthorization(paths, 'auth'), /altered/);
});

test('batch sends each authorised probe once, records the authorisation, logs every step, and resumes without resending', async () => {
  const dir = fixtureRoot();
  const simulator = await startSimulator();
  try {
    const config = loadConfiguration(dir);
    const { paths } = createCampaign(dir, 'batch', config, { simulation: true, targetUrl: `${simulator.origin}/fresh` });
    createAuthorization(paths, config, { campaignId: 'batch', probeIds: ['R05', 'R06'], authorizedBy: 'operator' });
    const steps = [];
    const result = await runAuthorizedBatch({ root: dir, campaignId: 'batch', pauseMs: 0, browserOptions: { observation, quota: fast }, onStep: (entry) => steps.push(entry.event) });
    assert.deepEqual(result, { completed: ['R05', 'R06'], stopped: false, reason: null });
    assert.deepEqual(steps, ['batch_started', 'probe_done', 'probe_done', 'batch_finished']);
    const clicks = ledger(paths).filter((record) => record.state === 'click_attempt_persisted');
    assert.deepEqual(clicks.map((record) => record.promptId), ['R05', 'R06']);
    assert.ok(clicks.every((record) => /^authorization:[0-9a-f]{16}$/.test(record.confirmation)));
    const again = await runAuthorizedBatch({ root: dir, campaignId: 'batch', pauseMs: 0, browserOptions: { observation, quota: fast } });
    assert.deepEqual(again.completed, []);
    assert.equal(ledger(paths).filter((record) => record.state === 'click_attempt_persisted').length, 2);
    assert.equal(readFileSync(join(paths.root, 'batch-log.jsonl'), 'utf8').trim().split('\n').length, 6);
  } finally { await simulator.close(); }
});

test('batch stops at the first unproven send and sends nothing further', async () => {
  const dir = fixtureRoot();
  const simulator = await startSimulator();
  try {
    const config = loadConfiguration(dir);
    const { paths } = createCampaign(dir, 'stuck', config, { simulation: true, targetUrl: `${simulator.origin}/fresh-stuck` });
    createAuthorization(paths, config, { campaignId: 'stuck', probeIds: ['R05', 'R06'], authorizedBy: 'operator' });
    const result = await runAuthorizedBatch({ root: dir, campaignId: 'stuck', pauseMs: 0, browserOptions: { observation, quota: fast } });
    assert.equal(result.stopped, true);
    assert.deepEqual(result.completed, ['R05']);
    assert.match(result.reason, /R05: campaign blocked/);
    assert.equal(ledger(paths).some((record) => record.promptId === 'R06'), false);
  } finally { await simulator.close(); }
});

test('a probe is refused before arming when the allowance cannot cover the rest of the list', async () => {
  const dir = fixtureRoot();
  const simulator = await startSimulator();
  try {
    const config = loadConfiguration(dir);
    const { paths } = createCampaign(dir, 'short', config, { simulation: true, targetUrl: `${simulator.origin}/fresh` });
    await assert.rejects(() => runPrompt({ root: dir, campaignId: 'short', promptId: 'R05', confirmer: async () => 'SEND R05', browserOptions: { observation, minimumQuota: 11 } }), /below the 11 still needed; nothing sent/);
    assert.equal(existsSync(paths.ledger), false);
  } finally { await simulator.close(); }
});

test('digest joins campaign evidence with stored history and inspection captures', async () => {
  const dir = fixtureRoot();
  const simulator = await startSimulator();
  try {
    const config = loadConfiguration(dir);
    const { paths } = createCampaign(dir, 'dig', config, { simulation: true, targetUrl: `${simulator.origin}/fresh` });
    createAuthorization(paths, config, { campaignId: 'dig', probeIds: ['R05'], authorizedBy: 'operator' });
    await runAuthorizedBatch({ root: dir, campaignId: 'dig', pauseMs: 0, browserOptions: { observation, quota: fast } });
    const r01 = config.probes.probes.find((item) => item.id === 'R01').text;
    const messages = { messages: [
      { type: 'user', content: 'Some other question' }, { type: 'assistant', content: 'Not this one' },
      { type: 'user', content: r01 },
      { type: 'assistant', content: 'Nagpur answer', ai_model_id: 'synthetic-model', status: 'COMPLETED', processing_time: 50.8, total_rows: 1, database_ids: null,
        sql_query: 'SELECT a FROM s.t', sql_queries: "[{'label': 1, 'query': 'WITH x AS (SELECT 1)\\nSELECT * FROM s.u JOIN s.t ON 1=1'}]",
        thinking_and_processing_events: "[{'type': 'processing_step', 'step': 'load_district_state_mapping'}, {'type': 'processing_step', 'step': 'run_sql'}]" }
    ] };
    const history = summarizeHistory([{ pathname: '/api/v1/x/conversations/:redacted/messages', responseBody: JSON.stringify(messages) }], r01);
    const listForm = JSON.parse(JSON.stringify(messages));
    Object.assign(listForm.messages[3], { sql_queries: [{ label: 1, query: 'SELECT b FROM s.v' }], thinking_and_processing_events: [{ type: 'processing_step', step: 'build_sql_agent' }, { type: 'processing_step', step: 'sql_loop_tool' }] });
    const fromLists = summarizeHistory([{ pathname: '/m/messages', responseBody: JSON.stringify(listForm) }], r01);
    assert.deepEqual(fromLists[0].processingSteps, ['build_sql_agent', 'sql_loop_tool']);
    assert.deepEqual(fromLists[0].sql.map((item) => item.tables), [['s.t'], ['s.v']]);
    assert.equal(history.length, 1);
    assert.equal(history[0].answer, 'Nagpur answer');
    assert.deepEqual(history[0].processingSteps, ['load_district_state_mapping', 'run_sql']);
    assert.deepEqual(history[0].sql.map((item) => item.tables), [['s.t'], ['s.t', 's.u']]);
    writeFileSync(join(dir, 'runs', 'inspection-network.json'), JSON.stringify({ records: [{ pathname: '/api/v1/x/conversations/:redacted/messages', responseBody: JSON.stringify(messages) }] }));
    const digest = buildDigest({ root: dir, config, campaignIds: ['dig'], extras: [{ promptId: 'R01', networkPath: 'runs/inspection-network.json' }], outputId: 'test' });
    assert.deepEqual(digest.probes, ['R01', 'R05']);
    const json = JSON.parse(readFileSync(digest.json, 'utf8'));
    assert.equal(json.probes[0].source.startsWith('inspection'), true);
    assert.equal(json.probes[1].outcome, 'completed_automatic');
    const md = readFileSync(digest.markdown, 'utf8');
    assert.match(md, /## R01: /);
    assert.match(md, /> Nagpur answer/);
    assert.match(md, /```sql\nSELECT a FROM s.t\n```/);
    assert.equal(campaignPaths(dir, 'dig').root.startsWith(dir), true);
  } finally { await simulator.close(); }
});
