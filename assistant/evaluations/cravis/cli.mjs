#!/usr/bin/env node
import { existsSync, mkdirSync } from 'node:fs';
import { basename, dirname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { createInterface } from 'node:readline/promises';
import { stdin as input, stdout as output } from 'node:process';

function evaluatorRoot() { return dirname(fileURLToPath(import.meta.url)); }

function parseArgs(argv) {
  const [command, ...rest] = argv;
  const options = {};
  for (let index = 0; index < rest.length; index += 1) {
    const token = rest[index];
    if (!token.startsWith('--')) throw new Error(`Unexpected argument: ${token}`);
    const key = token.slice(2);
    const next = rest[index + 1];
    options[key] = next && !next.startsWith('--') ? rest[++index] : true;
  }
  return { command, options };
}

function campaignId(options, prefix = 'cravis') {
  return options.campaign ?? `${prefix}-${new Date().toISOString().replace(/[:.]/g, '-')}`;
}

async function terminalConfirmer(promptId, text) {
  output.write(`\n${promptId}\n${text}\n\n`);
  const readline = createInterface({ input, output });
  try { return await readline.question(`Type exactly SEND ${promptId}: `); } finally { readline.close(); }
}

async function terminalAdjudicator() {
  // With a piped confirmation nobody can answer; the run keeps `timed_out` and saves its evidence.
  if (!input.isTTY) { output.write('\nAutomatic completion was not proven and no terminal is attached; recording TIMED OUT.\n'); return 'timed_out'; }
  const readline = createInterface({ input, output });
  try {
    const value = await readline.question('Automatic completion was not proven. Type one of COMPLETED MANUAL, PARTIAL MANUAL, TIMED OUT, or UNCERTAIN: ');
    return ({ 'COMPLETED MANUAL':'completed_manual', 'PARTIAL MANUAL':'partial_manual', 'TIMED OUT':'timed_out', 'UNCERTAIN':'uncertain' })[value] ?? 'uncertain';
  } finally { readline.close(); }
}

export async function main(argv = process.argv.slice(2)) {
  const { command, options } = parseArgs(argv);
  const root = evaluatorRoot();
  if (!command || command === 'help' || options.help) {
    output.write('Usage: node assistant/evaluations/cravis/cli.mjs <simulate|capture-session|inspect-dom|recon|capture-ui|campaign|authorize|run-probes|history|digest|resolve-block|reobserve|review|report> [--campaign <id>] [--prompt <P01..P08|R01..R10>] [--import-parent <campaign>] [--headed]\nLive commands run without a visible window unless --headed is given; capture-session (sign-in) is always visible.\n');
    return 0;
  }
  const { loadConfiguration } = await import('./lib/config.mjs');
  const config = loadConfiguration(root);

  if (command === 'capture-session') {
    const { readOriginApprovals } = await import('./lib/config.mjs');
    const { captureSession } = await import('./lib/auth.mjs');
    const approvals = [...new Set([...config.targets.approvedOrigins, ...readOriginApprovals(resolve(root, '.auth/origin-approvals.json'))])];
    const path = await captureSession({ root, targetUrl: options.target ?? config.targets.defaultOrigin, approvedOrigins: approvals });
    output.write(`Session state saved beneath the evaluator auth directory: ${basename(path)}\n`);
    return 0;
  }

  if (command === 'simulate') {
    const { startSimulator } = await import('./lib/simulator.mjs');
    const { createCampaign, runPrompt, runZeroSendRecon } = await import('./lib/campaign.mjs');
    const simulator = await startSimulator();
    const id = campaignId(options, 'simulation');
    try {
      await runZeroSendRecon({ root, simulation: true, simulatorOrigin: simulator.origin });
      createCampaign(root, id, config, { simulation: true, targetUrl: simulator.origin });
      const result = await runPrompt({ root, campaignId: id, promptId: options.prompt ?? 'P01', confirmer: async (promptId) => `SEND ${promptId}`, browserOptions: { observation: { timeoutMs: 10000, stableMs: 500, pollMs: 50 } } });
      output.write(`${JSON.stringify(result, null, 2)}\n`);
    } finally { await simulator.close(); }
    return 0;
  }

  if (command === 'recon') {
    const { runZeroSendRecon } = await import('./lib/campaign.mjs');
    const result = await runZeroSendRecon({ root, targetUrl: options.target, headless: options.headed !== true });
    output.write(`${JSON.stringify(result, null, 2)}\n`);
    return 0;
  }

  if (command === 'inspect-dom') {
    const { runDomInspection } = await import('./lib/campaign.mjs');
    const result = await runDomInspection({ root, inspectionId: campaignId(options, 'dom'), targetUrl: options.target, openHistoryText: typeof options['open-history'] === 'string' ? options['open-history'] : null });
    output.write(`${JSON.stringify(result, null, 2)}\n`);
    return 0;
  }

  if (command === 'capture-ui') {
    const { runUiInspection } = await import('./lib/campaign.mjs');
    const result = await runUiInspection({ root, inspectionId: campaignId(options, 'inspection'), targetUrl: options.target, headless: options.headed !== true });
    output.write(`${JSON.stringify(result, null, 2)}\n`);
    return 0;
  }

  if (command === 'campaign') {
    const { createCampaign, runPrompt, campaignPaths } = await import('./lib/campaign.mjs');
    const id = campaignId(options);
    const predeclaredNaDimensions = options['na-dimensions'] ? String(options['na-dimensions']).split(',').map((value) => value.trim()).filter(Boolean) : [];
    if (!existsSync(campaignPaths(root, id).campaign)) createCampaign(root, id, config, { targetUrl: options.target ?? null, predeclaredNaDimensions });
    const promptId = options.prompt ?? 'P01';
    const result = await runPrompt({ root, campaignId: id, promptId, confirmer: terminalConfirmer, importParent: typeof options['import-parent'] === 'string' ? options['import-parent'] : null,
      browserOptions: { headless: options.headed !== true, adjudicator: terminalAdjudicator, observation: { timeoutMs: 600000 } } });
    output.write(`${JSON.stringify(result, null, 2)}\n`);
    return 0;
  }

  if (command === 'authorize') {
    if (!options.campaign || typeof options.probes !== 'string') throw new Error('authorize requires --campaign <id> --probes R04,R05,... --by <who>');
    const { campaignPaths, createCampaign } = await import('./lib/campaign.mjs');
    const { createAuthorization, DEFAULT_AUTHORIZATION_DAYS } = await import('./lib/authorization.mjs');
    const paths = campaignPaths(root, options.campaign);
    if (!existsSync(paths.campaign)) createCampaign(root, options.campaign, config, { targetUrl: options.target ?? null });
    const record = createAuthorization(paths, config, { campaignId: options.campaign, probeIds: options.probes.split(',').map((id) => id.trim()).filter(Boolean),
      authorizedBy: typeof options.by === 'string' ? options.by : '', days: options.days ? Number(options.days) : DEFAULT_AUTHORIZATION_DAYS });
    output.write(`${JSON.stringify(record, null, 2)}\n`);
    return 0;
  }

  if (command === 'run-probes') {
    if (!options.campaign) throw new Error('run-probes requires --campaign <id>');
    const { runAuthorizedBatch, captureConversationHistory } = await import('./lib/campaign.mjs');
    const headless = options.headed !== true;
    const result = await runAuthorizedBatch({ root, campaignId: options.campaign, importParent: typeof options['import-parent'] === 'string' ? options['import-parent'] : null,
      headless, pauseMs: options['pause-ms'] ? Number(options['pause-ms']) : 20000, browserOptions: { observation: { timeoutMs: 600000 } },
      onStep: (entry) => output.write(`${JSON.stringify(entry)}\n`) });
    // Stored history is read-only and free; a failure here never affects the sends above.
    if (result.completed.length) {
      try { output.write(`${JSON.stringify({ history: await captureConversationHistory({ root, campaignId: options.campaign, promptIds: result.completed, headless }) })}\n`); }
      catch (error) { output.write(`${JSON.stringify({ historyError: String(error.message) })}\n`); }
    }
    output.write(`${JSON.stringify(result, null, 2)}\n`);
    return result.stopped ? 1 : 0;
  }

  if (command === 'history') {
    if (!options.campaign) throw new Error('history requires --campaign <id>');
    const { captureConversationHistory } = await import('./lib/campaign.mjs');
    const promptIds = typeof options.prompts === 'string' ? options.prompts.split(',').map((id) => id.trim()) : null;
    output.write(`${JSON.stringify(await captureConversationHistory({ root, campaignId: options.campaign, promptIds, headless: options.headed !== true }), null, 2)}\n`);
    return 0;
  }

  if (command === 'digest') {
    if (typeof options.campaigns !== 'string') throw new Error('digest requires --campaigns <id,id> [--include R01=runs/<dir>/network.json] [--out <id>]');
    const { buildDigest } = await import('./lib/digest.mjs');
    const extras = typeof options.include === 'string' ? options.include.split(',').map((item) => { const [promptId, networkPath] = item.split('='); return { promptId, networkPath }; }) : [];
    const outputId = typeof options.out === 'string' ? options.out : new Date().toISOString().slice(0, 10);
    output.write(`${JSON.stringify(buildDigest({ root, config, campaignIds: options.campaigns.split(','), extras, outputId }), null, 2)}\n`);
    return 0;
  }

  if (command === 'resolve-block') {
    if (!options.campaign) throw new Error('resolve-block requires --campaign <id>');
    const { resolveCampaignBlock } = await import('./lib/campaign.mjs');
    const result = await resolveCampaignBlock({ root, campaignId: options.campaign, headless: options.headed !== true });
    output.write(`${JSON.stringify(result, null, 2)}\n`);
    return result.resolved ? 0 : 1;
  }

  if (command === 'reobserve') {
    if (!options.campaign || !options.prompt) throw new Error('reobserve requires --campaign <id> --prompt <id>');
    const { reobservePrompt } = await import('./lib/campaign.mjs');
    const result = reobservePrompt({ root, campaignId: options.campaign, promptId: options.prompt });
    output.write(`${JSON.stringify(result, null, 2)}\n`);
    return 0;
  }

  if (command === 'review') {
    if (!options.campaign) throw new Error('review requires --campaign <id>');
    const { campaignPaths } = await import('./lib/campaign.mjs');
    const { createReviewLock, writeReviewLock } = await import('./lib/review.mjs');
    const { readJson } = await import('./lib/config.mjs');
    const paths = campaignPaths(root, options.campaign);
    const review = readJson(paths.reviewInput);
    const campaign = readJson(paths.campaign);
    const scopePromptIds = review.scopePromptIds ?? ['P01','P02','P03','P04','P05','P06','P07','P08'];
    const lock = createReviewLock({ campaignId: campaign.id, reviewer: review.reviewer, scores: review.scores, overrideNotes: review.overrideNotes ?? [], scopePromptIds, predeclaredNaDimensions: campaign.predeclaredNaDimensions ?? [], rubric: config.rubric, paths: { promptConfigPath: config.paths.promptPath, rubricPath: config.paths.rubricPath, ledgerPath: paths.ledger, evidenceManifestPath: paths.evidenceManifest, promptResultsPath: paths.promptResults } });
    writeReviewLock(paths.reviewLock, lock);
    output.write(`Review lock created: ${paths.reviewLock}\nDigest: ${lock.digest}\nScope: ${scopePromptIds.join(', ')}\n`);
    return 0;
  }

  if (command === 'report') {
    if (!options.campaign) throw new Error('report requires --campaign <id>');
    const { campaignPaths } = await import('./lib/campaign.mjs');
    const { verifyReviewLock } = await import('./lib/review.mjs');
    const { generateReports, readCampaignReportInputs } = await import('./lib/reporting.mjs');
    const paths = campaignPaths(root, options.campaign);
    const reviewPaths = { promptConfigPath: config.paths.promptPath, rubricPath: config.paths.rubricPath, ledgerPath: paths.ledger, evidenceManifestPath: paths.evidenceManifest, promptResultsPath: paths.promptResults };
    const lock = verifyReviewLock(paths.reviewLock, { campaignId: options.campaign, paths: reviewPaths, rubric: config.rubric, requireComplete: true });
    const reportInputs = readCampaignReportInputs(paths.root);
    const outputRoot = resolve(root, 'reports', options.campaign); mkdirSync(outputRoot, { recursive: true });
    const files = generateReports({ outputRoot, rubric: config.rubric, lock, predeclaredNaDimensions: reportInputs.campaign.predeclaredNaDimensions, ...reportInputs });
    output.write(`${JSON.stringify(files, null, 2)}\n`);
    return 0;
  }
  throw new Error(`Unknown command: ${command}`);
}

if (import.meta.url === pathToFileURL(resolve(process.argv[1] ?? '')).href) {
  // The grace timer is unref'd: it never delays a clean exit, but if a stray handle (a browser
  // helper process) keeps the process alive after the command has finished, it ends it, so a
  // background batch always reports back (CHG-0842).
  const finish = (code) => { process.exitCode = code; setTimeout(() => process.exit(code), 10000).unref(); };
  main().then(finish).catch((error) => { console.error(error.message); finish(1); });
}
