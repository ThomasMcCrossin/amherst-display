import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import path from 'node:path';
import test from 'node:test';
import {
  assertAllowedModel, parseStageJson, piArgs, readResult, STAGE_MODELS, STANDARD_AGENT_TIMEOUT_MS, turnCompleted, verifyInference,
} from '../bakeoff/overnight/agent.mjs';
import { agyArgs } from '../bakeoff/agy-review.mjs';
import { registerWire } from '../bakeoff/overnight/wire.mjs';
import { approve, candidatePool, checkSnapshot, factBank, FreshnessFailure, InvalidAgentPayload } from '../bakeoff/overnight/cards.mjs';
import { exitCode, runOvernight, selectGame } from '../bakeoff/overnight/run.mjs';

const generatedAt = '2026-12-01T05:20:00.000Z';
const now = Date.parse(generatedAt) + 1000;
const gameId = 5137;
const game = offset => ({
  id: gameId - offset, date: `2026-11-${28 - offset}`, start_iso: `2026-11-${28 - offset}T19:00:00-04:00`,
  final: true, home: true, opp: { id: 2, abbr: 'VAL' }, score: { for: 4, against: 1 }, result: 'W',
  pp: { for: '2/4' }, goals: [], scorers: [], three_stars: [], attendance: 850,
});
const season = Array.from({ length: 5 }, (_, i) => game(i));
season[0].starting_goalie = { for: { id: 9, name: 'Drew Grant', sv: 42, sa: 43 } };
const board = {
  generated_at: generatedAt, team: { id: 1, abbr: 'AMH' }, season: '2026-27', season_results: season, recent: season,
  skaters: [{ id: 42, name: 'Coen Miller', last5: season.map((g, i) => ({ game_id: g.id, pts: i ? 2 : 3, g: 1, a: i ? 1 : 2 })) }],
  goalies: [{ id: 9, name: 'Drew Grant' }], next_game: { id: 5146, start_iso: '2026-12-04T19:00:00-04:00', opponent: { id: 5 } },
  standings: { divisions: [{ rows: [{ is_ramblers: true, gp: season.length }] }] }, league_leaders: {},
  source_fetched_at: Object.fromEntries(['schedule', 'schedule_prev', 'teams_overall', 'teams_special',
    'statviewtype_skaters', 'statviewtype_goalies', 'league_skaters', 'league_goalies', 'player_42',
    ...season.map(g => `gameSummary_${g.id}`)].map(key => [key, generatedAt])),
};
const generation = { ideas: [{ lead: 'latest-skaters-42', context: 'scoring-surge-42' }] };
const pool = candidatePool(factBank(board, now), generation);
const candidateIds = pool.map(row => row.item.id);
const review = (...keep) => ({ decisions: candidateIds.map(id =>
  ({ id, score: keep.includes(id) ? 90 : 40, decision: keep.includes(id) ? 'kept' : 'rejected',
    reason: keep.includes(id) ? 'Verified in the official game sheet.' : 'Less timely than the selected angles.' })) });
const combined = 'agent-latest-skaters-42-with-scoring-surge-42';
const copy = (...keep) => approve(board, gameId, review(...keep), now, { candidates: pool });

test('selects only the latest recent final during the Halifax overnight window', () => {
  assert.deepEqual(selectGame(board, () => false, now), { status: 'new-final', game_id: gameId });
  assert.deepEqual(selectGame(board, () => true, now), { status: 'already-published', game_id: gameId });
  assert.equal(selectGame(board, () => false, now + 9 * 3600000).status, 'outside-overnight-window');
  assert.equal(selectGame(board, () => false, now + 9 * 3600000, gameId).status, 'new-final');
  const upcoming = { ...board, season_results: [{ ...season[0], final: false }] };
  assert.equal(selectGame(upcoming, () => false, now).status, 'no-final');
  assert.throws(() => selectGame(board, () => false, now, gameId - 1), /latest official final/);
});

test('requires active non-retired models, high effort, zero tools and standard tier on the generation wire', () => {
  const genReq = { provider: 'opencode-go', model: 'deepseek-v4.1-flash', effort: 'high', wire_service_tier: null, tool_count: 0 };
  const genRes = { provider: 'opencode-go', id: 'chatcmpl-1', model: 'deepseek-v4.1-flash', service_tier: null, finish_reason: 'stop' };
  const genMsg = { provider: 'opencode-go', model: 'deepseek-v4.1-flash', stopReason: 'stop', content: [{ type: 'thinking', thinking: 'ok' }, { type: 'text', text: '{"ideas":[]}' }] };
  assert.doesNotThrow(() => verifyInference('generation', genReq, genRes, genMsg));
  assert.doesNotThrow(() => assertAllowedModel({ provider: 'opencode-go', model: 'deepseek-v4.1-flash', effort: 'high', service_tier: null }));

  assert.throws(() => verifyInference('generation', { ...genReq, provider: null }, genRes, genMsg), /Missing inference provider/);
  assert.throws(() => verifyInference('generation', genReq, { ...genRes, provider: 'ollama-cloud' }, genMsg), /Provider completion does not match/);
  assert.throws(() => verifyInference('generation', { ...genReq, tool_count: undefined }, genRes, genMsg), /zero exposed tools/);
  assert.throws(() => verifyInference('generation', genReq, { ...genRes, finish_reason: 'length' }, genMsg), /incomplete finish reason/);
  assert.throws(() => verifyInference('generation', { ...genReq, wire_service_tier: 'ultrafast' }, genRes, genMsg), /standard\/default inference tier/);
  assert.throws(() => verifyInference('generation', genReq, { ...genRes, service_tier: 'ultrafast' }, genMsg), /nonstandard tier/);
  assert.throws(() => verifyInference('generation', { ...genReq, model: 'wrong-model' }, genRes, genMsg),
    /Disallowed inference model for third-party router/);
  assert.throws(() => verifyInference('generation', { ...genReq, effort: 'low' }, genRes, genMsg), /Disallowed reasoning effort/);
  assert.throws(() => verifyInference('generation', { ...genReq, tool_count: 1 }, genRes, genMsg), /zero exposed tools/);
  assert.throws(() => verifyInference('generation', genReq, genRes, { ...genMsg, content: [{ type: 'toolCall', name: 'bash' }] }), /tool call/);
  assert.equal(STAGE_MODELS.review.harness, 'agy');
  assert.equal(STAGE_MODELS.review.provider, 'antigravity');
  assert.equal(STAGE_MODELS.review.model, 'gemini-helium-high');
  assert.equal(STAGE_MODELS.review.effort, 'high');

  for (const bad of [
    { provider: 'openai-codex', model: 'gpt-6.2-sol', effort: 'high' },
    { provider: 'openai', model: 'gpt-6.2-astra', effort: 'high' },
    { provider: 'ollama-cloud', model: 'kimi-k3', effort: 'high' },
    { provider: 'kimi', model: 'kimi-k3', effort: 'high' },
    { provider: 'deepseek', model: 'deepseek-v4.1-flash', effort: 'high' },
    { provider: 'ollama-cloud', model: 'deepseek/deepseek-v4.1-flash', effort: 'high' },
    { provider: 'anthropic', model: 'claude-opus-5-5', effort: 'high' },
    { provider: 'xai', model: 'grok-4.7', effort: 'high', service_tier: 'default' },
    { provider: 'ollama-cloud', model: 'grok-4.7', effort: 'high' },
    { provider: 'opencode-go', model: 'grok-4.7', effort: 'high' },
    { provider: 'opencode-go', model: 'gemini-4-argon', effort: 'high' },
    { provider: 'opencode-go', model: 'gemini-4-argon', effort: 'high', service_tier: 'ultrafast' },
    { provider: 'ollama-cloud', model: 'gemini-4-neon-high', effort: 'high' },
    { provider: 'google', model: 'gemini-4-neon-high', effort: 'high' },
    { provider: 'ollama-cloud', model: 'deepseek-v4.1-flash', effort: 'high' },
    { provider: 'vercel-ai-gateway', model: 'deepseek-v4.1-flash', effort: 'high' },
    { provider: 'some-new-router', model: 'deepseek-v4.1-flash', effort: 'high' },
    { provider: 'opencode-go', model: 'claude-opus-5-5', effort: 'high' },
    { provider: 'opencode-go', model: 'deepseek-v4.1-flash-fast', effort: 'high' },
  ]) {
    assert.throws(() => assertAllowedModel(bad), /Disallowed|standard\/default/);
  }
});

test('wire extension captures runtime provider and ignores aborted attempts across Pi auto-retries', () => {
  const handlers = new Map();
  const rows = [];
  registerWire({ on: (name, fn) => handlers.set(name, fn) }, { log: row => rows.push(row), requestDefaultTier: false });
  // Attempt 1 aborts mid-stream without finish_reason === 'stop'.
  handlers.get('before_provider_request')({ payload: { model: 'deepseek-v4.1-flash:1017', reasoning_effort: 'high' } }, { model: { provider: 'ollama-cloud' } });
  handlers.get('provider_stream_event')({ provider: 'ollama-cloud', data: { id: 'chatcmpl-abort', model: 'deepseek-v4.1-flash:1017', choices: [{ delta: { content: '{' }, finish_reason: null }] } }, { model: { provider: 'ollama-cloud' } });
  handlers.get('agent_end')({});
  assert.equal(rows.filter(r => r.event === 'completed').length, 0);
  // Attempt 2 succeeds cleanly and logs the single completed row.
  handlers.get('before_provider_request')({ payload: { model: 'deepseek-v4.1-flash:1017', reasoning_effort: 'high' } }, { model: { provider: 'ollama-cloud' } });
  handlers.get('provider_stream_event')({ provider: 'ollama-cloud', data: { id: 'chatcmpl-ok', model: 'deepseek-v4.1-flash:1017', choices: [{ finish_reason: 'stop' }], usage: { total_tokens: 42 } } }, { model: { provider: 'ollama-cloud' } });
  handlers.get('agent_end')({});
  assert.equal(rows.filter(r => r.event === 'request').length, 2);
  assert.equal(rows.filter(r => r.event === 'completed').length, 1);
  assert.deepEqual(rows.at(-1), { event: 'completed', provider: 'ollama-cloud', id: 'chatcmpl-ok', model: 'deepseek-v4.1-flash:1017', service_tier: null, finish_reason: 'stop', usage: { total_tokens: 42 } });
});

test('parses fenced stage JSON, rejects invalid JSON as InvalidAgentPayload, and reads Pi auto-retried attempts cleanly', t => {
  assert.deepEqual(parseStageJson('```json\n{"ideas":[]}\n```'), { ideas: [] });
  assert.throws(() => parseStageJson('not json'), InvalidAgentPayload);

  const parent = path.join(homedir(), '.local/state/watch-rams');
  mkdirSync(parent, { recursive: true });
  const dir = mkdtempSync(path.join(parent, 'agent-read-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  assert.equal(turnCompleted(dir), false);
  const req = { event: 'request', provider: 'opencode-go', model: 'deepseek-v4.1-flash', effort: 'high', configured_tier: 'default', wire_service_tier: null, tool_count: 0 };
  const res = { event: 'completed', provider: 'opencode-go', id: 'resp-2', model: 'deepseek-v4.1-flash', service_tier: null };
  writeFileSync(path.join(dir, 'wire.jsonl'), [req, req, res].map(r => JSON.stringify(r)).join('\n') + '\n');
  writeFileSync(path.join(dir, 'events.jsonl'), [
    { type: 'message_end', message: { role: 'assistant', provider: 'opencode-go', model: 'deepseek-v4.1-flash', stopReason: 'error', content: [] } },
    { type: 'message_end', message: { role: 'assistant', provider: 'opencode-go', model: 'deepseek-v4.1-flash', stopReason: 'stop', content: [{ type: 'text', text: '{"ideas":[]}' }] } },
  ].map(r => JSON.stringify(r)).join('\n') + '\n');
  assert.equal(turnCompleted(dir, 'generation'), true);
  const parsed = readResult(dir, 'generation');
  assert.deepEqual(parsed.result, { ideas: [] });
  assert.equal(parsed.receipt.wire_attempts, 2);
  // A disallowed provider on an earlier retried request still fails closed.
  writeFileSync(path.join(dir, 'wire.jsonl'), [{ ...req, provider: 'ollama-cloud' }, req, res].map(r => JSON.stringify(r)).join('\n') + '\n');
  assert.throws(() => readResult(dir, 'generation'), /Disallowed inference provider: ollama-cloud/);
});

test('reads first-party agy review receipts and rejects model drift, tool calls and failed status', t => {
  const parent = path.join(homedir(), '.local/state/watch-rams');
  mkdirSync(parent, { recursive: true });
  const dir = mkdtempSync(path.join(parent, 'agent-agy-read-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  mkdirSync(path.join(dir, 'workspace'));
  const init = { event: 'init', conversation_id: 'conv-1', init: { model: 'gemini-helium-high', cwd: path.join(dir, 'workspace') } };
  const result = { event: 'result', result: { conversation_id: 'conv-1', status: 'SUCCESS',
    response: '```json\n{"decisions":[]}\n```', duration_seconds: 1, num_turns: 1, usage: { input_tokens: 10 } } };
  const write = events => writeFileSync(path.join(dir, 'agy.jsonl'), events.map(row => JSON.stringify(row)).join('\n') + '\n');
  write([init, result]);
  assert.equal(turnCompleted(dir, 'review'), true);
  const parsed = readResult(dir, 'review');
  assert.deepEqual(parsed.result, { decisions: [] });
  assert.deepEqual([parsed.receipt.harness, parsed.receipt.provider, parsed.receipt.model, parsed.receipt.effort],
    ['agy', 'antigravity', 'gemini-helium-high', 'high']);
  assert.deepEqual(parsed.receipt.tool_calls, []);
  write([{ ...init, init: { ...init.init, model: 'gemini-4-neon-high' } }, result]);
  assert.throws(() => readResult(dir, 'review'), /init model does not match/);
  assert.equal(turnCompleted(dir, 'review'), false);
  write([init, { event: 'step_update', step_update: { step_index: 1, state: 'DONE', step_type: 'tool',
    tool_name: 'read_file', tool_info: { name: 'read_file', parameters: { Path: '/etc/passwd' } } } }, result]);
  assert.throws(() => readResult(dir, 'review'), /unexpected file/);
  write([{ ...result, result: { ...result.result, status: 'ERROR', error: 'quota' } }]);
  assert.throws(() => readResult(dir, 'review'), /Antigravity review did not succeed \(ERROR: quota\)/);
});

test('names the provider error when an assistant ends in error without a completion', t => {
  const parent = path.join(homedir(), '.local/state/watch-rams');
  mkdirSync(parent, { recursive: true });
  const dir = mkdtempSync(path.join(parent, 'agent-error-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  writeFileSync(path.join(dir, 'wire.jsonl'), JSON.stringify({ event: 'request', provider: 'opencode-go',
    model: 'deepseek-v4.1-flash', effort: 'high', configured_tier: 'default', wire_service_tier: null, tool_count: 0 }) + '\n');
  writeFileSync(path.join(dir, 'events.jsonl'), JSON.stringify({ type: 'message_end', message: {
    role: 'assistant', provider: 'opencode-go', model: 'deepseek-v4.1-flash', stopReason: 'error',
    errorMessage: '429 you (thomasmccrossin) have reached your monthly usage limit', content: [],
  } }) + '\n');
  assert.throws(() => readResult(dir, 'generation'),
    error => /monthly usage limit/.test(error.message) && !/0 !== 1/.test(error.message));
});

test('uses a distinct first-party agy review route beside the Pi generation route with a ten-minute budget', () => {
  assert.equal(STANDARD_AGENT_TIMEOUT_MS, 10 * 60_000);
  assert.notEqual(STAGE_MODELS.generation.model, STAGE_MODELS.review.model);
  assert.equal(STAGE_MODELS.generation.harness, 'pi');
  assert.ok(!/^xai$/i.test(STAGE_MODELS.generation.provider));
  assert.ok(!/grok/i.test(STAGE_MODELS.generation.model));
  const args = piArgs('generation', '/tmp/wire.mjs');
  assert.equal(args[args.indexOf('--provider') + 1], STAGE_MODELS.generation.provider);
  assert.equal(args[args.indexOf('--model') + 1], STAGE_MODELS.generation.model);
  assert.equal(args[args.indexOf('--thinking') + 1], 'high');
  assert.ok(args.includes('--no-tools'));
  assert.ok(args.includes('--no-session'));
  assert.ok(args.includes('--no-mcp'));
  assert.ok(!/openai|codex|gpt-|kimi|grok|xai|ultrafast/i.test(args.join(' ')));
  const review = STAGE_MODELS.review;
  assert.deepEqual([review.harness, review.provider, review.model, review.effort],
    ['agy', 'antigravity', 'gemini-helium-high', 'high']);
  const agy = agyArgs({ prompt: 'review', viaStdin: true });
  assert.ok(!agy.includes('--agent'));
  assert.deepEqual(agy.slice(0, 2), ['--model', 'gemini-helium-high']);
  assert.ok(!/opencode-go|ollama-cloud/.test(agy.join(' ')));
});

test('back-to-back finals pick the freshest unpublished final and never resurrect an older one', () => {
  const newer = { ...season[0], id: gameId + 1, date: '2026-11-29', start_iso: '2026-11-29T19:00:00-04:00' };
  const two = { ...board, season_results: [newer, ...season], recent: [newer, ...season] };
  // The earlier final failed; the newer one still arrives and is selected.
  assert.deepEqual(selectGame(two, () => false, now, gameId + 1), { status: 'new-final', game_id: gameId + 1 });
  // The earlier final published while the newer one had not: the newer one is selected.
  assert.deepEqual(selectGame(two, id => id === gameId, now, gameId + 1), { status: 'new-final', game_id: gameId + 1 });
  // Both terminal: a repeated tick does no work and reports the freshest final.
  assert.deepEqual(selectGame(two, () => true, now, gameId + 1), { status: 'already-published', game_id: gameId + 1 });
  // A newer accepted final is never replaced by an unpublished older one: once the freshest is
  // terminal, the older final is archived from its own scoped snapshot, newest first.
  // A forced rehearsal names one final: it never reaches into a different archive final.
  assert.deepEqual(selectGame(two, id => id === gameId + 1, now, gameId + 1),
    { status: 'already-published', game_id: gameId + 1 });
  // Without a force, the settled freshest final lets the older one be archived from its own
  // snapshot, newest first.
  assert.deepEqual(selectGame(two, id => id === gameId + 1, now),
    { status: 'archive-final', game_id: gameId, latest_id: gameId + 1 });
  // Manual rehearsal can only name the freshest final.
  assert.throws(() => selectGame(two, () => false, now, gameId), /latest official final/);
});

test('builds agent compositions from verified facts and caps validity at the next game', () => {
  const report = copy(combined, 'save-night-5137');
  assert.deepEqual(report.kept.map(item => ({ id: item.id, expiry: item.valid_until })), [
    { id: 'save-night-5137', expiry: '2026-12-04T23:00:00.000Z' },
    { id: combined, expiry: '2026-12-04T23:00:00.000Z' },
  ]);
  assert.equal(report.kept[1].detail, 'Recent form · Coen Miller had 5 goals and 6 assists in 5 appearances through Nov 28.');
  assert.throws(() => copy(combined, 'scoring-surge-42'), /distinct topics and players/);
  assert.throws(() => copy('home-crowd'), /Standalone attendance counts/);
});

test('rejects injected numbers, goalie projections, missing evidence and expired cards', () => {
  const facts = factBank(board, now);
  assert.throws(() => candidatePool(facts, { ideas: [{ lead: 'latest-skaters-42', context: 'save-night-5137' }] }),
    /unverified or unrelated facts/);
  assert.throws(() => candidatePool(facts, { ideas: [{ ...generation.ideas[0], headline: 'Miller scored 99 goals' }] }),
    /Unexpected JSON fields/);
  const injected = review('save-night-5137');
  injected.decisions.find(row => row.decision === 'kept').detail = 'Grant gets the nod on Friday.';
  assert.throws(() => approve(board, gameId, injected, now, { candidates: pool }), /Unexpected JSON fields/);
  const projected = pool.map(candidate => candidate.item.id === 'save-night-5137'
    ? { ...candidate, item: { ...candidate.item, headline: 'Grant starts for Amherst on Friday',
      detail: 'Drew Grant will start for Amherst.' } }
    : candidate);
  assert.throws(() => approve(board, gameId, review('save-night-5137'), now, { candidates: projected }),
    /forecast phrase near a goalie.*Drew Grant will start for Amherst/);
  const missing = { ...board, source_fetched_at: { ...board.source_fetched_at, player_42: null } };
  const noGeneration = { ideas: [] };
  const rejected = { decisions: factBank(missing, now).map(({ item }) => ({
    id: item.id, decision: item.id === 'latest-skaters-42' ? 'kept' : 'rejected', score: 90, reason: 'Claim checked carefully.',
  })) };
  assert.throws(() => approve(missing, gameId, rejected, now,
    { candidates: candidatePool(factBank(missing, now), noGeneration) }),
  /Missing or stale HockeyTech timestamp for player_42/);
  const expired = { ...board, next_game: { ...board.next_game, start_iso: '2026-12-01T05:19:00Z' } };
  assert.throws(() => approve(expired, gameId, review(combined), now,
    { candidates: candidatePool(factBank(expired, now), generation) }), /already expired/);
  assert.throws(() => checkSnapshot(board, gameId, now + 30 * 60000), /Stale or future/);
  const missingSheet = { ...board, source_fetched_at: { ...board.source_fetched_at, gameSummary_5137: null } };
  assert.throws(() => checkSnapshot(missingSheet, gameId, now), /Fresh HockeyTech source required: gameSummary_5137/);
});

test('approves the exact pool the review received and reads a later expiry as freshness', () => {
  // A rebuild at the publication clock would reject the expired fact and blame the agent for it.
  assert.throws(() => approve(board, gameId, review(combined), now),
    /approved only against the pool it received/);
  assert.equal(approve(board, gameId, review(combined), now, { candidates: pool }).kept[0].id, combined);
  assert.throws(() => approve(board, gameId, review(combined), now + 31 * 60000,
    { snapshot: () => {}, candidates: pool }), FreshnessFailure);
  // An expired card at publication is the same freshness failure, never a malformed review.
  const late = { ...board, next_game: { ...board.next_game, start_iso: new Date(now + 60_000).toISOString() } };
  assert.throws(() => approve(late, gameId, review(combined), now + 120_000,
    { candidates: candidatePool(factBank(late, now), generation) }), /already expired/);
});

function setup(t, current = board) {
  const parent = path.join(homedir(), '.local/state/watch-rams');
  mkdirSync(parent, { recursive: true });
  const root = mkdtempSync(path.join(parent, 'overnight-test-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const deploy = path.join(root, 'deploy'), state = path.join(root, 'state'), data = path.join(deploy, 'data');
  mkdirSync(data, { recursive: true });
  const live = path.join(data, 'overnight-storylines.json');
  const original = '{"lastKnownGood": true}\r\n';
  writeFileSync(live, original);
  writeFileSync(path.join(data, 'board.json'), JSON.stringify(current));
  const seen = [];
  return { deploy, state, live, original, seen, args: {
    deploy, state, clock: () => now, log: () => {},
    snapshot: run => {
      writeFileSync(path.join(run, 'board.json'), JSON.stringify(current));
      const raw = path.join(run, 'raw');
      mkdirSync(raw);
      for (const game of current.season_results) writeFileSync(path.join(raw, `gameSummary_${game.id}.json`), JSON.stringify({
        details: { id: game.id, final: '1' },
        homeTeam: { info: { id: current.team.id }, stats: { goals: game.score.for } },
        visitingTeam: { info: { id: game.opp.id }, stats: { goals: game.score.against } },
      }));
    },
    agent: (run, stage) => { seen.push(stage); return { result: stage === 'generation' ? generation : review(combined), receipt: {} }; },
    render: () => {},
    connect: async () => ({ close: async () => {}, verify: async () => {} }),
  } };
}

test('fails closed on a render rejection and writes the fresh home-final event', async t => {
  const { args, live, original, state } = setup(t);
  await assert.rejects(runOvernight({ ...args, render: () => { throw new Error('render clipping'); } }), /render clipping/);
  assert.equal(readFileSync(live, 'utf8'), original);
  const [run] = readdirSync(path.join(state, String(gameId)));
  assert.equal(JSON.parse(readFileSync(path.join(state, String(gameId), run, 'failure.json'))).stage, 'render');
  assert.equal(JSON.parse(readFileSync(path.join(state, 'home-finals', `${gameId}.json`))).game_id, gameId);
});

test('defers a tuned-away Pi before buying inference and exits with the unit success code', async t => {
  const { args, live, original, seen, state } = setup(t);
  const tunedAway = Object.assign(new Error('Pi is tuned away from Game TV rotation'), { name: 'KioskTunedAway' });
  const error = await runOvernight({ ...args, connect: async () => { throw tunedAway; } }).catch(caught => caught);
  assert.equal(error, tunedAway);
  assert.deepEqual(seen, [], 'No generation or review is bought while the Pi shows another channel');
  assert.equal(readFileSync(live, 'utf8'), original);
  const [run] = readdirSync(path.join(state, String(gameId)));
  const failure = JSON.parse(readFileSync(path.join(state, String(gameId), run, 'failure.json')));
  assert.deepEqual([failure.stage, failure.retryable], ['kiosk', true]);
  assert.equal(exitCode(error), 75);
  assert.equal(exitCode(new Error('Pi did not show candidate')), 1);
  // The next tick on rotation reuses the same run and publishes.
  assert.equal((await runOvernight(args)).status, 'published');
  assert.deepEqual(readdirSync(path.join(state, String(gameId))).filter(name => name.startsWith('run-')), [run]);
});

test('rolls back byte-for-byte if the real-kiosk gate fails after atomic replacement', async t => {
  const { args, live, original, deploy, state } = setup(t);
  await assert.rejects(runOvernight({ ...args, connect: async () => ({
    close: async () => {}, verify: async feed => {
      assert.deepEqual(JSON.parse(readFileSync(live)), feed);
      assert.deepEqual(readdirSync(path.join(deploy, 'data')).sort(), ['board.json', 'overnight-storylines.json']);
      throw new Error('Pi did not show candidate');
    },
  }) }), /Pi did not show candidate/);
  assert.equal(readFileSync(live, 'utf8'), original);
  assert.ok(!readdirSync(state).includes('publish-pending.json'));
  assert.ok(!readdirSync(path.join(state, String(gameId))).includes('published.json'));
});

// Older finals inside the seven-day window are archived by design; these tests are about a
// settled tick, so seed the earlier games as already archived.
function settleEarlierFinals(state, latestId) {
  for (const earlier of season.filter(game => game.id !== latestId)) {
    const directory = path.join(state, String(earlier.id));
    mkdirSync(directory, { recursive: true });
    writeFileSync(path.join(directory, 'archived.json'), JSON.stringify({ status: 'archived', game_id: earlier.id }));
  }
}

test('keeps an atomically verified publication and skips repeat runs with zero agent calls', async t => {
  const { args, live, seen, state } = setup(t);
  const result = await runOvernight(args);
  assert.equal(result.status, 'published');
  assert.deepEqual(result.kept, [combined]);
  const feed = JSON.parse(readFileSync(live));
  assert.equal(feed.source_generated_at, generatedAt,
    'Publish source_generated_at from the reviewed board snapshot');
  assert.deepEqual(feed.revision, [5137, 4, 1, '2026-27', 5, 5146, '2026-12-04T19:00:00-04:00'],
    'Publish the reviewed final, season and next-game revision as one tuple');
  assert.deepEqual(feed.items.map(({ id, valid_until }) => [id, valid_until]),
    [[combined, '2026-12-04T23:00:00.000Z']],
    'Serialize every approved card with its valid_until deadline, capped at the next puck drop');
  assert.equal(JSON.parse(readFileSync(path.join(state, String(gameId), 'published.json'))).game_id, gameId);
  settleEarlierFinals(state, gameId);
  assert.deepEqual(await runOvernight({ ...args, forceGame: gameId }), { status: 'already-published', game_id: gameId });
  assert.deepEqual(seen, ['generation', 'review']);
});

test('retries a transient agent timeout on the next tick, then stops with zero agent calls', async t => {
  const { args, live, original, state } = setup(t);
  let calls = 0;
  const flaky = { ...args, agent: (run, stage, input) => {
    calls++;
    if (calls === 1) throw new Error('generation agent failed: SIGKILL');
    return args.agent(run, stage, input);
  } };
  await assert.rejects(runOvernight(flaky), /generation agent failed/);
  assert.equal(readFileSync(live, 'utf8'), original);
  const gameDir = path.join(state, String(gameId));
  const [run] = readdirSync(gameDir).filter(name => name.startsWith('run-'));
  const failure = JSON.parse(readFileSync(path.join(gameDir, run, 'failure.json')));
  assert.deepEqual([failure.status, failure.retryable, failure.stage], ['failed', true, 'generation']);
  assert.ok(!readdirSync(gameDir).includes('published.json'));
  assert.equal(selectGame(board, id => existsSync(path.join(state, String(id), 'published.json')), now).status, 'new-final');
  assert.equal((await runOvernight(flaky)).status, 'published');
  settleEarlierFinals(state, gameId);
  const settledCalls = calls;
  assert.deepEqual(await runOvernight(flaky), { status: 'already-published', game_id: gameId });
  assert.equal(calls, settledCalls);
});

test('recovers a crashed unaccepted swap before advancing the game gate', async t => {
  const { args, live, original, state, seen } = setup(t);
  const gameDir = path.join(state, String(gameId)), run = path.join(gameDir, 'run-crashed');
  mkdirSync(run, { recursive: true });
  const feed = '{"interrupted":true}\n';
  writeFileSync(path.join(run, 'previous.json'), original);
  writeFileSync(path.join(run, 'feed.json'), feed);
  writeFileSync(path.join(state, 'publish-pending.json'), JSON.stringify({ game: gameDir, run, liveFile: live, had_previous: true }));
  writeFileSync(live, feed);
  const replacementDeploy = path.join(path.dirname(args.deploy), 'replacement-deploy');
  mkdirSync(path.join(replacementDeploy, 'data'), { recursive: true });
  writeFileSync(path.join(replacementDeploy, 'data', 'board.json'), JSON.stringify(board));
  assert.equal((await runOvernight({
    ...args, deploy: replacementDeploy, clock: () => now + 9 * 3600000,
  })).status, 'outside-overnight-window');
  assert.equal(readFileSync(live, 'utf8'), original);
  assert.deepEqual(seen, []);
});

// Picks the first kept player lead with a second kept fact about the same player, so one mock
// agent can serve both the live snapshot and an archive's scoped snapshot.
function adaptiveAgent() {
  const chosen = new Map();
  return (run, stage, input) => {
    if (stage === 'generation') {
      const kept = input.facts.filter(fact => fact.decision === 'kept' && fact.subject && fact.item.kind === 'player');
      for (const lead of kept) {
        const context = kept.find(other => other !== lead && other.subject === lead.subject &&
          other.item.detail !== lead.item.detail);
        if (context) {
          chosen.set(run, `agent-${lead.item.id}-with-${context.item.id}`);
          return { result: { ideas: [{ lead: lead.item.id, context: context.item.id }] }, receipt: {} };
        }
      }
      chosen.set(run, null);
      return { result: { ideas: [] }, receipt: {} };
    }
    const keep = chosen.get(run);
    return { result: { decisions: input.candidates.map(candidate => ({
      id: candidate.item.id, score: candidate.item.id === keep ? 90 : 40,
      decision: candidate.item.id === keep ? 'kept' : 'rejected',
      reason: candidate.item.id === keep ? 'Verified in the official game sheet.' : 'Less timely than the selected angles.',
    })) }, receipt: {} };
  };
}

function backToBack() {
  const newer = { ...season[0], id: gameId + 1, date: '2026-11-29', start_iso: '2026-11-29T19:00:00-04:00' };
  const twoSeason = [newer, ...season];
  return {
    ...board, season_results: twoSeason, recent: twoSeason,
    standings: { divisions: [{ rows: [{ is_ramblers: true, gp: twoSeason.length }] }] },
    skaters: board.skaters.map(player => ({ ...player,
      last5: [{ game_id: newer.id, pts: 3, g: 1, a: 2 }, ...player.last5] })),
    source_fetched_at: { ...board.source_fetched_at, [`gameSummary_${newer.id}`]: generatedAt },
  };
}

test('two ticks publish the newer final live, then archive the older one without replacing it', async t => {
  const current = backToBack(), newerId = gameId + 1;
  const { args, live, state } = setup(t, current);
  const agent = adaptiveAgent();
  const published = await runOvernight({ ...args, agent });
  assert.deepEqual([published.status, published.game_id], ['published', newerId]);
  const liveCards = readFileSync(live, 'utf8');
  assert.equal(JSON.parse(liveCards).game_id, newerId);
  // The next tick sees the fresher final already terminal and archives the earlier one.
  const archived = await runOvernight({ ...args, agent });
  assert.deepEqual([archived.status, archived.game_id, archived.latest_id, archived.live],
    ['archived', gameId, newerId, false]);
  assert.equal(readFileSync(live, 'utf8'), liveCards);
  const feed = JSON.parse(readFileSync(path.join(state, String(gameId), 'archive', 'feed.json')));
  assert.deepEqual([feed.archived, feed.live, feed.game_id, feed.scope.through_game_id, feed.revision[0]],
    [true, false, gameId, gameId, gameId]);
  assert.ok(feed.items.length >= 1 && feed.items.every(card => Date.parse(card.valid_until) > now));
  // The archived copy is scoped to the archived final: its "last game" wording names Nov 28,
  // never the fresher Nov 29 game whose cards stay on the live feed.
  const archivedCard = feed.items.find(card => card.detail.includes('Coen Miller'));
  assert.ok(archivedCard && archivedCard.detail.includes('Nov 28') && !archivedCard.detail.includes('Nov 29'));
  assert.ok(JSON.parse(liveCards).items.every(card => !card.detail.includes('Nov 28')));
  const receipt = JSON.parse(readFileSync(path.join(state, String(gameId), 'archived.json')));
  assert.deepEqual([receipt.status, receipt.kept.length > 0, receipt.live], ['archived', true, false]);
  assert.equal(existsSync(path.join(state, String(gameId), 'published.json')), false);
  // Back-to-back: the next tick advances to the final after that one instead of redoing 5137.
  assert.equal((await runOvernight({ ...args, agent })).game_id, gameId - 1);
  // Once every recent final is terminal the tick costs no agent calls.
  settleEarlierFinals(state, newerId);
  assert.deepEqual(await runOvernight({ ...args, agent }), { status: 'already-published', game_id: newerId });
});

test('records a precise refusal instead of faking an archive when the factual gate keeps nothing', async t => {
  const current = backToBack(), newerId = gameId + 1;
  const { args, live, state } = setup(t, current);
  const agent = adaptiveAgent();
  const published = await runOvernight({ ...args, agent });
  assert.equal(published.game_id, newerId);
  const liveCards = readFileSync(live, 'utf8');
  // The reviewer keeps none of the older final's candidates.
  const refusing = { ...agent, review: (run, stage, input) => ({
    result: { decisions: input.candidates.map(candidate => ({ id: candidate.item.id, score: 30,
      decision: 'rejected', reason: 'Nothing on this earlier final still reads as fresh.' })) }, receipt: {} }) };
  const refused = await runOvernight({ ...args, agent: (run, stage, input) =>
    stage === 'review' ? refusing.review(run, stage, input) : agent(run, stage, input) });
  assert.equal(refused.status, 'unavailable');
  assert.match(refused.reason, /Review must keep one to six distinct cards/);
  assert.equal(refused.archived, false);
  assert.equal(readFileSync(live, 'utf8'), liveCards);
  const terminal = JSON.parse(readFileSync(path.join(state, String(gameId), 'archive-unavailable.json')));
  assert.deepEqual([terminal.status, terminal.live, terminal.game_id], ['unavailable', false, gameId]);
  assert.equal(existsSync(path.join(state, String(gameId), 'archived.json')), false);
  assert.equal(existsSync(path.join(state, String(gameId), 'archive', 'feed.json')), false);
  // The refusal is terminal, so a later tick advances past this final instead of re-reviewing it.
  assert.equal((await runOvernight({ ...args, agent })).game_id, gameId - 1);
  assert.deepEqual(JSON.parse(readFileSync(path.join(state, String(gameId), 'archive-unavailable.json'))).reason,
    terminal.reason);
});

test('a failed archive attempt retries the earlier final, then settles it without touching the live cards', async t => {
  const current = backToBack(), newerId = gameId + 1;
  const { args, live, state } = setup(t, current);
  const agent = adaptiveAgent();
  assert.equal((await runOvernight({ ...args, agent })).game_id, newerId);
  const liveCards = readFileSync(live, 'utf8');
  let calls = 0;
  const flaky = { ...args, agent: (run, stage, input) => {
    if (stage === 'generation' && calls++ === 0) throw new Error('generation agent failed: SIGKILL');
    return agent(run, stage, input);
  } };
  const gameDir = path.join(state, String(gameId));
  await assert.rejects(runOvernight(flaky), /generation agent failed/);
  assert.equal(readFileSync(live, 'utf8'), liveCards);
  const [run] = readdirSync(gameDir).filter(name => name.startsWith('run-'));
  const failure = JSON.parse(readFileSync(path.join(gameDir, run, 'failure.json')));
  assert.deepEqual([failure.status, failure.retryable, failure.stage], ['failed', true, 'generation']);
  assert.equal(existsSync(path.join(gameDir, 'archived.json')), false);
  // The retry reuses the same run and the same snapshot, then settles the earlier final.
  assert.equal((await runOvernight(flaky)).status, 'archived');
  assert.equal(readFileSync(live, 'utf8'), liveCards);
  assert.equal(JSON.parse(readFileSync(path.join(gameDir, 'archived.json'))).game_id, gameId);
});

// The real agent writes one completed inference directory per stage attempt. The stub records the
// same shapes so a test can prove which receipt the next tick is allowed to replay.
const recordReceipt = (run, stage) => mkdirSync(path.join(run, `${stage}-1`), { recursive: true });
const entriesIn = run => readdirSync(run);

test('archives an older final by deriving its recent window from the official season rows', async t => {
  const current = backToBack(), newerId = gameId + 1;
  // The fresh board's recent list carries only the freshest final, but the older final is still an
  // official season row, so its archived window is derived from those rows instead of throwing.
  const truncated = { ...current, recent: current.recent.slice(0, 1) };
  const { args, live, state } = setup(t, truncated);
  const agent = adaptiveAgent();
  assert.equal((await runOvernight({ ...args, agent })).game_id, newerId);
  const liveCards = readFileSync(live, 'utf8');
  const archived = await runOvernight({ ...args, agent });
  assert.deepEqual([archived.status, archived.game_id, archived.latest_id, archived.live],
    ['archived', gameId, newerId, false]);
  assert.equal(readFileSync(live, 'utf8'), liveCards);
  const feed = JSON.parse(readFileSync(path.join(state, String(gameId), 'archive', 'feed.json')));
  // The derived window still ends at the archived final, never at the fresher Nov 29 game.
  assert.deepEqual([feed.revision[0], feed.scope.through_game_id], [gameId, gameId]);
  assert.ok(feed.items.length >= 1);
  assert.equal(existsSync(path.join(state, String(gameId), 'archive-unavailable.json')), false);
});

test('records a per-game disposition when the recent window cannot be projected, and advances', async t => {
  const current = backToBack(), newerId = gameId + 1;
  // The recent list disagrees with the official season rows for the older final: that game gets a
  // clear disposition instead of throwing before a refusal and blocking the queue every tick.
  const tampered = { ...current,
    recent: [current.recent[0], { ...current.recent[1], score: { for: 9, against: 0 } }] };
  const { args, live, state } = setup(t, tampered);
  const agent = adaptiveAgent();
  assert.equal((await runOvernight({ ...args, agent })).game_id, newerId);
  const liveCards = readFileSync(live, 'utf8');
  const refused = await runOvernight({ ...args, agent });
  assert.deepEqual([refused.status, refused.game_id, refused.stage], ['unavailable', gameId, 'archive-view']);
  assert.match(refused.reason, /disagrees with the official season rows/);
  assert.deepEqual([refused.live, refused.archived, refused.generation, refused.review],
    [false, false, null, null]);
  assert.equal(readFileSync(live, 'utf8'), liveCards);
  const gameDir = path.join(state, String(gameId));
  const terminal = JSON.parse(readFileSync(path.join(gameDir, 'archive-unavailable.json')));
  assert.deepEqual([terminal.status, terminal.stage, terminal.live], ['unavailable', 'archive-view', false]);
  assert.equal(existsSync(path.join(gameDir, 'archived.json')), false);
  // The disposition settles that one game: selection moves on to the final before it.
  const settled = id => ['published.json', 'archived.json', 'archive-unavailable.json']
    .some(file => existsSync(path.join(state, String(id), file)));
  assert.equal(selectGame(tampered, settled, now).game_id, gameId - 1);
});

test('retries a malformed live generation payload with a fresh receipt and no repeat review spend', async t => {
  const { args, live, original, state } = setup(t);
  let generations = 0;
  const seen = [];
  const malformed = { ...args, agent: (run, stage, input) => {
    seen.push(stage);
    if (stage === 'generation' && generations++ === 0) {
      recordReceipt(run, stage);
      return { result: { ideas: [{ lead: 'latest-skaters-42', context: 'save-night-5137' }] }, receipt: {} };
    }
    recordReceipt(run, stage);
    return args.agent(run, stage, input);
  } };
  await assert.rejects(runOvernight(malformed), /unverified or unrelated facts/);
  assert.equal(readFileSync(live, 'utf8'), original);
  const gameDir = path.join(state, String(gameId));
  const [run] = readdirSync(gameDir).filter(name => name.startsWith('run-'));
  const failure = JSON.parse(readFileSync(path.join(gameDir, run, 'failure.json')));
  assert.deepEqual([failure.retryable, failure.stage], [true, 'generation']);
  // The invalid inference is moved aside, so the next tick buys a fresh generation.
  const first = entriesIn(path.join(gameDir, run));
  assert.ok(!first.includes('generation-1'));
  assert.ok(first.some(name => /^generation-1-rejected-/.test(name)));
  assert.ok(!first.includes('review-1'));
  // The retry pays one fresh generation plus the first review, then publishes.
  assert.equal((await runOvernight(malformed)).status, 'published');
  assert.deepEqual(seen, ['generation', 'generation', 'review']);
  const retried = entriesIn(path.join(gameDir, run));
  assert.ok(retried.includes('generation-1'));
  assert.ok(retried.includes('review-1'));
});

test('retries a malformed live review payload and keeps the generation receipt', async t => {
  const { args, live, original, state } = setup(t);
  let reviews = 0;
  const flaky = { ...args, agent: (run, stage, input) => {
    recordReceipt(run, stage);
    if (stage === 'review' && reviews++ === 0) {
      return { result: { decisions: [{ id: candidateIds[0], score: 90, decision: 'kept',
        reason: 'Only one candidate reviewed.' }] }, receipt: {} };
    }
    return args.agent(run, stage, input);
  } };
  await assert.rejects(runOvernight(flaky), /Review must cover the whole pool/);
  assert.equal(readFileSync(live, 'utf8'), original);
  const gameDir = path.join(state, String(gameId));
  const [run] = readdirSync(gameDir).filter(name => name.startsWith('run-'));
  const failure = JSON.parse(readFileSync(path.join(gameDir, run, 'failure.json')));
  assert.deepEqual([failure.retryable, failure.stage], [true, 'review']);
  const first = entriesIn(path.join(gameDir, run));
  assert.ok(first.includes('generation-1'));
  assert.ok(!first.some(name => /^generation-.*-rejected-/.test(name)));
  assert.ok(first.some(name => /^review-1-rejected-/.test(name)));
  // The retry reuses the run and only pays for a fresh review, then publishes.
  assert.equal((await runOvernight(flaky)).status, 'published');
  assert.equal(JSON.parse(readFileSync(live)).items[0].id, combined);
});

test('retries a malformed archive review without re-buying the good generation receipt', async t => {
  const current = backToBack(), newerId = gameId + 1;
  const { args, live, state } = setup(t, current);
  const agent = adaptiveAgent();
  assert.equal((await runOvernight({ ...args, agent })).game_id, newerId);
  const liveCards = readFileSync(live, 'utf8');
  let malformed = true;
  const seen = [];
  const flaky = { ...args, agent: (run, stage, input) => {
    seen.push(stage);
    recordReceipt(run, stage);
    if (stage === 'review' && malformed) return { result: { decisions: [] }, receipt: {} };
    return agent(run, stage, input);
  } };
  await assert.rejects(runOvernight(flaky), /Review must cover the whole pool/);
  const gameDir = path.join(state, String(gameId));
  const [run] = readdirSync(gameDir).filter(name => name.startsWith('run-'));
  const failure = JSON.parse(readFileSync(path.join(gameDir, run, 'failure.json')));
  assert.deepEqual([failure.retryable, failure.stage], [true, 'review']);
  // Only the bad review receipt is invalidated; the good generation receipt stays payable.
  const first = entriesIn(path.join(gameDir, run));
  assert.ok(first.includes('generation-1'));
  assert.ok(!first.some(name => /^generation-.*-rejected-/.test(name)));
  assert.ok(!first.includes('review-1'));
  assert.ok(first.some(name => /^review-1-rejected-/.test(name)));
  assert.equal(existsSync(path.join(gameDir, 'archive-unavailable.json')), false);
  assert.equal(existsSync(path.join(gameDir, 'archived.json')), false);
  assert.equal(readFileSync(live, 'utf8'), liveCards);
  // The retry reuses the run, re-buys only the review, and settles the earlier final.
  malformed = false;
  assert.equal((await runOvernight(flaky)).status, 'archived');
  assert.deepEqual(seen, ['generation', 'review', 'generation', 'review']);
  assert.equal(readFileSync(live, 'utf8'), liveCards);
});

test('a card that expires during review is retried as freshness, never as a malformed response', async t => {
  const soon = { ...board, next_game: { ...board.next_game, start_iso: new Date(now + 60_000).toISOString() } };
  const { args, live, original, state } = setup(t, soon);
  let late = false;
  const expiring = { ...args, clock: () => late ? now + 120_000 : now, agent: (run, stage, input) => {
    recordReceipt(run, stage);
    if (stage === 'review') late = true;
    return args.agent(run, stage, input);
  } };
  await assert.rejects(runOvernight(expiring), /already expired/);
  assert.equal(readFileSync(live, 'utf8'), original);
  const gameDir = path.join(state, String(gameId));
  const [run] = readdirSync(gameDir).filter(name => name.startsWith('run-'));
  const failure = JSON.parse(readFileSync(path.join(gameDir, run, 'failure.json')));
  // The stage is not reusable: a stale card needs a fresh snapshot and a new generation.
  assert.deepEqual([failure.retryable, failure.stage], [true, 'facts']);
  // The reviewer answered correctly about the pool it received, so no receipt is discarded.
  const entries = entriesIn(path.join(gameDir, run));
  assert.ok(entries.includes('generation-1') && entries.includes('review-1'));
  assert.ok(!entries.some(name => /-rejected-/.test(name)));
  assert.equal(existsSync(path.join(gameDir, 'published.json')), false);
});

test('an archive that goes stale during review is retried instead of refusing the game', async t => {
  const current = backToBack(), newerId = gameId + 1;
  const { args, live, state } = setup(t, current);
  const agent = adaptiveAgent();
  assert.equal((await runOvernight({ ...args, agent })).game_id, newerId);
  const liveCards = readFileSync(live, 'utf8');
  let stale = false;
  const expiring = { ...args, clock: () => stale ? now + 31 * 60000 : now, agent: (run, stage, input) => {
    recordReceipt(run, stage);
    if (stage === 'review') stale = true;
    return agent(run, stage, input);
  } };
  await assert.rejects(runOvernight(expiring), /over 30 minutes old/);
  const gameDir = path.join(state, String(gameId));
  // A spent snapshot or a race is not this game's disposition: nothing terminal is written.
  assert.equal(existsSync(path.join(gameDir, 'archive-unavailable.json')), false);
  assert.equal(existsSync(path.join(gameDir, 'archived.json')), false);
  assert.equal(readFileSync(live, 'utf8'), liveCards);
  const [run] = readdirSync(gameDir).filter(name => name.startsWith('run-'));
  const failure = JSON.parse(readFileSync(path.join(gameDir, run, 'failure.json')));
  assert.deepEqual([failure.status, failure.retryable, failure.stage], ['failed', true, 'facts']);
  assert.ok(!entriesIn(path.join(gameDir, run)).some(name => /-rejected-/.test(name)));
  // The next tick retries from a fresh snapshot and settles the earlier final.
  stale = false;
  assert.equal((await runOvernight({ ...args, agent })).status, 'archived');
  assert.equal(readFileSync(live, 'utf8'), liveCards);
  assert.equal(JSON.parse(readFileSync(path.join(gameDir, 'archived.json'))).game_id, gameId);
});
