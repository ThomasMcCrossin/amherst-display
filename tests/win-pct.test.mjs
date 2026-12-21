import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import * as fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { formatPct, official, snapshot } from '../bakeoff/win_pct/data.mjs';
import { frameHtml, renderFrame } from '../bakeoff/win_pct/frame.mjs';
import { fixture } from '../bakeoff/win_pct/preview.mjs';
import { update } from '../bakeoff/win_pct/update.mjs';
import {
  assertAllowedVisionModel, parseVerdictJson, reviewArgs, verifyReview, WIN_PCT_REVIEW_POLICY,
} from '../bakeoff/win_pct/review.mjs';
import { pngHashes, registerVisionWire } from '../bakeoff/win_pct/vision-wire.mjs';
import { reconcileWinPct, runWinPct } from '../bakeoff/overnight/run.mjs';
import { launchLocalBrowser } from '../scripts/browser.mjs';

const sha256 = value => createHash('sha256').update(value).digest('hex');

// ---------------------------------------------------------------------------
// 1. Official data, snapshot math and fail-closed acquisition
// ---------------------------------------------------------------------------

function scheduleRows() {
  const row = (id, date, { homeTeam = '1', visitingTeam = '2', homeCode = 'AMH', visitingCode = 'CAM',
    homeCity = 'Amherst', visitingCity = 'Campbellton', homeGoals = '0', visitingGoals = '0',
    final = '1', overtime = '0', shootout = '0' } = {}) => ({
    game_id: id, season_id: '46', date_played: date, home_team: homeTeam, visiting_team: visitingTeam,
    home_team_code: homeCode, visiting_team_code: visitingCode,
    home_team_city: homeCity, visiting_team_city: visitingCity,
    home_goal_count: homeGoals, visiting_goal_count: visitingGoals,
    final, overtime, shootout,
  });
  return [
    row('30', '2026-10-10', { homeTeam: '1', visitingTeam: '5', homeCode: 'AMH', visitingCode: 'TRU', homeCity: 'Amherst', visitingCity: 'Truro', homeGoals: '4', visitingGoals: '2' }),
    row('37', '2026-10-18', { homeTeam: '1', visitingTeam: '6', homeCode: 'AMH', visitingCode: 'MIR', homeCity: 'Amherst', visitingCity: 'Miramichi', homeGoals: '4', visitingGoals: '3', shootout: '1' }),
    row('31', '2026-10-10', { homeTeam: '3', visitingTeam: '1', homeCode: 'VAL', visitingCode: 'AMH', homeCity: 'Valley', visitingCity: 'Amherst', homeGoals: '1', visitingGoals: '3' }),
    row('29', '2026-10-08', { homeTeam: '1', visitingTeam: '2', homeCode: 'AMH', visitingCode: 'CAM', homeCity: 'Amherst', visitingCity: 'Campbellton', homeGoals: '2', visitingGoals: '3', overtime: '1' }),
    row('32', '2026-10-12', { homeTeam: '1', visitingTeam: '4', homeCode: 'AMH', visitingCode: 'SWC', homeCity: 'Amherst', visitingCity: 'Summerside', homeGoals: '2', visitingGoals: '3', shootout: '1' }),
    row('33', '2026-10-14', { homeTeam: '7', visitingTeam: '1', homeCode: 'GFR', visitingCode: 'AMH', homeCity: 'Grand Falls', visitingCity: 'Amherst', homeGoals: '4', visitingGoals: '1' }),
    row('34', '2026-10-16', { homeTeam: '1', visitingTeam: '8', homeCode: 'AMH', visitingCode: 'EDM', homeCity: 'Amherst', visitingCity: 'Edmundston', homeGoals: '3', visitingGoals: '2', overtime: '1' }),
    // Unfinished Amherst game and a finished game between two other teams.
    row('35', '2026-10-19', { homeTeam: '1', visitingTeam: '2', homeCode: 'AMH', visitingCode: 'CAM', homeCity: 'Amherst', visitingCity: 'Campbellton', final: '0' }),
    row('36', '2026-10-20', { homeTeam: '8', visitingTeam: '9', homeCode: 'EDM', visitingCode: 'TRU', homeCity: 'Edmundston', visitingCity: 'Truro', homeGoals: '1', visitingGoals: '2' }),
  ];
}

function sheetFor(rows) {
  return async id => {
    const row = rows.find(r => String(r.game_id) === String(id));
    assert.ok(row, `fixture missing row ${id}`);
    const so = row.shootout === '1';
    const ot = row.overtime === '1';
    return {
      details: {
        id: row.game_id,
        seasonId: row.season_id,
        final: row.final,
        GameDateISO8601: `${row.date_played}T19:00:00-04:00`,
        status: so ? 'Final / SO' : ot ? 'Final / OT' : 'Final',
      },
      homeTeam: { info: { id: row.home_team }, stats: { goals: Number(row.home_goal_count), goalCount: 99 } },
      visitingTeam: { info: { id: row.visiting_team }, stats: { goals: Number(row.visiting_goal_count) } },
      periods: Array.from({ length: ot ? 4 : 3 }, () => ({})),
      ...(so ? { shootoutDetails: { winner: row.home_team } } : {}),
    };
  };
}

const schedule = () => ({ rows: scheduleRows() });
const sheet = sheetFor(scheduleRows());

test('formatPct formats null/zero/typical/full values deterministically', () => {
  assert.equal(formatPct(null), '—');
  assert.equal(formatPct(undefined), '—');
  assert.equal(formatPct(NaN), '—');
  assert.equal(formatPct(Infinity), '—');
  assert.equal(formatPct(0), '.000');
  assert.equal(formatPct(-0.2), '.000');
  assert.equal(formatPct(0.0004), '.000');
  assert.equal(formatPct(0.4), '.400');
  assert.equal(formatPct(0.5), '.500');
  assert.equal(formatPct(2 / 3), '.667');
  assert.equal(formatPct(0.9996), '1.000');
  assert.equal(formatPct(1), '1.000');
});

test('official() orders home and away finals chronologically, breaks date ties by numeric game_id, and computes all aggregates', async () => {
  const d = await official('30', schedule, sheet);
  assert.equal(d.season, '2026-27');
  assert.equal(d.source, 'HockeyTech');
  assert.deepEqual(d.games.map(g => g.id), ['29', '30', '31', '32', '33', '34', '37']);
  assert.deepEqual(d.games.map(g => g.result), ['OTL', 'W', 'W', 'SOL', 'L', 'W', 'W']);
  assert.deepEqual(d.games.map(g => g.decision), ['OT', 'REG', 'REG', 'SO', 'REG', 'OT', 'SO']);
  assert.deepEqual(d.games.map(g => g.home), [true, true, false, true, false, true, true]);
  // Home and road scores are normalized into Amherst's goalsFor/goalsAgainst.
  assert.deepEqual(d.games.map(g => [g.id, g.goalsFor, g.goalsAgainst]), [
    ['29', 2, 3], ['30', 4, 2], ['31', 3, 1], ['32', 2, 3], ['33', 1, 4], ['34', 3, 2], ['37', 4, 3],
  ]);

  assert.equal(d.gamesPlayed, 7);
  assert.equal(d.record.w, 4);
  assert.equal(d.record.l, 1);
  assert.equal(d.record.otl, 1);
  assert.equal(d.record.sol, 1);
  assert.equal(d.record.pts, 10);
  assert.equal(d.record.formatted, '4-1-1-1');
  assert.equal(d.currentWinPct, 4 / 7);
  assert.equal(d.currentPtsPct, 10 / 14);
  assert.equal(d.games.at(-1).winPct, 4 / 7);
  assert.equal(d.games.at(-1).ptsPct, 10 / 14);

  assert.equal(d.last5.gp, 5);
  assert.equal(d.last5.w, 3);
  assert.equal(d.last5.l, 1);
  assert.equal(d.last5.otl, 0);
  assert.equal(d.last5.sol, 1);
  assert.equal(d.last5.formatted, '3-1-0-1');
  assert.equal(d.last5.winPct, 3 / 5);
  assert.deepEqual(d.last5.results, ['W', 'SOL', 'L', 'W', 'W']);
  assert.equal(d.last5.priorWinPct, 1 / 2);

  assert.deepEqual(d.splits.home, { gp: 5, w: 3, l: 0, otl: 1, sol: 1, formatted: '3-0-1-1', winPct: 3 / 5 });
  assert.deepEqual(d.splits.road, { gp: 2, w: 1, l: 1, otl: 0, sol: 0, formatted: '1-1-0-0', winPct: 1 / 2 });
  assert.deepEqual(d.streak, { type: 'W', count: 2, label: 'W2' });
  assert.equal(d.latest.id, '37');
  assert.equal(d.peak.gameNumber, 3);
  assert.equal(d.peak.date, '2026-10-10');
  assert.equal(d.low.gameNumber, 1);
  assert.equal(d.low.winPct, 0);
  // A later shootout win is a W, not an OTL; earlier OT/SO losses are distinguished from regulation losses.
  assert.equal(d.games.find(g => g.id === '34').result, 'W');
  assert.equal(d.games.find(g => g.id === '29').result, 'OTL');
  assert.equal(d.games.find(g => g.id === '32').result, 'SOL');
  assert.equal(d.games.find(g => g.id === '33').result, 'L');
});

test('official() ignores unfinished and non-Amherst games and rejects unknown game IDs', async () => {
  assert.equal(await official('35', schedule, sheet), null);
  assert.equal(await official('36', schedule, sheet), null);
  await assert.rejects(official('999', schedule, sheet), /Unknown game/);
});

test('official() fails closed on tied/conflicting scores, identity/date mismatches and OT/SO marker conflicts', async () => {
  const rows = scheduleRows();
  const baseSheet = sheetFor(rows);
  const withGame = async (id, mutate) => {
    const box = await baseSheet(id);
    await mutate(box);
    return box;
  };

  await assert.rejects(official('30', schedule, id => withGame(id, b => { b.homeTeam.stats.goals = 2; })),
    /Tied or conflicting final score/);
  await assert.rejects(official('30', schedule, id => withGame(id, b => { b.homeTeam.stats.goals = 5; })),
    /Tied or conflicting final score/);
  await assert.rejects(official('30', schedule, id => withGame(id, b => { b.details.id = '999'; })),
    /Game sheet identity\/final mismatch/);
  await assert.rejects(official('30', schedule, id => withGame(id, b => { b.homeTeam.info.id = 8; })),
    /Game sheet identity\/final mismatch/);
  await assert.rejects(official('30', schedule, id => withGame(id, b => { b.details.final = '0'; })),
    /Game sheet identity\/final mismatch/);
  await assert.rejects(official('30', schedule, id => withGame(id, b => { b.details.GameDateISO8601 = '2026-10-11T19:00:00-04:00'; })),
    /Invalid date or opponent/);

  // Schedule says OT, sheet shows a regulation 3-period game.
  await assert.rejects(official('34', schedule, async id => {
    const b = await baseSheet(id);
    b.details.status = 'Final';
    b.periods = [{}, {}, {}];
    return b;
  }), /Conflicting overtime\/shootout marker/);
  // Schedule says SO, sheet has no shootout details or SO status.
  await assert.rejects(official('32', schedule, async id => {
    const b = await baseSheet(id);
    b.details.status = 'Final';
    delete b.shootoutDetails;
    return b;
  }), /Conflicting overtime\/shootout marker/);
  // Schedule says regulation, sheet reveals OT.
  await assert.rejects(official('30', schedule, async id => {
    const b = await baseSheet(id);
    b.details.status = 'Final / OT';
    b.periods = [{}, {}, {}, {}];
    return b;
  }), /Conflicting overtime\/shootout marker/);

  assert.throws(() => snapshot([{ id: '1', goalsFor: 2, goalsAgainst: 2, result: 'L' }], '2026-27'),
    /Invalid or tied final score/);
  assert.throws(() => snapshot([{ id: '1', goalsFor: 3, goalsAgainst: 1, result: 'L' }], '2026-27'),
    /Result disagrees with final score/);
  assert.throws(() => snapshot([{ id: '1', goalsFor: 1, goalsAgainst: 3, result: 'W' }], '2026-27'),
    /Result disagrees with final score/);
  assert.doesNotThrow(() => snapshot([{ id: '1', goalsFor: 2, goalsAgainst: 3, result: 'OTL' }], '2026-27'));
  assert.doesNotThrow(() => snapshot([{ id: '1', goalsFor: 2, goalsAgainst: 3, result: 'SOL' }], '2026-27'));
});

// ---------------------------------------------------------------------------
// 2. Visual QA review gate and vision wire
// ---------------------------------------------------------------------------

const reviewSnapshot = () => snapshot([
  { id: '4992', date: '2026-10-03', home: true, city: 'Truro', opponent: 'TRU', homeGoals: 4, awayGoals: 2, goalsFor: 4, goalsAgainst: 2, result: 'W', decision: 'REG' },
  { id: '5002', date: '2026-10-05', home: false, city: 'Valley', opponent: 'VAL', homeGoals: 1, awayGoals: 3, goalsFor: 3, goalsAgainst: 1, result: 'W', decision: 'REG' },
  { id: '5176', date: '2026-10-07', home: true, city: 'Campbellton', opponent: 'CAM', homeGoals: 2, awayGoals: 3, goalsFor: 2, goalsAgainst: 3, result: 'SOL', decision: 'SO' },
], '2026-27', 'HockeyTech');

function verdict(snap = reviewSnapshot(), extra = {}) {
  return {
    verdict: 'PASS',
    reportedWinPct: formatPct(snap.currentWinPct),
    reportedRecord: snap.record.formatted,
    gamesPlayed: snap.gamesPlayed,
    noInternalGameIds: true,
    observations: ['The hero win percentage is large and legible at the left rail.', 'The gold cumulative curve ends at the latest beacon near .667.'],
    defects: [],
    ...extra,
  };
}

function wireRequest(hash, extra = {}) {
  return {
    event: 'request', provider: WIN_PCT_REVIEW_POLICY.provider, model: WIN_PCT_REVIEW_POLICY.model,
    effort: WIN_PCT_REVIEW_POLICY.effort, service_tier: null, tool_count: 0, images: [hash], ...extra,
  };
}

function wireCompleted(extra = {}) {
  return {
    event: 'completed', id: 'resp-1', provider: WIN_PCT_REVIEW_POLICY.provider,
    model: WIN_PCT_REVIEW_POLICY.model, service_tier: null, ...extra,
  };
}

test('verifyReview accepts valid null/default tier, fenced JSON and auto-retried requests', () => {
  const snap = reviewSnapshot();
  const hash = 'exact-png-hash';
  const raw = JSON.stringify(verdict(snap));
  const req = wireRequest(hash);
  const res = wireCompleted();

  assert.equal(verifyReview(raw, [req, res], hash, snap).verdict, 'PASS');
  assert.equal(verifyReview(raw, [wireRequest(hash, { service_tier: 'default' }), wireCompleted({ service_tier: 'default' })], hash, snap).verdict, 'PASS');

  const fenced = '```json\n' + raw + '\n```';
  assert.deepEqual(parseVerdictJson(fenced), verdict(snap));
  assert.deepEqual(parseVerdictJson('  ```\n' + raw + '\n```  '), verdict(snap));
  assert.equal(verifyReview(fenced, [req, res], hash, snap).verdict, 'PASS');

  const retried = verifyReview(raw, [req, req, res], hash, snap);
  assert.equal(retried.wire.length, 2);
  assert.equal(retried.wire_attempts, 2);
  assert.deepEqual(retried.wire, [req, res]);

  // Earlier retried attempts must also obey policy and attach the exact image.
  assert.throws(() => verifyReview(raw, [wireRequest(hash, { provider: 'ollama-cloud' }), req, res], hash, snap),
    /Unverified model\/effort\/tier/);
  assert.throws(() => verifyReview(raw, [wireRequest('substituted'), req, res], hash, snap),
    /Original PNG was not attached/);
  assert.throws(() => verifyReview(raw, [req, req, res, res], hash, snap),
    /Missing or duplicate provider completion/);
});

test('verifyReview rejects substituted PNG, tool use, disallowed tiers/effort and wrong providers/models', () => {
  const snap = reviewSnapshot();
  const hash = 'exact-png-hash';
  const raw = JSON.stringify(verdict(snap));
  const req = wireRequest(hash);
  const res = wireCompleted();

  for (const delta of [
    { images: ['other'] },
    { images: [] },
    { images: [hash, 'other'] },
    { tool_count: 1 },
    { tool_count: undefined },
    { effort: 'low' },
    { effort: 'medium' },
    { service_tier: 'ultrafast' },
    { model: 'gemini-4-argon-ultrafast' },
    { provider: null },
    { provider: 'xai', model: 'gemini-4-argon' },
    { provider: 'openai-codex', model: 'gpt-6.2-sol' },
    { provider: 'openai', model: 'gpt-5' },
    { provider: 'kimi', model: 'kimi-k3' },
    { provider: 'ollama-cloud', model: 'kimi-k3' },
    { provider: 'deepseek', model: 'deepseek-v4.1-flash' },
    { provider: 'opencode-go', model: 'deepseek/deepseek-v4.1-flash' },
    { provider: 'anthropic', model: 'claude-opus-5-5' },
    { provider: 'opencode-go', model: 'claude-sonnet-5-5' },
    { provider: 'opencode-go', model: 'grok-4.7' },
  ]) {
    assert.throws(() => verifyReview(raw, [{ ...req, ...delta }, res], hash, snap), /Disallowed|Unverified|Original PNG|standard\/default|Missing vision review/);
  }
  for (const delta of [
    { id: null },
    { provider: 'ollama-cloud' },
    { model: 'gemini-4-argon-ultrafast' },
    { service_tier: 'ultrafast' },
  ]) {
    assert.throws(() => verifyReview(raw, [req, { ...res, ...delta }], hash, snap), /Unverified model\/effort\/tier/);
  }
});

test('verifyReview rejects PASS with defects and wrong reported facts', () => {
  const snap = reviewSnapshot();
  const hash = 'exact-png-hash';
  const req = wireRequest(hash);
  const res = wireCompleted();
  const raw = JSON.stringify(verdict(snap));

  assert.throws(() => verifyReview(JSON.stringify(verdict(snap, { defects: ['Date label overlaps tick'] })), [req, res], hash, snap),
    /Incomplete visual verdict/);
  assert.throws(() => verifyReview(JSON.stringify(verdict(snap, { verdict: 'FAIL', defects: [] })), [req, res], hash, snap),
    /Incomplete visual verdict/);
  assert.throws(() => verifyReview(JSON.stringify(verdict(snap, { verdict: 'MAYBE' })), [req, res], hash, snap),
    /Incomplete visual verdict/);
  assert.throws(() => verifyReview(JSON.stringify(verdict(snap, { observations: ['Too short'] })), [req, res], hash, snap),
    /Incomplete visual verdict/);
  assert.throws(() => verifyReview(JSON.stringify(verdict(snap, { observations: ['Only one sufficiently long observation.'] })), [req, res], hash, snap),
    /Incomplete visual verdict/);

  assert.throws(() => verifyReview(JSON.stringify(verdict(snap, { reportedWinPct: '.500' })), [req, res], hash, snap),
    /Observed hero win % disagrees/);
  assert.throws(() => verifyReview(JSON.stringify(verdict(snap, { reportedRecord: '9-9-0-0' })), [req, res], hash, snap),
    /Observed record disagrees/);
  assert.throws(() => verifyReview(JSON.stringify(verdict(snap, { gamesPlayed: 4 })), [req, res], hash, snap),
    /Observed games played disagrees/);
  assert.throws(() => verifyReview(JSON.stringify(verdict(snap, { noInternalGameIds: false })), [req, res], hash, snap),
    /Internal HockeyTech game IDs must not appear/);
  assert.throws(() => verifyReview(JSON.stringify(verdict(snap, { noInternalGameIds: undefined })), [req, res], hash, snap),
    /Internal HockeyTech game IDs must not appear/);
  assert.equal(verifyReview(raw, [req, res], hash, snap).verdict, 'PASS');
});

test('assertAllowedVisionModel and reviewArgs enforce the strict no-tools policy', () => {
  assert.deepEqual(WIN_PCT_REVIEW_POLICY, {
    provider: 'opencode-go', model: 'gemini-4-argon', effort: 'high', service_tier: null,
  });
  assert.doesNotThrow(() => assertAllowedVisionModel({ provider: 'opencode-go', model: 'gemini-4-argon', effort: 'high', service_tier: null }));
  assert.doesNotThrow(() => assertAllowedVisionModel({ provider: 'opencode-go', model: 'gemini-4-argon', effort: 'xhigh', service_tier: 'default' }));

  for (const bad of [
    { provider: 'xai', model: 'grok-4.7', effort: 'high', service_tier: 'default' },
    { provider: 'ollama-cloud', model: 'grok-4.7', effort: 'high', service_tier: 'default' },
    { provider: 'openai-codex', model: 'gpt-6.2-sol', effort: 'high', service_tier: null },
    { provider: 'openai', model: 'gpt-5', effort: 'high', service_tier: null },
    { provider: 'ollama-cloud', model: 'kimi-k3', effort: 'high', service_tier: null },
    { provider: 'kimi', model: 'kimi-k3', effort: 'high', service_tier: null },
    { provider: 'deepseek', model: 'deepseek-v4.1-flash', effort: 'high', service_tier: null },
    { provider: 'opencode-go', model: 'deepseek/deepseek-v4.1-flash', effort: 'high', service_tier: null },
    { provider: 'anthropic', model: 'claude-opus-5-5', effort: 'high', service_tier: null },
    { provider: 'opencode-go', model: 'claude-sonnet-5-5', effort: 'high', service_tier: null },
    { provider: 'opencode-go', model: 'gemini-4-argon', effort: 'low', service_tier: null },
    { provider: 'opencode-go', model: 'gemini-4-argon', effort: 'high', service_tier: 'ultrafast' },
    { provider: '', model: 'gemini-4-argon', effort: 'high', service_tier: null },
    { provider: 'opencode-go', model: '', effort: 'high', service_tier: null },
  ]) {
    assert.throws(() => assertAllowedVisionModel(bad), /Disallowed|standard\/default|Missing vision review/);
  }

  const args = reviewArgs('/tmp/win-pct-run', 'Inspect the frame carefully.', '/tmp/vision-wire.mjs');
  const dash = args.indexOf('--');
  assert.ok(dash > 0);
  const options = args.slice(0, dash);
  assert.equal(options[options.indexOf('--provider') + 1], 'opencode-go');
  assert.equal(options[options.indexOf('--model') + 1], 'gemini-4-argon');
  assert.equal(options[options.indexOf('--thinking') + 1], 'high');
  assert.equal(options[options.indexOf('--extension') + 1], '/tmp/vision-wire.mjs');
  for (const flag of ['--print', '--mode', '--no-session', '--no-extensions', '--no-context-files', '--no-skills',
    '--no-mcp', '--no-tools', '--no-prompt-templates', '--no-approve']) {
    assert.ok(options.includes(flag), `reviewArgs missing ${flag}`);
  }
  assert.ok(!options.some(arg => /^--service[-_]tier(?:=|$)/.test(arg)));
  assert.ok(!/openai|codex|gpt-|kimi|grok|xai|ultrafast|anthropic|claude/i.test(options.join(' ')));
  assert.deepEqual(args.slice(dash), ['--', '@/tmp/win-pct-run/frame.png', 'Inspect the frame carefully.']);
});

test('vision-wire hashes PNG bytes and records standard-tier, zero-tool requests', () => {
  const bytes = Buffer.from('win-pct-fake-png-bytes');
  const expected = sha256(bytes);
  const dataUrl = `data:image/png;base64,${bytes.toString('base64')}`;
  assert.deepEqual(pngHashes({ input: [{ content: [{ type: 'input_image', image_url: dataUrl }] }] }), [expected]);
  assert.deepEqual(pngHashes({ messages: [{ content: [{ type: 'image_url', image_url: { url: dataUrl } }] }] }), [expected]);
  assert.deepEqual(pngHashes({ messages: [{ content: [{ type: 'image_url', image_url: dataUrl }] }] }), [expected]);
  assert.deepEqual(pngHashes({ contents: [{ parts: [{ inlineData: { mimeType: 'image/png', data: bytes.toString('base64') } }] }] }), [expected]);
  assert.deepEqual(pngHashes({ contents: [{ parts: [{ inline_data: { mimeType: 'image/png', data: bytes.toString('base64') } }] }] }), [expected]);

  const handlers = new Map();
  const rows = [];
  registerVisionWire({ on: (name, fn) => handlers.set(name, fn) }, { log: row => rows.push(row), requestDefaultTier: false });
  const mutated = handlers.get('before_provider_request')({
    payload: {
      model: 'gemini-4-argon',
      reasoning: { effort: 'high' },
      tools: [],
      input: [{ content: [{ type: 'input_image', image_url: dataUrl }] }],
    },
  }, { model: { provider: 'opencode-go' } });
  assert.equal(mutated.service_tier, undefined);
  handlers.get('provider_stream_event')({
    provider: 'opencode-go',
    data: {
      candidates: [{ finishReason: 'STOP' }],
      modelVersion: 'gemini-4-argon',
      responseId: 'resp-9',
      usageMetadata: { promptTokenCount: 10, candidatesTokenCount: 5 },
    },
  }, { model: { provider: 'opencode-go' } });
  handlers.get('agent_end')({});
  assert.equal(rows[0].event, 'request');
  assert.deepEqual(rows[0], {
    event: 'request', provider: 'opencode-go', model: 'gemini-4-argon', effort: 'high',
    service_tier: null, tool_count: 0, images: [expected],
  });
  assert.equal(rows[1].event, 'completed');
  assert.equal(rows[1].id, 'resp-9');
  assert.equal(rows[1].service_tier, null);

  // requestDefaultTier forces standard/default on the wire; tools are still counted.
  const tiers = [];
  registerVisionWire({ on: (name, fn) => handlers.set(name, fn) }, { log: row => tiers.push(row), requestDefaultTier: true });
  const defaulted = handlers.get('before_provider_request')({
    payload: { model: 'gemini-4-argon', reasoning_effort: 'high', tools: [{ name: 'bash' }], contents: [{ parts: [{ inlineData: { mimeType: 'image/png', data: bytes.toString('base64') } }] }] },
  }, { model: { provider: 'opencode-go' } });
  assert.equal(defaulted.service_tier, 'default');
  assert.equal(tiers[0].service_tier, 'default');
  assert.equal(tiers[0].tool_count, 1);
  assert.deepEqual(tiers[0].images, [expected]);
});

// ---------------------------------------------------------------------------
// 3. Atomic update and idempotency
// ---------------------------------------------------------------------------

async function sandbox(t, prefix = 'win-pct-test-') {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  return dir;
}

test('update promotes current atomically and a repeat identical run costs zero reviews', async t => {
  const state = await sandbox(t);
  const data = fixture(8);
  let inspectCalls = 0;
  const actions = {
    build: async () => data,
    render: async (d, file) => fs.writeFile(file, `frame:${d.gamesPlayed}`),
    inspect: async () => { inspectCalls++; return { verdict: 'PASS', observations: ['ok', 'ok detail long'], defects: [] }; },
  };
  const result = await update(state, '21', actions);
  assert.match(result, /^accepted /);
  assert.equal(inspectCalls, 1);

  const current = path.join(state, 'current');
  const linkStat = await fs.lstat(current);
  assert.ok(linkStat.isSymbolicLink());
  assert.match(await fs.readlink(current), /^runs\/21-/);
  const entries = (await fs.readdir(state)).sort();
  assert.ok(!entries.some(name => name.startsWith('.next-')));
  assert.ok(!entries.some(name => name.startsWith('runs-')));

  const dataBytes = await fs.readFile(path.join(current, 'data.json'));
  const frameBytes = await fs.readFile(path.join(current, 'frame.png'));
  const receipt = JSON.parse(await fs.readFile(path.join(current, 'receipt.json')));
  assert.equal(receipt.gameId, '21');
  assert.equal(receipt.verdict, 'PASS');
  assert.equal(receipt.frameSha256, sha256(frameBytes));
  assert.equal(receipt.dataSha256, sha256(dataBytes));
  assert.equal(JSON.parse(dataBytes.toString()).gamesPlayed, 8);
  assert.equal(frameBytes.toString(), 'frame:8');
  assert.deepEqual(receipt.review, { verdict: 'PASS', observations: ['ok', 'ok detail long'], defects: [] });

  const before = await fs.readlink(current);
  assert.equal(await update(state, '21', actions), 'unchanged');
  assert.equal(inspectCalls, 1, 'identical frame must not invoke the visual reviewer again');
  assert.equal(await fs.readlink(current), before);
  const runs = await fs.readdir(path.join(state, 'runs'));
  assert.equal(runs.length, 1, 'unchanged run cleans up its scratch directory');
});

test('a visual FAIL leaves current, frame and data untouched and records the FAIL receipt', async t => {
  const state = await sandbox(t);
  let inspectCalls = 0;
  let data = fixture(8);
  const actions = {
    build: async () => data,
    render: async (d, file) => fs.writeFile(file, `frame:${d.gamesPlayed}`),
    inspect: async () => {
      inspectCalls++;
      return inspectCalls === 2
        ? { verdict: 'FAIL', observations: ['The date tick looks crowded.', 'The latest beacon overlaps the pill.'], defects: ['Dec 5 label overlaps Dec 7'] }
        : { verdict: 'PASS', observations: ['The chart reads cleanly.', 'The hero value is legible.'], defects: [] };
    },
  };
  assert.match(await update(state, '21', actions), /^accepted /);
  const current = path.join(state, 'current');
  const beforeLink = await fs.readlink(current);
  const beforeFrame = await fs.readFile(path.join(current, 'frame.png'));
  const beforeData = await fs.readFile(path.join(current, 'data.json'));

  data = fixture(14);
  await assert.rejects(update(state, '21', actions), /Dec 5 label overlaps Dec 7/);
  assert.equal(inspectCalls, 2);
  assert.equal(await fs.readlink(current), beforeLink);
  assert.deepEqual(await fs.readFile(path.join(current, 'frame.png')), beforeFrame);
  assert.deepEqual(await fs.readFile(path.join(current, 'data.json')), beforeData);

  const receipts = await Promise.all((await fs.readdir(path.join(state, 'runs'))).map(async run =>
    JSON.parse(await fs.readFile(path.join(state, 'runs', run, 'receipt.json')))));
  const failures = receipts.filter(r => r.verdict === 'FAIL');
  assert.equal(failures.length, 1);
  assert.deepEqual(failures[0].review.defects, ['Dec 5 label overlaps Dec 7']);
  assert.equal(failures[0].gameId, '21');
});

test('update fails closed when a previously completed game vanishes, and reports ineligible events', async t => {
  const state = await sandbox(t);
  let inspectCalls = 0;
  let data = fixture(3);
  const actions = {
    build: async () => data,
    render: async (d, file) => fs.writeFile(file, `frame:${d.gamesPlayed}`),
    inspect: async () => { inspectCalls++; return { verdict: 'PASS', observations: ['a'.repeat(20), 'b'.repeat(20)], defects: [] }; },
  };
  assert.match(await update(state, '21', actions), /^accepted /);
  const current = path.join(state, 'current');
  const beforeLink = await fs.readlink(current);
  const beforeFrame = await fs.readFile(path.join(current, 'frame.png'));
  const beforeData = await fs.readFile(path.join(current, 'data.json'));

  data = fixture(2);
  await assert.rejects(update(state, '21', actions), /Previously completed game vanished/);
  assert.equal(inspectCalls, 1, 'vanished game must not reach visual review');
  assert.equal(await fs.readlink(current), beforeLink);
  assert.deepEqual(await fs.readFile(path.join(current, 'frame.png')), beforeFrame);
  assert.deepEqual(await fs.readFile(path.join(current, 'data.json')), beforeData);

  const freshState = await sandbox(t);
  const ineligible = {
    build: async () => null,
    render: async () => { throw new Error('render must not run for ineligible events'); },
    inspect: async () => { throw new Error('inspect must not run for ineligible events'); },
  };
  assert.equal(await update(freshState, '22', ineligible), 'ineligible');
  await assert.rejects(fs.stat(path.join(freshState, 'current')), { code: 'ENOENT' });
  assert.deepEqual(await fs.readdir(path.join(freshState, 'runs')), []);
});

// ---------------------------------------------------------------------------
// 4. Overnight hook: runWinPct / reconcileWinPct
// ---------------------------------------------------------------------------

const hookNow = Date.parse('2026-12-01T02:30:00Z');
const hookGame = (id, { home = true, score = { for: 4, against: 1 }, result = 'W', date = '2026-11-30', final = true } = {}) => ({
  id, final, home, start_iso: `${date}T19:00:00-04:00`, score, result,
});
const hookBoard = games => ({ generated_at: '2026-12-01T02:29:00.000Z', season_results: games, recent: games });

async function hookSandbox(t) {
  const root = await sandbox(t, 'win-pct-hook-');
  const state = path.join(root, 'overnight');
  const graph = path.join(root, 'graph');
  const previous = { hook: process.env.BOARD_WIN_PCT_HOOK, graph: process.env.WIN_PCT_GRAPH_STATE };
  t.after(() => {
    if (previous.hook === undefined) delete process.env.BOARD_WIN_PCT_HOOK;
    else process.env.BOARD_WIN_PCT_HOOK = previous.hook;
    if (previous.graph === undefined) delete process.env.WIN_PCT_GRAPH_STATE;
    else process.env.WIN_PCT_GRAPH_STATE = previous.graph;
  });
  process.env.BOARD_WIN_PCT_HOOK = '1';
  process.env.WIN_PCT_GRAPH_STATE = graph;
  const accept = async games => {
    await fs.mkdir(path.join(graph, 'current'), { recursive: true });
    await fs.writeFile(path.join(graph, 'current', 'data.json'), JSON.stringify({ season: '2026-27', games }));
  };
  return { root, state, graph, accept };
}

test('win-pct hook is disabled unless BOARD_WIN_PCT_HOOK=1', async t => {
  const { state } = await hookSandbox(t);
  delete process.env.BOARD_WIN_PCT_HOOK;
  let calls = 0;
  const invoke = () => { calls++; return { status: 0, stdout: 'accepted runs/1' }; };
  const board = hookBoard([hookGame(21)]);
  assert.equal(runWinPct(state, 21, hookNow, false, invoke, board), 'disabled');
  assert.deepEqual(reconcileWinPct(state, board, hookNow, null, invoke), { status: 'disabled', results: [] });
  assert.equal(calls, 0);
});

test('reconcileWinPct triggers for both home and road finals and skips non-finals', async t => {
  const { state } = await hookSandbox(t);
  const home = hookGame(21, { home: true });
  const road = hookGame(22, { home: false, score: { for: 3, against: 1 } });
  const unfinished = hookGame(23, { home: true, final: false });
  const board = hookBoard([home, road, unfinished]);
  const seen = [];
  const invoke = id => { seen.push(id); return { status: 0, stdout: `accepted runs/${id}` }; };

  assert.equal(runWinPct(state, 23, hookNow, false, invoke, board), 'not-final');
  assert.deepEqual(seen, []);

  assert.deepEqual(reconcileWinPct(state, board, hookNow, null, invoke), {
    status: 'ran',
    results: [{ game_id: 21, status: 'ok' }, { game_id: 22, status: 'ok' }],
  });
  assert.deepEqual(seen, [21, 22]);
  const events = (await fs.readdir(path.join(state, 'win-pct-finals'))).sort();
  assert.deepEqual(events, ['21-win-pct.json', '21.json', '22-win-pct.json', '22.json']);
  const homeEvent = JSON.parse(await fs.readFile(path.join(state, 'win-pct-finals', '21.json')));
  const roadEvent = JSON.parse(await fs.readFile(path.join(state, 'win-pct-finals', '22.json')));
  assert.equal(homeEvent.home, true);
  assert.equal(roadEvent.home, false);
});

test('accepted finals settle at zero invokes; score or OT/SO result corrections re-run once then settle', async t => {
  const { state, accept } = await hookSandbox(t);
  let calls = 0;
  const invoke = () => { calls++; return { status: 0, stdout: `accepted runs/${calls}` }; };

  await accept([{ id: '21', goalsFor: 4, goalsAgainst: 1, result: 'W' }]);
  const initial = hookBoard([hookGame(21, { score: { for: 4, against: 1 }, result: 'W' })]);
  assert.equal(runWinPct(state, 21, hookNow, false, invoke, initial), 'settled');
  assert.deepEqual(reconcileWinPct(state, initial, hookNow, null, invoke), { status: 'settled', results: [] });
  assert.equal(calls, 0);

  // Official score correction.
  const correctedScore = hookBoard([hookGame(21, { score: { for: 5, against: 2 }, result: 'W' })]);
  assert.equal(runWinPct(state, 21, hookNow, false, invoke, correctedScore), 'ok');
  assert.equal(calls, 1);
  await accept([{ id: '21', goalsFor: 5, goalsAgainst: 2, result: 'W' }]);
  assert.equal(runWinPct(state, 21, hookNow + 60_000, false, invoke, correctedScore), 'settled');
  assert.equal(calls, 1);

  // Overtime/shootout loss distinction with the same final score.
  const otLoss = hookBoard([hookGame(21, { score: { for: 2, against: 3 }, result: 'OTL' })]);
  assert.equal(runWinPct(state, 21, hookNow + 120_000, false, invoke, otLoss), 'ok');
  assert.equal(calls, 2);
  await accept([{ id: '21', goalsFor: 2, goalsAgainst: 3, result: 'OTL' }]);
  assert.equal(runWinPct(state, 21, hookNow + 180_000, false, invoke, otLoss), 'settled');
  assert.equal(calls, 2);

  const soLoss = hookBoard([hookGame(21, { score: { for: 2, against: 3 }, result: 'SOL' })]);
  assert.equal(runWinPct(state, 21, hookNow + 240_000, false, invoke, soLoss), 'ok');
  assert.equal(calls, 3);
  await accept([{ id: '21', goalsFor: 2, goalsAgainst: 3, result: 'SOL' }]);
  assert.equal(runWinPct(state, 21, hookNow + 300_000, false, invoke, soLoss), 'settled');
  assert.equal(calls, 3);
  const receipt = JSON.parse(await fs.readFile(path.join(state, 'win-pct-finals', '21-win-pct.json')));
  assert.equal(receipt.status, 'ok');
  assert.equal(receipt.signature, '2-3:SOL');
});

test('refused ineligible signature settles unchanged and never starves an older unaccepted final', async t => {
  const { state, accept } = await hookSandbox(t);
  const newest = hookGame(22, { date: '2026-11-30', score: { for: 2, against: 3 }, result: 'SOL' });
  const older = hookGame(21, { date: '2026-11-29', score: { for: 4, against: 1 }, result: 'W' });
  const board = hookBoard([newest, older]);
  const seen = [];
  const outputs = { 22: 'ineligible', 21: 'accepted runs/21' };
  const invoke = id => { seen.push(id); return { status: 0, stdout: outputs[id] }; };

  assert.deepEqual(reconcileWinPct(state, board, hookNow, null, invoke), {
    status: 'ran',
    results: [{ game_id: 22, status: 'ineligible' }, { game_id: 21, status: 'ok' }],
  });
  assert.deepEqual(seen, [22, 21]);
  const refused = JSON.parse(await fs.readFile(path.join(state, 'win-pct-finals', '22-win-pct.json')));
  assert.equal(refused.status, 'ineligible');
  assert.equal(refused.signature, '2-3:SOL');

  // Newest refused row is unchanged; once older is accepted, both settle with no new invokes.
  await accept([{ id: '21', goalsFor: 4, goalsAgainst: 1, result: 'W' }]);
  assert.deepEqual(reconcileWinPct(state, board, hookNow + 60_000, null, invoke), { status: 'settled', results: [] });
  assert.deepEqual(seen, [22, 21]);

  // An older unaccepted final still gets its turn even while newest stays refused.
  await accept([]);
  assert.deepEqual(reconcileWinPct(state, board, hookNow + 120_000, null, invoke), {
    status: 'ran',
    results: [{ game_id: 21, status: 'ok' }],
  });
  assert.deepEqual(seen, [22, 21, 21]);

  // A changed official signature is attempted again.
  const corrected = hookBoard([hookGame(22, { date: '2026-11-30', score: { for: 3, against: 4 }, result: 'SOL' }), older]);
  outputs[22] = 'accepted runs/22';
  assert.equal(runWinPct(state, 22, hookNow + 180_000, false, invoke, corrected), 'ok');
  assert.deepEqual(seen, [22, 21, 21, 22]);
  assert.equal(JSON.parse(await fs.readFile(path.join(state, 'win-pct-finals', '22-win-pct.json'))).signature, '3-4:SOL');
});

test('explicit replay re-runs only the named final, and a truncated receipt does not wedge future ticks', async t => {
  const { state, accept } = await hookSandbox(t);
  const board = hookBoard([
    hookGame(22, { date: '2026-11-30', score: { for: 3, against: 1 }, result: 'W' }),
    hookGame(21, { date: '2026-11-29', score: { for: 4, against: 1 }, result: 'W' }),
  ]);
  await accept([
    { id: '22', goalsFor: 3, goalsAgainst: 1, result: 'W' },
    { id: '21', goalsFor: 4, goalsAgainst: 1, result: 'W' },
  ]);
  const seen = [];
  const invoke = id => { seen.push(id); return { status: 0, stdout: `accepted runs/${id}` }; };

  assert.deepEqual(reconcileWinPct(state, board, hookNow, 21, invoke), {
    status: 'ran',
    results: [{ game_id: 21, status: 'ok' }],
  });
  assert.deepEqual(seen, [21]);
  assert.deepEqual(reconcileWinPct(state, board, hookNow + 60_000, null, invoke), { status: 'settled', results: [] });
  assert.deepEqual(seen, [21]);

  // A crash-truncated receipt without a board signature must be retried, not wedge.
  const events = path.join(state, 'win-pct-finals');
  const statusFile = path.join(events, '21-win-pct.json');
  await fs.writeFile(statusFile, 'truncated');
  let calls = 0;
  const invokeNullBoard = id => { calls++; assert.equal(id, '21'); return { status: 0, stdout: 'accepted runs/21-retry' }; };
  assert.equal(runWinPct(state, '21', hookNow + 120_000, false, invokeNullBoard, null), 'ok');
  assert.equal(calls, 1);
  assert.equal(JSON.parse(await fs.readFile(statusFile)).status, 'ok');
  assert.equal(runWinPct(state, '21', hookNow + 180_000, false, invokeNullBoard, null), 'settled');
  assert.equal(calls, 1);
});

// ---------------------------------------------------------------------------
// 5. Playwright DOM scaling and zero-game-ID regression
// ---------------------------------------------------------------------------

function assertPngIs1920x1080(bytes) {
  assert.ok(bytes.length > 33);
  assert.deepEqual([...bytes.subarray(0, 8)], [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  assert.equal(bytes.subarray(12, 16).toString('ascii'), 'IHDR');
  assert.equal(bytes.readUInt32BE(16), 1920);
  assert.equal(bytes.readUInt32BE(20), 1080);
}

test('fixtures 1, 15, 30 and 52 render valid 1920x1080 PNGs with bounded, non-overlapping text and no external fetches', async t => {
  const dir = await sandbox(t, 'win-pct-frame-');
  const browser = await launchLocalBrowser({ headless: true });
  t.after(() => browser.close());
  for (const n of [1, 15, 30, 52]) {
    const data = fixture(n);
    const out = path.join(dir, `frame-${n}.png`);
    await renderFrame(data, out);
    const png = await fs.readFile(out);
    assertPngIs1920x1080(png);

    const html = await frameHtml(data);
    assert.ok(html.includes('>G1<'), `${n}-game frame must label G1`);
    assert.ok(html.includes(`>G${n}<`), `${n}-game frame must label G${n}`);
    assert.ok(!/(?:src|href)\s*=\s*["']https?:\/\//i.test(html), `${n}-game frame has external src/href`);
    assert.ok(!/url\(\s*["']?https?:\/\//i.test(html), `${n}-game frame has external url()`);
    assert.ok(!/@import\s+(?:url\()?["']?https?:\/\//i.test(html), `${n}-game frame has external @import`);

    const page = await browser.newPage({ viewport: { width: 1920, height: 1080 }, deviceScaleFactor: 1 });
    try {
      await page.setContent(html);
      await page.evaluate(() => document.fonts.ready);
      const boxes = await page.locator('svg text').evaluateAll(nodes => nodes.map(node => {
        const r = node.getBoundingClientRect();
        return {
          text: node.textContent ?? '',
          left: r.left, right: r.right, top: r.top, bottom: r.bottom, width: r.width, height: r.height,
        };
      }));
      assert.ok(boxes.length > 0, `${n}-game frame has SVG text`);
      for (const box of boxes) {
        assert.ok(box.width > 0 && box.height > 0, `${n}-game clipped/empty text: ${box.text}`);
        assert.ok(box.left >= 0 && box.top >= 0 && box.right <= 1920 && box.bottom <= 1080,
          `${n}-game out-of-bounds text: ${box.text} [${box.left},${box.top},${box.right},${box.bottom}]`);
      }
      for (let i = 0; i < boxes.length; i++) {
        for (let j = i + 1; j < boxes.length; j++) {
          const a = boxes[i], b = boxes[j];
          const overlaps = a.left < b.right && a.right > b.left && a.top < b.bottom && a.bottom > b.top;
          assert.ok(!overlaps, `${n}-game text overlap: "${a.text}" overlaps "${b.text}"`);
        }
      }
    } finally {
      await page.close();
    }
  }
});

test('frameHtml never emits internal HockeyTech game IDs (watch-rams#283)', async () => {
  const ids = ['4992', '5002', '5176'];
  const data = snapshot([
    { id: '4992', date: '2026-10-03', home: true, city: 'Truro', opponent: 'TRU', homeGoals: 4, awayGoals: 2, goalsFor: 4, goalsAgainst: 2, result: 'W', decision: 'REG' },
    { id: '5002', date: '2026-10-05', home: false, city: 'Valley', opponent: 'VAL', homeGoals: 1, awayGoals: 3, goalsFor: 3, goalsAgainst: 1, result: 'W', decision: 'REG' },
    { id: '5176', date: '2026-10-07', home: true, city: 'Campbellton', opponent: 'CAM', homeGoals: 2, awayGoals: 3, goalsFor: 2, goalsAgainst: 3, result: 'SOL', decision: 'SO' },
  ], '2026-27', 'HockeyTech');
  assert.deepEqual(data.games.map(g => g.id), ids);
  const html = await frameHtml(data);
  for (const id of ids) {
    assert.ok(!html.includes(id), `internal game ID ${id} leaked into frameHtml`);
  }
});
