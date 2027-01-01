import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import test from 'node:test';
import { agyArgs, agyStdinMessage } from '../bakeoff/agy-review.mjs';
import { review } from '../bakeoff/attendance/review.mjs';
import { MAX_PROMPT_BYTES, runAgent, STAGE_MODELS } from '../bakeoff/overnight/agent.mjs';

function installFake(t, binName, fixtureName) {
  const dir = mkdtempSync(join(tmpdir(), 'game-tv-inference-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  // Use an absolute interpreter so the fixture runs the same Node as the test.
  const fixture = readFileSync(new URL(`./fixtures/game-tv-inference/${fixtureName}`, import.meta.url), 'utf8');
  writeFileSync(join(dir, binName), fixture.replace('#!/usr/bin/env node', '#!' + process.execPath), { mode: 0o700 });
  return dir;
}

function withPath(t, dir, extraEnv) {
  const launch = join(dir, 'launch.jsonl');
  const env = { PATH: [dir, process.env.PATH ?? ''].join(delimiter), ...extraEnv(launch) };
  const original = Object.fromEntries(Object.keys(env).map(key => [key, process.env[key]]));
  Object.assign(process.env, env);
  return {
    launch,
    restore() {
      for (const [key, value] of Object.entries(original)) {
        if (value === undefined) delete process.env[key];
        else process.env[key] = value;
      }
    },
  };
}

function checkAgyLaunch(source, { args, prompt, stdin }, contract) {
  for (const [flag, expected] of [
    ['--model', contract.model], ['--effort', contract.effort], ['--mode', 'plan'], ['--output-format', 'stream-json'],
  ]) {
    const values = args.flatMap((arg, index) => {
      if (arg === flag) return [args[index + 1]];
      return arg.startsWith(flag + '=') ? [arg.slice(flag.length + 1)] : [];
    });
    assert.deepEqual(values, [expected], `${source}: pass exactly one ${flag} ${expected}`);
  }
  assert.ok(!args.includes('--agent'), `${source}: never pass --agent to agy`);
  assert.ok(!args.some(arg => /^--(?:provider|extension|thinking|service[-_]tier)(?:=|$)/.test(arg)),
    `${source}: remove Pi-only inference flags`);
  assert.ok(!/opencode-go|ollama-cloud|gemini-4-argon|claude|gpt-|grok|kimi|ultrafast/i.test(args.join(' ')),
    `${source}: use first-party Antigravity only`);
  if (contract.viaStdin) {
    assert.ok(args.includes('--input-format') && args[args.indexOf('--input-format') + 1] === 'stream-json',
      `${source}: send the long review prompt through stream-json stdin`);
    assert.ok(!args.includes('-p'), `${source}: keep the long prompt out of argv`);
    assert.ok(typeof stdin === 'string' && stdin.trim(), `${source}: write the user message to stdin`);
    const message = JSON.parse(stdin.trim().split('\n')[0]);
    assert.equal(message.event, 'user');
    assert.equal(message.message.role, 'user');
    assert.equal(prompt, message.message.content.map(part => part.text ?? '').join(''));
    assert.ok(prompt.length > 0, `${source}: write a non-empty review prompt to stdin`);
  } else {
    assert.ok(!args.includes('--input-format'), `${source}: pass the short frame review prompt with -p`);
    const index = args.indexOf('-p');
    assert.ok(index !== -1, `${source}: pass the prompt with -p`);
    assert.equal(args[index + 1], prompt);
    assert.ok(prompt.includes(contract.promptIncludes), `${source}: include ${contract.promptIncludes}`);
  }
}

function runCheckedAgyLaunch(t, source, contract, run) {
  const dir = installFake(t, 'agy', 'agy.mjs');
  const launchDir = mkdtempSync(join(tmpdir(), 'game-tv-agy-launch-'));
  const launch = join(launchDir, 'launch.jsonl');
  t.after(() => rmSync(launchDir, { recursive: true, force: true }));
  const { restore } = withPath(t, dir, () => ({ AMHERST_TEST_AGY_LAUNCH: launch }));
  try {
    return run(dir);
  } finally {
    restore();
    assert.ok(existsSync(launch), `${source}: launch first-party agy on ${contract.model} at ${contract.effort} reasoning`);
    for (const line of readFileSync(launch, 'utf8').trim().split('\n')) {
      checkAgyLaunch(source, JSON.parse(line), contract);
    }
  }
}

test('overnight has only the first-party agy review stage and refuses removed generation stage', () => {
  assert.deepEqual(Object.keys(STAGE_MODELS), ['review']);
  assert.equal(STAGE_MODELS.review.harness, 'agy');
  assert.throws(() => runAgent('/tmp/unused', 'generation', {}), /Unknown overnight stage: generation/);
});

test('overnight review launches first-party agy Helium High through stream-json stdin', t => {
  const source = 'bakeoff/overnight/agent.mjs STAGE_MODELS.review';
  const contract = { model: 'gemini-helium-high', effort: 'high', viaStdin: true };
  const result = runCheckedAgyLaunch(t, source, contract, dir => runAgent(dir, 'review', {}));
  assert.deepEqual(result.result, { decisions: [] });
  assert.equal(result.receipt.harness, 'agy');
  assert.equal(result.receipt.provider, 'antigravity');
  assert.deepEqual(result.receipt.tool_calls, []);
});

// Reverses the prompt encoding the way the review instructions describe it.
function decodeSnapshot(encoded) {
  const expand = value => {
    if (Array.isArray(value)) return value.map(expand);
    if (value === null || typeof value !== 'object') return value;
    if (Object.keys(value).join() === 'columns,rows') {
      return value.rows.map(row => Object.fromEntries(value.columns.map((key, i) => [key, expand(row[i])])));
    }
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, expand(item)]));
  };
  const snapshot = expand(encoded);
  const restore = game => game.scorers === 'goals with mine=true'
    ? { ...game, scorers: game.goals.filter(goal => goal.mine) } : game;
  snapshot.season_results = snapshot.season_results.map(restore);
  const prefix = /^first (\d+) rows of season_results$/.exec(snapshot.recent);
  snapshot.recent = prefix ? snapshot.season_results.slice(0, Number(prefix[1])) : snapshot.recent.map(restore);
  return snapshot;
}

const goal = (mine, n) => ({ mine, period: '1st', time: `${n}:00`, scorer: `Player ${n}`, scorer_id: n,
  assists: [{ id: n + 1, name: `Helper ${n}` }, { id: n + 2, name: `Other ${n}` }], pp: false, sh: false, en: false, gwg: n === 1 });
const seasonGame = id => {
  const goals = Array.from({ length: 8 }, (_, n) => goal(n % 2 === 0, n + 1));
  return { id, opp: { id: 2, name: 'Valley Team' }, ot_so: null, goals, scorers: goals.filter(row => row.mine) };
};

function sentSnapshot(t, snapshot) {
  let dir;
  runCheckedAgyLaunch(t, 'compacted review', { ...STAGE_MODELS.review, viaStdin: true }, fake => {
    dir = fake;
    return runAgent(fake, 'review', { snapshot, game_id: 1, candidates: [] });
  });
  const prompt = readFileSync(join(dir, 'review-1', 'prompt.txt'), 'utf8');
  return { prompt, encoded: JSON.parse(prompt.split('\n\n').at(-1)).snapshot };
}

test('the compacted review snapshot keeps every fact, including absent versus null', t => {
  const season = [seasonGame(3), seasonGame(2), seasonGame(1)];
  season[1].scorers = [season[1].goals[0]]; // Not the derived list: must be sent as is.
  const snapshot = {
    season_results: season, recent: season.slice(0, 2),
    skaters: [{ id: 1, note: null }, { id: 2 }], goalies: [{ id: 3, so: null }, { id: 4, so: 0 }],
  };
  const { encoded } = sentSnapshot(t, { ...snapshot, team: { id: 1, logo_url: 'https://example.test/a.png' } });
  const { team, ...facts } = decodeSnapshot(encoded);
  assert.deepEqual(facts, snapshot);
  assert.deepEqual(team, { id: 1 });
  assert.equal(encoded.recent, 'first 2 rows of season_results');
});

test('a recent list that differs from the season prefix is sent in full', t => {
  const season = [seasonGame(2), seasonGame(1)];
  const snapshot = { season_results: season, recent: [{ ...season[0], attendance: 5 }] };
  assert.deepEqual(decodeSnapshot(sentSnapshot(t, snapshot).encoded), snapshot);
});

test('a 70-game season that was too large as plain JSON fits under the prompt limit', t => {
  const season = Array.from({ length: 70 }, (_, i) => seasonGame(70 - i));
  const snapshot = { season_results: season, recent: season.slice(0, 8) };
  assert.ok(Buffer.byteLength(JSON.stringify(snapshot)) > MAX_PROMPT_BYTES);
  const { prompt, encoded } = sentSnapshot(t, snapshot);
  assert.ok(Buffer.byteLength(prompt) <= MAX_PROMPT_BYTES);
  assert.deepEqual(decodeSnapshot(encoded), snapshot);
});

test('an oversize prompt fails before agy is called and leaves no receipt', t => {
  const dir = installFake(t, 'agy', 'agy.mjs');
  const launch = join(dir, 'launch.jsonl');
  const { restore } = withPath(t, dir, () => ({ AMHERST_TEST_AGY_LAUNCH: launch }));
  t.after(restore);
  assert.throws(() => runAgent(dir, 'review', { filler: 'é'.repeat(MAX_PROMPT_BYTES / 2) }),
    /prompt is \d+ bytes, over the 170000-byte limit/);
  assert.equal(existsSync(launch), false);
  assert.equal(existsSync(join(dir, 'review-1')), false);
});

test('attendance launches first-party agy with the frame attachment and no third-party route', t => {
  const source = 'bakeoff/attendance/review.mjs ATTENDANCE_REVIEW_POLICY';
  const contract = { model: 'gemini-helium-high', effort: 'high', viaStdin: false, promptIncludes: '@frame.png' };
  const result = runCheckedAgyLaunch(t, source, contract, dir => {
    const png = Buffer.from('frame fixture');
    writeFileSync(join(dir, 'frame.png'), png);
    return review(dir, { games: [] }, createHash('sha256').update(png).digest('hex'));
  });
  assert.equal(result.verdict, 'PASS');
  assert.equal(result.receipt.model, 'gemini-helium-high');
  assert.equal(result.receipt.attachments[0].name, 'frame.png');
  assert.equal(result.receipt.tool_calls[0].name, 'read_file');
});

test('a failed agy review keeps only a failed trace and cannot be replayed on the next tick', t => {
  const dir = installFake(t, 'agy', 'agy.mjs');
  const launchDir = mkdtempSync(join(tmpdir(), 'game-tv-agy-failed-'));
  t.after(() => rmSync(launchDir, { recursive: true, force: true }));
  const previous = { PATH: process.env.PATH, launch: process.env.AMHERST_TEST_AGY_LAUNCH, mutate: process.env.AMHERST_TEST_AGY_MUTATE };
  t.after(() => {
    for (const [key, value] of [['PATH', previous.PATH], ['AMHERST_TEST_AGY_LAUNCH', previous.launch], ['AMHERST_TEST_AGY_MUTATE', previous.mutate]]) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  });
  process.env.PATH = [dir, previous.PATH ?? ''].join(delimiter);
  process.env.AMHERST_TEST_AGY_LAUNCH = join(launchDir, 'launch.jsonl');
  process.env.AMHERST_TEST_AGY_MUTATE = '1';
  assert.throws(() => runAgent(dir, 'review', {}), /modified the working directory/);
  const attempt = join(dir, 'review-1');
  assert.equal(existsSync(join(attempt, 'agy.jsonl')), false);
  assert.equal(existsSync(join(attempt, 'agy.jsonl.failed')), true);
});

test('antigravity review args reject router/denied models and keep long prompts out of argv', () => {
  assert.throws(() => agyArgs({ prompt: 'x', model: 'opencode-go/gemini-4-argon' }), /Disallowed Antigravity model/);
  assert.throws(() => agyArgs({ prompt: 'x', model: 'gemini-4-argon' }), /Disallowed Antigravity model/);
  assert.throws(() => agyArgs({ prompt: 'x', model: 'claude-opus-5-5' }), /Disallowed Antigravity model/);
  assert.throws(() => agyArgs({ prompt: 'x', effort: 'low' }), /Disallowed Antigravity reasoning effort/);
  assert.ok(!agyArgs({ prompt: 'x' }).includes('--agent'));
  const longPrompt = 'x'.repeat(150_000);
  const args = agyArgs({ prompt: longPrompt, viaStdin: true });
  assert.ok(args.includes('--input-format'));
  assert.ok(!args.some(arg => arg.includes(longPrompt)));
  assert.equal(JSON.parse(agyStdinMessage(longPrompt).trim()).message.content[0].text.length, longPrompt.length);
  assert.throws(() => agyArgs({ prompt: longPrompt }), /safe argv limit/);
});
