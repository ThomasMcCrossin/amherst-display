import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { review } from '../bakeoff/attendance/review.mjs';
import { runAgent } from '../bakeoff/overnight/agent.mjs';

function checkLaunch(source, { args, request }, { provider, model, wire, tier }) {
  const options = args.includes('--') ? args.slice(0, args.indexOf('--')) : args;
  for (const [flag, expected] of [
    ['--provider', provider], ['--model', model], ['--thinking', 'high'], ['--extension', wire],
  ]) {
    const values = options.flatMap((arg, index) => {
      if (arg === flag) return [options[index + 1]];
      return arg.startsWith(flag + '=') ? [arg.slice(flag.length + 1)] : [];
    });
    assert.deepEqual(values, [expected], `${source}: pass exactly one ${flag} ${expected}`);
  }
  assert.ok(options.includes('--no-tools'), `${source}: restore --no-tools`);
  assert.ok(!options.some(arg => /^--service[-_]tier(?:=|$)/.test(arg)),
    `${source}: remove the CLI tier override and use the wire extension`);
  assert.ok(request, `${source}: load the request hook from ${wire}`);
  assert.equal(request.service_tier, tier, tier === undefined
    ? `${source}: omit service_tier on the Ollama request`
    : `${source}: send service_tier: 'default' through ${wire}`);
}

function runCheckedLaunch(t, source, contract, run) {
  const dir = mkdtempSync(join(tmpdir(), 'game-tv-inference-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  // Use an absolute interpreter so the fixture runs the same Node as the test.
  const fixture = readFileSync(new URL('./fixtures/game-tv-inference/pi.mjs', import.meta.url), 'utf8');
  writeFileSync(join(dir, 'pi'), fixture.replace('#!/usr/bin/env node', '#!' + process.execPath), { mode: 0o700 });
  const launch = join(dir, 'launch.jsonl');
  const env = { PATH: [dir, process.env.PATH ?? ''].join(delimiter), AMHERST_TEST_PI_LAUNCH: launch };
  const original = Object.fromEntries(Object.keys(env).map(key => [key, process.env[key]]));
  Object.assign(process.env, env);
  try {
    return run(dir);
  } finally {
    for (const [key, value] of Object.entries(original)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    // Diagnose launch drift even when the production receipt verifier throws.
    assert.ok(existsSync(launch), `${source}: launch Pi on ${contract.provider}/${contract.model} at high reasoning with ${contract.wire}`);
    for (const line of readFileSync(launch, 'utf8').trim().split('\n')) {
      checkLaunch(source, JSON.parse(line), contract);
    }
  }
}

const overnightWire = fileURLToPath(new URL('../bakeoff/overnight/wire.mjs', import.meta.url));
const attendanceWire = fileURLToPath(new URL('../bakeoff/attendance/vision-wire.mjs', import.meta.url));
for (const [stage, provider, model, tier, expected] of [
  ['generation', 'ollama-cloud', 'deepseek-v4.1-flash:1017', undefined, { ideas: [] }],
  ['review', 'xai', 'grok-4.7', 'default', { decisions: [] }],
]) {
  test(`overnight ${stage} launches Pi with the approved route and wire tier`, t => {
    const source = `bakeoff/overnight/agent.mjs STAGE_MODELS.${stage}`;
    const contract = { provider, model, wire: overnightWire, tier };
    const result = runCheckedLaunch(t, source, contract, dir => runAgent(dir, stage, {}));
    assert.deepEqual(result.result, expected);
  });
}

test('attendance launches Pi with the approved route and default wire tier', t => {
  const source = 'bakeoff/attendance/review.mjs ATTENDANCE_REVIEW_POLICY';
  const contract = { provider: 'xai', model: 'grok-4.7', wire: attendanceWire, tier: 'default' };
  const result = runCheckedLaunch(t, source, contract, dir => {
    const png = Buffer.from('frame fixture');
    writeFileSync(join(dir, 'frame.png'), png);
    return review(dir, { games: [] }, createHash('sha256').update(png).digest('hex'));
  });
  assert.equal(result.verdict, 'PASS');
});

test('launch check names the repair for a denied model, provider drift, and a nonstandard tier', () => {
  const source = 'bakeoff/overnight/agent.mjs STAGE_MODELS.review';
  const contract = { provider: 'xai', model: 'grok-4.7', wire: overnightWire, tier: 'default' };
  const args = ['--provider', 'xai', '--model', 'grok-4.7', '--thinking', 'high', '--extension', overnightWire, '--no-tools'];
  // Node may append an assertion diff after the repair on the first line.
  const repair = expected => error => error.message.split('\n', 1)[0] === `${source}: ${expected}`;
  for (const model of ['kimi-k3', 'deepseek/deepseek-v4.1-flash']) {
    assert.throws(() => checkLaunch(source, { args: [...args, '--model=' + model] }, contract),
      repair('pass exactly one --model grok-4.7'));
  }
  assert.throws(() => checkLaunch(source, { args: args.with(1, 'opencode-go') }, contract),
    repair('pass exactly one --provider xai'));
  assert.throws(() => checkLaunch(source, { args, request: { service_tier: 'ultrafast' } }, contract),
    repair(`send service_tier: 'default' through ${overnightWire}`));
});
