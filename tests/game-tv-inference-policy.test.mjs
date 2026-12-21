import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { agyArgs, agyStdinMessage } from '../bakeoff/agy-review.mjs';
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
    ? `${source}: omit service_tier for this route`
    : `${source}: send service_tier: 'default' through ${wire}`);
}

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

function runCheckedLaunch(t, source, contract, run) {
  const dir = installFake(t, 'pi', 'pi.mjs');
  const { launch, restore } = withPath(t, dir, name => ({ AMHERST_TEST_PI_LAUNCH: name }));
  try {
    return run(dir);
  } finally {
    restore();
    // Diagnose launch drift even when the production receipt verifier throws.
    assert.ok(existsSync(launch), `${source}: launch Pi on ${contract.provider}/${contract.model} at high reasoning with ${contract.wire}`);
    for (const line of readFileSync(launch, 'utf8').trim().split('\n')) {
      checkLaunch(source, JSON.parse(line), contract);
    }
  }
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
    assert.ok(prompt.length > 0, `${source}: send a non-empty prompt`);
  } else {
    assert.ok(!args.includes('--input-format'), `${source}: use -p for the short visual review prompt`);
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

const overnightWire = fileURLToPath(new URL('../bakeoff/overnight/wire.mjs', import.meta.url));
test('overnight generation launches Pi with the approved opencode-go DeepSeek route and wire tier', t => {
  const source = 'bakeoff/overnight/agent.mjs STAGE_MODELS.generation';
  const contract = { provider: 'opencode-go', model: 'deepseek-v4.1-flash', wire: overnightWire, tier: undefined };
  const result = runCheckedLaunch(t, source, contract, dir => runAgent(dir, 'generation', {}));
  assert.deepEqual(result.result, { ideas: [] });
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

test('launch check names the repair for a denied model, provider drift, and a nonstandard tier', () => {
  const source = 'bakeoff/overnight/agent.mjs STAGE_MODELS.generation';
  const contract = { provider: 'opencode-go', model: 'deepseek-v4.1-flash', wire: overnightWire, tier: undefined };
  const args = ['--provider', 'opencode-go', '--model', 'deepseek-v4.1-flash', '--thinking', 'high', '--extension', overnightWire, '--no-tools'];
  // Node may append an assertion diff after the repair on the first line.
  const repair = expected => error => error.message.split('\n', 1)[0] === `${source}: ${expected}`;
  for (const model of ['gemini-4-argon', 'deepseek/deepseek-v4.1-flash']) {
    assert.throws(() => checkLaunch(source, { args: [...args, '--model=' + model] }, contract),
      repair('pass exactly one --model deepseek-v4.1-flash'));
  }
  assert.throws(() => checkLaunch(source, { args: args.with(1, 'ollama-cloud') }, contract),
    repair('pass exactly one --provider opencode-go'));
  assert.throws(() => checkLaunch(source, { args, request: { service_tier: 'ultrafast' } }, contract),
    repair('omit service_tier for this route'));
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
