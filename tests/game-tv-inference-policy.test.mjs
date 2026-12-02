import assert from 'node:assert/strict';
import test from 'node:test';
import { reviewArgs } from '../bakeoff/attendance/review.mjs';
import { registerVisionWire } from '../bakeoff/attendance/vision-wire.mjs';
import { piArgs, stageModel } from '../bakeoff/overnight/agent.mjs';
import { registerWire } from '../bakeoff/overnight/wire.mjs';

function checkRoute(source, args, provider, model) {
  for (const [flag, expected] of [
    ['--provider', provider], ['--model', model], ['--thinking', 'high'],
  ]) {
    const values = args.flatMap((arg, index) => arg === flag ? [args[index + 1]] : []);
    assert.deepEqual(values, [expected], `${source}: set exactly one ${flag} ${expected}`);
  }
  assert.ok(!args.some(arg => /^--service[-_]tier(?:=|$)/.test(arg)),
    `${source}: remove the CLI service-tier override and use the wire extension`);
  assert.ok(args.includes('--no-tools'), `${source}: restore --no-tools`);
}

function checkWireTier(source, register, expected) {
  const handlers = new Map();
  register({ on: (name, handler) => handlers.set(name, handler) });
  const handler = handlers.get('before_provider_request');
  assert.equal(typeof handler, 'function', `${source}: register the before_provider_request hook`);
  const request = handler({ payload: { model: 'fixture' } }, {});
  assert.equal(request?.model, 'fixture', `${source}: return the provider request with its selected model`);
  assert.equal(request.service_tier, expected, expected === undefined
    ? `${source}: omit service_tier from the Ollama request`
    : `${source}: send service_tier: 'default' on the XAI request`);
}

for (const [stage, provider, model] of [
  ['generation', 'ollama-cloud', 'deepseek-v4.1-flash:1017'],
  ['review', 'xai', 'grok-4.7'],
]) {
  test(`overnight ${stage} launches on the approved route and standard wire tier`, () => {
    const source = `bakeoff/overnight/agent.mjs STAGE_MODELS.${stage}`;
    const xai = provider === 'xai';
    let args;
    assert.doesNotThrow(() => { args = piArgs(stage); },
      `${source}: restore ${provider}/${model} at high reasoning and standard tier`);
    checkRoute(source, args, provider, model);
    const { requestDefaultTier, requireProviderDefaultTier } = stageModel(stage);
    assert.equal(requestDefaultTier, xai, `${source}: set requestDefaultTier to ${xai}`);
    assert.equal(requireProviderDefaultTier, xai, `${source}: set requireProviderDefaultTier to ${xai}`);
    checkWireTier('bakeoff/overnight/wire.mjs', pi => registerWire(pi, {
      log: () => {}, requestDefaultTier,
    }), xai ? 'default' : undefined);
  });
}

test('attendance launches on the approved route and sends the standard wire tier', () => {
  const source = 'bakeoff/attendance/review.mjs ATTENDANCE_REVIEW_POLICY';
  let args;
  assert.doesNotThrow(() => { args = reviewArgs('/fixture', 'check frame'); },
    `${source}: restore xai/grok-4.7 at high reasoning and default tier`);
  checkRoute(source, args, 'xai', 'grok-4.7');
  checkWireTier('bakeoff/attendance/vision-wire.mjs', pi => registerVisionWire(pi, { log: () => {} }), 'default');
});

test('route checks name the exact repair for denied models and provider drift', () => {
  const source = 'bakeoff/overnight/agent.mjs STAGE_MODELS.generation';
  const args = ['--provider', 'ollama-cloud', '--model', 'deepseek-v4.1-flash:1017', '--thinking', 'high', '--no-tools'];
  for (const model of ['kimi-k3', 'deepseek/deepseek-v4.1-flash']) {
    const denied = args.with(3, model);
    assert.throws(() => checkRoute(source, denied, 'ollama-cloud', args[3]), {
      message: `${source}: set exactly one --model deepseek-v4.1-flash:1017`,
    });
  }
  assert.throws(() => checkRoute(source, args.with(1, 'opencode-go'), 'ollama-cloud', args[3]), {
    message: `${source}: set exactly one --provider ollama-cloud`,
  });
  assert.throws(() => checkWireTier('bakeoff/overnight/wire.mjs', pi =>
    pi.on('before_provider_request', ({ payload }) => ({ ...payload, service_tier: 'ultrafast' })), 'default'), {
    message: "bakeoff/overnight/wire.mjs: send service_tier: 'default' on the XAI request",
  });
});
