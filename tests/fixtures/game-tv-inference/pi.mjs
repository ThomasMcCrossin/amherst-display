#!/usr/bin/env node
import { appendFileSync, readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

const args = process.argv.slice(2);
const options = args.includes('--') ? args.slice(0, args.indexOf('--')) : args;
function option(flag) {
  const index = options.findIndex(arg => arg === flag || arg.startsWith(flag + '='));
  if (index === -1) return undefined;
  const arg = options[index];
  return arg === flag ? options[index + 1] : arg.slice(flag.length + 1);
}
const visual = option('--mode') === 'text';
const provider = option('--provider');
const model = option('--model');
const context = { model: { provider } };
const listeners = new Map();
const pi = { on: (event, listener) => listeners.set(event, listener) };
const extension = option('--extension');
const attachment = args.find(arg => arg.startsWith('@') && arg.endsWith('/frame.png'));
const payload = { model, reasoning_effort: option('--thinking') };
let request;
try {
  if (extension) (await import(pathToFileURL(extension))).default(pi);
  if (visual && attachment) {
    const image = readFileSync(attachment.slice(1)).toString('base64');
    payload.input = [{ content: [{ type: 'input_image', image_url: 'data:image/png;base64,' + image }] }];
  }
  request = listeners.get('before_provider_request')?.({ payload }, context);
} finally {
  appendFileSync(process.env.AMHERST_TEST_PI_LAUNCH, JSON.stringify({ args, request }) + '\n');
}

const id = 'fixture-response';
const service_tier = request?.service_tier;
const chat = provider === 'ollama-cloud' || provider === 'opencode-go';
const data = chat
  ? { id, model, choices: [{ finish_reason: 'stop' }] }
  : { type: 'response.completed', response: { id, model, service_tier } };
listeners.get('provider_stream_event')?.({ provider, data }, context);
listeners.get('agent_end')?.();

if (visual) {
  console.log(JSON.stringify({
    verdict: 'PASS', markers: [], observations: ['The panel title sits above the chart.', 'The chart has no attendance rows.'], defects: [],
  }));
} else {
  const systemPrompt = option('--system-prompt') ?? '';
  const reviewStage = visual || /reviewer|visual editor/i.test(systemPrompt);
  const text = reviewStage ? '{"decisions":[]}' : '{"ideas":[]}';
  console.log(JSON.stringify({ type: 'message_end', message: {
    role: 'assistant', provider, model, stopReason: 'stop', content: [{ type: 'text', text }],
  } }));
}
