#!/usr/bin/env node
import { appendFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

const args = process.argv.slice(2);
function option(flag) {
  const options = args.includes('--') ? args.slice(0, args.indexOf('--')) : args;
  const index = options.findIndex(arg => arg === flag || arg.startsWith(flag + '='));
  if (index === -1) return undefined;
  const arg = options[index];
  return arg === flag ? options[index + 1] : arg.slice(flag.length + 1);
}
const provider = option('--provider');
const model = option('--model');
const context = { model: { provider } };
const listeners = new Map();
const pi = { on: (event, listener) => listeners.set(event, listener) };
const extension = option('--extension');
const payload = { model, reasoning_effort: option('--thinking') };
let request;
try {
  if (extension) (await import(pathToFileURL(extension))).default(pi);
  request = listeners.get('before_provider_request')?.({ payload }, context);
} finally {
  appendFileSync(process.env.AMHERST_TEST_PI_LAUNCH, JSON.stringify({ args, request }) + '\n');
}
listeners.get('provider_stream_event')?.({
  provider,
  data: { id: 'fixture-response', model, choices: [{ finish_reason: 'stop' }] },
}, context);
listeners.get('agent_end')?.();
console.log(JSON.stringify({ type: 'message_end', message: {
  role: 'assistant', provider, model, stopReason: 'stop',
  content: [{ type: 'text', text: '{"ideas":[]}' }],
} }));
