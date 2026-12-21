#!/usr/bin/env node
import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const args = process.argv.slice(2);
function option(flag) {
  const index = args.findIndex(arg => arg === flag || arg.startsWith(flag + '='));
  if (index === -1) return undefined;
  const arg = args[index];
  return arg === flag ? args[index + 1] : arg.slice(flag.length + 1);
}
const model = option('--model');
const stdinMode = option('--input-format') === 'stream-json';
let stdinText = '';
let prompt = '';
if (stdinMode) {
  stdinText = readFileSync(0, 'utf8');
  const first = stdinText.trim().split('\n')[0];
  const message = JSON.parse(first);
  prompt = (message.message?.content ?? []).map(part => part.text ?? '').join('');
} else {
  prompt = option('-p') ?? option('--print') ?? '';
}
appendFileSync(process.env.AMHERST_TEST_AGY_LAUNCH, JSON.stringify({
  args, stdin: stdinText || null, prompt, cwd: process.cwd(),
}) + '\n');
if (process.env.AMHERST_TEST_AGY_MUTATE === '1') {
  writeFileSync(join(process.cwd(), 'unexpected.txt'), 'mutated\n');
}

const conversation_id = 'fixture-agy-conversation';
const events = [{
  event: 'init',
  conversation_id,
  init: { model, cwd: process.cwd(), permission_mode: 'always-proceed', tools: [] },
}];
const framePath = join(process.cwd(), 'frame.png');
if (prompt.includes('@frame.png') && existsSync(framePath)) {
  const tool_info = { name: 'read_file', parameters: { Path: framePath } };
  events.push({ event: 'step_update', step_update: {
    conversation_id, step_index: 1, state: 'ACTIVE', step_type: 'tool', tool_name: 'read_file', tool_info,
  } });
  events.push({ event: 'step_update', step_update: {
    conversation_id, step_index: 1, state: 'DONE', step_type: 'tool', tool_name: 'read_file', tool_info,
  } });
}
const visual = /visual editor|Inspect the attached image|Inspect the actual attached/i.test(prompt);
const response = visual
  ? JSON.stringify({
      verdict: 'PASS', markers: [],
      observations: ['The panel title sits above the chart.', 'The chart has no attendance rows.'],
      defects: [],
    })
  : '{"decisions":[]}';
events.push({
  event: 'result',
  result: {
    conversation_id,
    status: 'SUCCESS',
    response: response + '\n',
    duration_seconds: 0.01,
    num_turns: 1,
    usage: { input_tokens: 10, output_tokens: 5, thinking_tokens: 0, cache_read_tokens: 0, total_tokens: 15 },
  },
});
process.stdout.write(events.map(event => JSON.stringify(event)).join('\n') + '\n');
