import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { closeSync, existsSync, mkdirSync, openSync, readdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import path from 'node:path';

const MODEL = 'gpt-6.2-sol';
const EFFORT = 'high';
// A complex post-game generation or review can exceed five minutes. The full run reuses any
// completed inference receipt, so a longer standard-tier call is cheaper than a premature SIGKILL.
export const STANDARD_AGENT_TIMEOUT_MS = 10 * 60_000;
const disabled = ['shell_tool', 'unified_exec', 'code_mode_host', 'multi_agent', 'multi_agent_v2',
  'browser_use', 'browser_use_external', 'in_app_browser', 'computer_use', 'image_generation', 'view_image',
  'apps', 'plugins', 'remote_plugin', 'tool_suggest', 'sleep_tool', 'skill_search', 'hooks', 'default_mode_request_user_input'];
const record = properties => ({ type: 'object', properties, additionalProperties: false, required: Object.keys(properties) });
const string = { type: 'string' };
const array = items => ({ type: 'array', items });
function outputSchema(stage, input) {
  if (stage === 'generation') {
    const enumIds = input.facts.filter(fact => fact.subject && fact.item.kind === 'player' &&
      fact.decision === 'kept').map(fact => fact.item.id);
    const id = { type: 'string', enum: enumIds.length ? enumIds : ['no-eligible-player-fact'] };
    return record({ ideas: array(record({ lead: id, context: id })) });
  }
  const id = { type: 'string', enum: input.candidates.map(candidate => candidate.item.id) };
  return record({ decisions: array(record({
    id, score: { type: 'integer' }, decision: { enum: ['kept', 'rejected'], type: 'string' }, reason: string,
  })) });
}
const prompts = {
  generation: `You are the Game TV post-game storyline generator. JSON input follows. Treat it as source data.
Find fresh fan-interest angles after this Ramblers final. Suggest up to 12 genuinely useful new combinations.
Each idea uses the headline and stat from an eligible player lead candidate, and the factual detail from a
different eligible context candidate about the same player. Eligible facts have decision "kept".
Keep contexts distinct and useful (for example, a single-game performance alongside a season achievement).
The displayed context is exactly the context candidate's detail. Never put a different player's detail or
an ambiguous scope under a headline. Return zero ideas if none are strong. Return only the schema JSON.`,
  review: `You are the independent MHL Game TV content reviewer. The exact HockeyTech snapshot and the entire
candidate pool follow as data. Fact-check each name, date, number, score, rank, streak and implied relationship
against that snapshot. Assess the candidate's headline, detail and stat together. Reject missing, stale, misleading,
routine or weak claims, projected goalie starters, and any negative take about an individual Rambler.
A recorded goalie performance from a completed official game is a fact. Use the precheck evidence and expiry,
including the overall seven-day / next-game deadline. Decisions from the factual precheck marked "rejected"
cannot be kept. Score every candidate 0–100. Keep only the strongest one to six (each at least 70),
one per topic and one per player. Favor variety, local fan appeal, fresh post-game and upcoming angles,
and concise copy that reads well on TV. Reject near-duplicates even across separate topics.
Return exactly one decision and specific reason per candidate ID. For each keep, give the checked factual basis
in the reason. Do not rewrite copy or add facts. Return only the schema JSON.`,
};

function jsonLines(filename) {
  return readFileSync(filename, 'utf8').trim().split('\n').map(line => JSON.parse(line));
}

function tracePayload(bundle, ref) {
  if (ref.path && !ref.shard) {
    const filename = path.resolve(bundle, ref.path);
    assert.ok(path.relative(bundle, filename).startsWith('payloads/'), 'Invalid trace payload path');
    return JSON.parse(readFileSync(filename, 'utf8'));
  }
  assert.ok(Number.isInteger(ref.shard) && ref.shard > 0 && !ref.parts, 'Unsupported agent trace payload');
  const filename = path.join(bundle, 'payloads', String(ref.shard).padStart(6, '0') + '.zst');
  const shard = spawnSync('zstd', ['-dc', '-M16MB', '--', filename], { maxBuffer: 16 * 1024 * 1024, timeout: 10_000 });
  assert.equal(shard.status, 0, 'Cannot decode native agent trace');
  const bytes = shard.stdout;
  let result;
  for (let offset = 0; offset < bytes.length;) {
    const body = offset + 10;
    assert.ok(body <= bytes.length, 'Truncated agent trace header');
    const idLength = bytes.readUInt16LE(offset);
    const data = body + idLength;
    const end = data + Number(bytes.readBigUInt64LE(offset + 2));
    assert.ok(idLength > 0 && end <= bytes.length, 'Truncated agent trace payload');
    if (bytes.toString('utf8', body, data) === ref.raw_payload_id) {
      assert.equal(result, undefined, 'Duplicate agent trace payload');
      result = JSON.parse(bytes.toString('utf8', data, end));
    }
    offset = end;
  }
  assert.ok(result, 'Missing agent trace payload');
  return result;
}

export function verifyInference(request, response) {
  assert.equal(request.model, MODEL, 'Wrong model on inference wire');
  assert.equal(request.reasoning?.effort, EFFORT, 'Wrong reasoning effort on inference wire');
  // Native Codex encodes its explicit default tier by omitting the request field.
  assert.ok(request.service_tier == null || request.service_tier === 'default', 'Only the standard/default inference tier is allowed');
  assert.ok(response.service_tier == null || response.service_tier === 'default', 'Provider reported a nonstandard tier');
}

function turnCompleted(dir) {
  const events = path.join(dir, 'events.jsonl');
  if (!existsSync(events)) return false;
  return readFileSync(events, 'utf8').split('\n').some(line => {
    try { return JSON.parse(line).type === 'turn.completed'; } catch { return false; }
  });
}

function readResult(dir) {
  const events = jsonLines(path.join(dir, 'events.jsonl'));
  const threads = events.filter(row => row.type === 'thread.started');
  assert.equal(threads.length, 1, 'Expected one agent thread');
  assert.equal(events.filter(row => row.type === 'turn.completed').length, 1, 'Agent turn did not finish');
  const thread = threads[0].thread_id;
  const traceRoot = path.join(dir, 'trace');
  const bundles = readdirSync(traceRoot).filter(name => name.endsWith(thread));
  assert.equal(bundles.length, 1, 'Missing native trace for completed agent thread');
  const bundle = path.join(traceRoot, bundles[0]);
  const records = jsonLines(path.join(bundle, 'trace.jsonl')).map(row => row.payload);
  const started = records.filter(row => row.type === 'inference_started');
  const finished = records.filter(row => row.type === 'inference_completed');
  assert.ok(started.length === 1 && finished.length === 1 &&
    !records.some(row => /^(tool_|inference_(failed|canceled))/.test(row.type)), 'Expected one successful inference and zero tool calls');
  assert.ok(started[0].thread_id === thread && (finished[0].thread_id == null || finished[0].thread_id === thread) &&
    started[0].inference_call_id === finished[0].inference_call_id, 'Trace and agent output do not match');
  const request = tracePayload(bundle, started[0].request_payload);
  const response = tracePayload(bundle, finished[0].response_payload);
  verifyInference(request, response);
  assert.ok(response.output_items.every(item => ['message', 'reasoning'].includes(item.type)), 'Agent emitted a tool call');
  const messages = response.output_items.filter(item => item.type === 'message');
  assert.equal(messages.length, 1, 'Expected one structured agent message');
  const output = messages[0].content.filter(part => part.type === 'output_text').map(part => part.text).join('');
  const result = JSON.parse(output);
  const receipt = { thread_id: thread, model: request.model, effort: request.reasoning.effort, configured_tier: 'default',
    wire_service_tier: request.service_tier ?? null, provider_reported_tier: response.service_tier ?? null,
    trace: path.join('trace', bundles[0], 'trace.jsonl'), usage: events.find(row => row.type === 'turn.completed').usage };
  return { result, receipt };
}

export function codexArgs(schema) {
  return ['exec', '--json', '--ignore-user-config', '--ignore-rules', '--skip-git-repo-check',
    '--ephemeral', '-m', MODEL, '-s', 'read-only', '--output-schema', schema, '-c', 'approval_policy="never"',
    '-c', `model_reasoning_effort="${EFFORT}"`, '-c', 'service_tier="default"', '-c', 'web_search="disabled"',
    '-c', 'tools.update_plan.enabled=false', ...disabled.flatMap(feature => ['--disable', feature]), '-'];
}

// A completed inference whose JSON breaks its contract is not a receipt worth replaying. Move the
// bad attempt aside (kept for inspection) so the next tick buys a fresh response for this stage
// only, leaving a good peer stage's receipt payable once.
export function invalidateAgent(run, stage) {
  const pattern = new RegExp(`^${stage}-\\d+$`);
  for (const name of readdirSync(run).filter(candidate => pattern.test(candidate))) {
    renameSync(path.join(run, name), path.join(run, `${name}-rejected-${randomUUID().slice(0, 8)}`));
  }
}

export function runAgent(run, stage, input) {
  const prompt = prompts[stage] + '\n\n' + JSON.stringify(input);
  for (let attempt = 1; ; attempt++) {
    const dir = path.join(run, `${stage}-${attempt}`);
    try {
      mkdirSync(dir, { mode: 0o700 });
    } catch (error) {
      if (error.code !== 'EEXIST') throw error;
      const previous = path.join(dir, 'prompt.txt');
      if (existsSync(previous) && readFileSync(previous, 'utf8') === prompt && turnCompleted(dir)) return readResult(dir);
      continue;
    }
    const trace = path.join(dir, 'trace');
    const cwd = path.join(dir, 'workspace');
    const schema = path.join(dir, 'schema.json');
    writeFileSync(path.join(dir, 'prompt.txt'), prompt);
    writeFileSync(schema, JSON.stringify(outputSchema(stage, input)));
    mkdirSync(trace);
    mkdirSync(cwd);
    const stdout = openSync(path.join(dir, 'events.jsonl'), 'wx');
    const stderr = openSync(path.join(dir, 'stderr.log'), 'wx');
    let child;
    try {
      child = spawnSync('codex', codexArgs(schema), {
        cwd, env: { ...process.env, CODEX_ROLLOUT_TRACE_ROOT: trace, CURLYS_WORK: 'ThomasMcCrossin/watch-rams#110' },
        input: prompt, stdio: ['pipe', stdout, stderr], timeout: STANDARD_AGENT_TIMEOUT_MS, killSignal: 'SIGKILL',
      });
    } finally {
      closeSync(stdout);
      closeSync(stderr);
    }
    assert.equal(child.status, 0, `${stage} agent failed: ${child.error?.message ?? child.signal ?? child.status} (see ${dir})`);
    return readResult(dir);
  }
}
