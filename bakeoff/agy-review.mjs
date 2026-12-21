import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { lstatSync, readdirSync, readFileSync, readlinkSync, renameSync, writeFileSync } from 'node:fs';
import path from 'node:path';

// First-party Antigravity review route (#1674/#1239): never --agent, never a provider-qualified
// model on a third-party router, never a Claude/GPT/3p id. Tom's #1674 rule keeps opencode-go and
// ollama-cloud allowlist-only for DeepSeek; Gemini review runs on unmodified first-party agy.
export const AGY_REVIEW_POLICY = Object.freeze({
  harness: 'agy',
  provider: 'antigravity',
  model: 'gemini-helium-high',
  effort: 'high',
});

const ALLOWED_AGY_MODELS = new Set(['gemini-helium-high']);
const ALLOWED_AGY_EFFORTS = new Set(['high']);
const MUTATING_TOOL_NAMES = new Set([
  'edit_file',
  'replace_file_content',
  'multi_replace_file_content',
  'write_to_file',
  'write_file',
  'sed_file',
  'notebook_edit',
  'create_file',
  'delete_file',
  'move_file',
  'rename_file',
  'mkdir',
]);
const SAFE_READ_ONLY_COMMAND = /^(?:file|stat|identify|ls|sha256sum)\b/;
const SHELL_METACHARACTERS = /[\u0000\r\n;&|<>`$\\]/;
const ARGV_PROMPT_LIMIT = 120_000; // Linux caps one argv string at 128 KiB.

export function assertAllowedAgyModel({ model, effort } = {}) {
  const mod = String(model ?? '').trim();
  assert.ok(mod.length > 0, 'Missing Antigravity model');
  assert.ok(!mod.includes('/') && !mod.includes(':'), `Disallowed Antigravity model: ${mod}`);
  assert.ok(!/(?:^|[-_])(?:claude|gpt|grok|kimi)(?:$|[-_])/i.test(mod),
    `Disallowed Antigravity model: ${mod}`);
  assert.ok(ALLOWED_AGY_MODELS.has(mod), `Disallowed Antigravity model: ${mod}`);
  assert.ok(ALLOWED_AGY_EFFORTS.has(effort), `Disallowed Antigravity reasoning effort: ${effort ?? 'missing'}`);
}

export function agyArgs({ prompt, model = AGY_REVIEW_POLICY.model, effort = AGY_REVIEW_POLICY.effort, viaStdin = false } = {}) {
  assertAllowedAgyModel({ model, effort });
  const args = ['--model', model, '--effort', effort, '--mode', 'plan', '--output-format', 'stream-json'];
  if (viaStdin) {
    args.push('--input-format', 'stream-json');
  } else {
    assert.equal(typeof prompt, 'string', 'Missing Antigravity prompt');
    assert.ok(prompt.length > 0, 'Missing Antigravity prompt');
    assert.ok(Buffer.byteLength(prompt) <= ARGV_PROMPT_LIMIT, 'Antigravity prompt exceeds the safe argv limit');
    args.push('-p', prompt);
  }
  assert.ok(!args.includes('--agent'), 'Never pass --agent to agy');
  return args;
}

export function agyStdinMessage(prompt) {
  assert.equal(typeof prompt, 'string', 'Missing Antigravity prompt');
  return JSON.stringify({
    event: 'user',
    message: { role: 'user', content: [{ type: 'text', text: prompt }] },
  }) + '\n';
}

function collectToolCalls(events) {
  const calls = new Map();
  for (const event of events) {
    if (event?.event !== 'step_update') continue;
    const step = event.step_update ?? {};
    if (step.step_type !== 'tool') continue;
    const key = step.step_index ?? calls.size;
    const info = step.tool_info ?? {};
    const params = info.parameters ?? {};
    const previous = calls.get(key) ?? {};
    calls.set(key, {
      step_index: key,
      name: step.tool_name ?? info.name ?? previous.name ?? null,
      path: typeof params.Path === 'string' ? params.Path : previous.path,
      command: typeof params.CommandLine === 'string' ? params.CommandLine : previous.command,
      state: step.state ?? previous.state,
    });
  }
  return [...calls.values()];
}

function publicToolCall(call, cwd) {
  const row = { name: call.name };
  if (typeof call.path === 'string') {
    const resolved = path.resolve(cwd, call.path);
    const relative = path.relative(cwd, resolved);
    row.path = relative.startsWith('..') ? resolved : relative;
  }
  if (call.name === 'run_command' && typeof call.command === 'string') row.command = call.command;
  return row;
}

export function parseAgyStream(raw, { model, effort } = {}) {
  assertAllowedAgyModel({ model, effort });
  const lines = String(raw ?? '').split('\n').map(line => line.trim()).filter(Boolean);
  assert.ok(lines.length > 0, 'Antigravity produced no stream events');
  const events = lines.map(line => {
    try {
      return JSON.parse(line);
    } catch (error) {
      throw new Error(`Invalid Antigravity stream event: ${error.message}`);
    }
  });
  const resultEvents = events.filter(event => event?.event === 'result');
  assert.equal(resultEvents.length, 1, 'Expected one Antigravity result event');
  const result = resultEvents[0].result ?? {};
  assert.equal(result.status, 'SUCCESS',
    `Antigravity review did not succeed (${result.status ?? 'missing'}${result.error ? `: ${result.error}` : ''})`);
  const initEvents = events.filter(event => event?.event === 'init');
  assert.equal(initEvents.length, 1, 'Expected one Antigravity init event');
  const init = initEvents[0].init ?? {};
  assert.equal(init.model, model, 'Antigravity init model does not match review policy');
  assert.ok(typeof result.response === 'string' && result.response.trim().length > 0,
    'Antigravity returned an empty response');
  assert.ok(typeof result.conversation_id === 'string' && result.conversation_id.length > 0,
    'Missing Antigravity conversation ID');
  return {
    response: result.response,
    result,
    init,
    events,
    toolCalls: collectToolCalls(events),
  };
}

export function assertAllowedAgyTools(toolCalls, {
  cwd,
  allowedReadPaths = [],
  requireReadPaths = [],
  allowReadOnlyCommands = false,
} = {}) {
  const allowed = new Set(allowedReadPaths.map(file => path.resolve(cwd, file)));
  const required = requireReadPaths.map(file => path.resolve(cwd, file));
  const read = new Set();
  for (const call of toolCalls) {
    assert.ok(!MUTATING_TOOL_NAMES.has(call.name), `Disallowed Antigravity review tool: ${call.name}`);
    if (call.name === 'read_file' || call.name === 'view_file') {
      assert.ok(typeof call.path === 'string' && call.path.length > 0,
        `Antigravity ${call.name} did not name a file`);
      const resolved = path.resolve(cwd, call.path);
      assert.ok(allowed.has(resolved), `Antigravity read an unexpected file: ${path.basename(resolved)}`);
      read.add(resolved);
      continue;
    }
    if (call.name === 'run_command' && allowReadOnlyCommands) {
      const command = String(call.command ?? '').trim();
      assert.ok(command.length > 0 && !SHELL_METACHARACTERS.test(command) && SAFE_READ_ONLY_COMMAND.test(command),
        `Disallowed Antigravity review command: ${command.slice(0, 80)}`);
      continue;
    }
    assert.fail(`Disallowed Antigravity review tool: ${call.name ?? 'unknown'}`);
  }
  for (const file of required) {
    assert.ok(read.has(file), 'Antigravity did not read the required input file');
  }
}

function snapshotDirectory(root) {
  const entries = {};
  const visit = (dir, prefix = '') => {
    for (const name of readdirSync(dir).sort()) {
      const full = path.join(dir, name);
      const relative = prefix ? `${prefix}/${name}` : name;
      const stat = lstatSync(full);
      if (stat.isSymbolicLink()) entries[relative] = `link:${readlinkSync(full)}`;
      else if (stat.isDirectory()) {
        entries[relative] = 'dir';
        visit(full, relative);
      } else if (stat.isFile()) {
        entries[relative] = `file:${stat.size}:${createHash('sha256').update(readFileSync(full)).digest('hex')}`;
      } else entries[relative] = `other:${stat.mode}`;
    }
  };
  visit(root);
  return entries;
}

export function runAgyReview({
  cwd,
  prompt,
  viaStdin = false,
  timeoutMs,
  model = AGY_REVIEW_POLICY.model,
  effort = AGY_REVIEW_POLICY.effort,
  env = process.env,
  allowedReadPaths = [],
  requireReadPaths = [],
  allowReadOnlyCommands = false,
  tracePath = null,
  stderrPath = null,
}) {
  assert.ok(typeof cwd === 'string' && cwd.length > 0, 'Missing Antigravity working directory');
  assert.ok(Number.isFinite(timeoutMs) && timeoutMs > 0, 'Missing Antigravity timeout');
  const args = agyArgs({ prompt, model, effort, viaStdin });
  const before = snapshotDirectory(cwd);
  const child = spawnSync('agy', args, {
    cwd,
    env,
    input: viaStdin ? agyStdinMessage(prompt) : '',
    encoding: 'utf8',
    timeout: timeoutMs,
    killSignal: 'SIGKILL',
    maxBuffer: 32 * 1024 * 1024,
  });
  const after = snapshotDirectory(cwd);
  if (tracePath) writeFileSync(tracePath, child.stdout ?? '', { mode: 0o600 });
  if (stderrPath) writeFileSync(stderrPath, child.stderr ?? '', { mode: 0o600 });
  let parsed;
  try {
    assert.equal(child.status, 0,
      `Antigravity review failed: ${child.error?.message ?? child.signal ?? child.status}${child.stderr?.trim() ? ` (${child.stderr.trim().split('\n').at(-1).slice(0, 200)})` : ''}`);
    assert.ok(typeof child.stdout === 'string' && child.stdout.trim().length > 0,
      'Antigravity produced no stdout');
    parsed = parseAgyStream(child.stdout, { model, effort });
    assertAllowedAgyTools(parsed.toolCalls, {
      cwd,
      allowedReadPaths,
      requireReadPaths,
      allowReadOnlyCommands,
    });
    assert.deepEqual(after, before, 'Antigravity review modified the working directory');
  } catch (error) {
    // Keep the failed trace for diagnosis, but never under the replayable success path.
    if (tracePath) {
      try { renameSync(tracePath, tracePath + '.failed'); } catch { /* best effort */ }
    }
    throw error;
  }
  const receipt = {
    harness: 'agy',
    provider: AGY_REVIEW_POLICY.provider,
    model,
    effort,
    status: parsed.result.status,
    conversation_id: parsed.result.conversation_id,
    duration_seconds: parsed.result.duration_seconds ?? null,
    num_turns: parsed.result.num_turns ?? null,
    usage: parsed.result.usage ?? null,
    tool_calls: parsed.toolCalls.map(call => publicToolCall(call, cwd)),
  };
  return { response: parsed.response, receipt, raw: child.stdout, stderr: child.stderr ?? '' };
}
