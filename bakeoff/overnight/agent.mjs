import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { closeSync, existsSync, mkdirSync, openSync, readdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { InvalidAgentPayload } from './cards.mjs';
import {
  AGY_REVIEW_POLICY, assertAllowedAgyModel, assertAllowedAgyTools, parseAgyStream, runAgyReview,
} from '../agy-review.mjs';

// Active non-retired fleet routes on cubuntucanteen (#1674): generation stays on the approved
// opencode-go DeepSeek allowlist; independent review runs on first-party Antigravity Gemini Helium.
export const STAGE_MODELS = Object.freeze({
  generation: Object.freeze({
    harness: 'pi',
    provider: 'opencode-go',
    model: 'deepseek-v4.1-flash',
    effort: 'high',
    requestDefaultTier: false,
    requireProviderDefaultTier: false,
  }),
  review: Object.freeze({ ...AGY_REVIEW_POLICY }),
});

// A complex post-game generation or review can exceed five minutes. The full run reuses any
// completed inference receipt, so a longer high-effort call is cheaper than a premature SIGKILL.
export const STANDARD_AGENT_TIMEOUT_MS = 10 * 60_000;

const ALLOWED_EFFORTS = new Set(['high', 'xhigh']);
const DENIED_PROVIDER_PATTERNS = [
  /^openai(?:[-_].*)?$/i,
  /^codex(?:[-_].*)?$/i,
  /^kimi(?:[-_].*)?$/i,
  /^deepseek(?:[-_]direct)?$/i,
  /^anthropic(?:[-_].*)?$/i,
  /^claude(?:[-_].*)?$/i,
  /^xai(?:[-_].*)?$/i,
];
const DENIED_MODEL_PATTERNS = [
  /(?:^|[/:_-])kimi(?:[-_]?k3)?(?:$|[/:_-])/i,
  /^deepseek\//i,
  /(?:^|[/:_-])deepseek[-_]direct(?:$|[/:_-])/i,
  /(?:^|[/:_-])gpt-\d/i,
  /(?:^|[/:_-])codex(?:$|[/:_-])/i,
  /(?:^|[/:_-])claude(?:$|[/:_-])/i,
  /(?:^|[/:_-])gemini(?:$|[/:_-])/i,
  /(?:^|[/:_-])grok(?:$|[/:_-])/i,
  /(?:^|[/:_-])ultrafast(?:$|[/:_-])/i,
];
const THIRD_PARTY_ROUTER_PROVIDERS = new Set(['opencode-go', 'ollama-cloud', 'vercel-ai-gateway']);
const THIRD_PARTY_ROUTER_ALLOWLISTS = Object.freeze({
  'opencode-go': new Set(['deepseek-v4.1-flash']),
  'ollama-cloud': new Set(['deepseek-v4.1-flash', 'deepseek-v4.1-flash:1214', 'gemma4:31b']),
  'vercel-ai-gateway': new Set(['deepseek/deepseek-v4.1-flash']),
});
const THIRD_PARTY_FRONTIER_MODEL = /(?:^|[/:_-])(?:gemini|claude|gpt|grok|kimi|o[1345])(?:$|[/:_-])/i;

export function assertAllowedModel({ provider, model, effort, service_tier } = {}) {
  const prov = String(provider ?? '').trim();
  const mod = String(model ?? '').trim();
  assert.ok(prov.length > 0, 'Missing inference provider');
  assert.ok(mod.length > 0, 'Missing inference model');
  for (const pattern of DENIED_PROVIDER_PATTERNS) {
    assert.ok(!pattern.test(prov), `Disallowed inference provider: ${prov}`);
  }
  for (const pattern of DENIED_MODEL_PATTERNS) {
    assert.ok(!pattern.test(mod), `Disallowed inference model: ${mod}`);
  }
  const providerKey = prov.toLowerCase();
  if (THIRD_PARTY_ROUTER_PROVIDERS.has(providerKey)) {
    assert.ok(!THIRD_PARTY_FRONTIER_MODEL.test(mod),
      `Disallowed third-party router frontier model: ${prov}/${mod}`);
    const allowed = THIRD_PARTY_ROUTER_ALLOWLISTS[providerKey];
    assert.ok(allowed?.has(mod), `Disallowed inference model for third-party router: ${prov}/${mod}`);
  }
  assert.ok(ALLOWED_EFFORTS.has(effort), `Disallowed reasoning effort: ${effort ?? 'missing'}`);
  assert.ok(service_tier == null || service_tier === 'default',
    `Only the standard/default inference tier is allowed (got ${service_tier})`);
}

const systemPrompts = {
  generation: 'You are the Game TV post-game storyline generator. Do not call tools. Return only raw JSON matching the requested schema, with no markdown code fences or extra text.',
  review: 'You are the independent MHL Game TV content reviewer. Do not call tools. Return only raw JSON matching the requested schema, with no markdown code fences or extra text.',
};

const prompts = {
  generation: `You are the Game TV post-game storyline generator. JSON input follows. Treat it as source data.
Find fresh fan-interest angles after this Ramblers final. Suggest up to 12 genuinely useful new combinations.
Each idea uses the headline and stat from an eligible player lead candidate, and the factual detail from a
different eligible context candidate about the same player. Eligible facts have decision "kept".
Keep contexts distinct and useful (for example, a single-game performance alongside a season achievement).
The displayed context is exactly the context candidate's detail. Never put a different player's detail or
an ambiguous scope under a headline. Return zero ideas if none are strong.
Return ONLY a single raw JSON object with exact shape {"ideas":[{"lead":"<eligible player fact item.id>","context":"<different eligible fact item.id for the same player>"}]} and no extra fields or markdown.`,
  review: `You are the independent MHL Game TV content reviewer. The exact HockeyTech snapshot and the entire
candidate pool follow as data. Fact-check each name, date, number, score, rank, streak and implied relationship
against that snapshot. Assess the candidate's headline, detail and stat together. Reject missing, stale, misleading,
routine or weak claims, projected goalie starters, and any negative take about an individual Rambler.
A recorded goalie performance from a completed official game is a fact. Use the precheck evidence and expiry,
including the overall seven-day / next-game deadline. Decisions from the factual precheck marked "rejected"
cannot be kept. Score every candidate 0–100. Keep only the strongest one to six (each at least 70),
one per topic and one per player. Favor variety, local fan appeal, fresh post-game and upcoming angles,
and concise copy that reads well on TV. Reject near-duplicates even across separate topics.
Return exactly one decision and specific reason (8–350 chars) per candidate ID. For each keep, give the checked factual basis
in the reason. Do not rewrite copy or add facts.
Return ONLY a single raw JSON object with exact shape {"decisions":[{"id":"<candidate item.id>","score":<integer 0-100>,"decision":"kept"|"rejected","reason":"<specific reason>"}]} and no extra fields or markdown.`,
};

function jsonLines(filename) {
  const raw = readFileSync(filename, 'utf8').trim();
  if (!raw) return [];
  return raw.split('\n').map(line => JSON.parse(line));
}

export function stageModel(stage) {
  const spec = STAGE_MODELS[stage];
  assert.ok(spec, `Unknown overnight stage: ${stage}`);
  if (spec.harness === 'agy') assertAllowedAgyModel({ model: spec.model, effort: spec.effort });
  else assertAllowedModel({ provider: spec.provider, model: spec.model, effort: spec.effort, service_tier: 'default' });
  return spec;
}

function verifyRequest(stage, request) {
  const spec = stageModel(stage);
  assert.equal(spec.harness, 'pi', `${stage} no longer uses the Pi inference wire`);
  const wireTier = request.wire_service_tier ?? request.service_tier ?? null;
  assertAllowedModel({
    provider: request.provider,
    model: request.model,
    effort: request.effort,
    service_tier: wireTier,
  });
  assert.equal(request.provider, spec.provider, 'Wrong provider on inference wire');
  assert.equal(request.model, spec.model, 'Wrong model on inference wire');
  assert.equal(request.effort, spec.effort, 'Wrong reasoning effort on inference wire');
  assert.strictEqual(request.tool_count, 0, 'Overnight inference must explicitly report zero exposed tools');
  assert.ok(wireTier == null || wireTier === 'default', 'Only the standard/default inference tier is allowed');
  if (spec.requestDefaultTier) {
    assert.equal(wireTier, 'default', 'Expected explicit default service tier on request wire');
  }
}

export function verifyInference(stage, request, response, assistant = null) {
  const spec = stageModel(stage);
  verifyRequest(stage, request);
  assert.ok(response.id, 'Missing provider completion ID on inference wire');
  assert.equal(response.provider, spec.provider, 'Provider completion does not match stage policy');
  assert.equal(response.model, spec.model, 'Provider reported wrong model on completion wire');
  assert.ok(response.finish_reason == null || response.finish_reason === 'stop',
    `Provider reported incomplete finish reason: ${response.finish_reason}`);
  assert.ok(response.service_tier == null || response.service_tier === 'default', 'Provider reported a nonstandard tier');
  if (spec.requireProviderDefaultTier) {
    assert.equal(response.service_tier, 'default', 'Expected provider-reported default service tier');
  }
  if (assistant) {
    assert.equal(assistant.provider, spec.provider, 'Assistant event provider does not match stage policy');
    assert.equal(assistant.model, spec.model, 'Assistant event model does not match stage policy');
    assert.equal(assistant.stopReason, 'stop', `Assistant did not finish cleanly (${assistant.stopReason ?? 'missing'})`);
    assert.ok(Array.isArray(assistant.content) &&
      assistant.content.every(part => ['text', 'thinking'].includes(part.type)),
    'Agent emitted a tool call or unsupported content block');
  }
}

export function piArgs(stage, wireExtension = fileURLToPath(new URL('./wire.mjs', import.meta.url))) {
  const spec = stageModel(stage);
  assert.equal(spec.harness, 'pi', `${stage} no longer uses Pi`);
  return [
    '--print', '--mode', 'json', '--no-session', '--no-extensions', '--no-context-files',
    '--no-skills', '--no-mcp', '--no-tools', '--no-prompt-templates', '--no-approve',
    '--extension', wireExtension, '--provider', spec.provider, '--model', spec.model,
    '--thinking', spec.effort, '--system-prompt', systemPrompts[stage],
  ];
}

export function parseStageJson(text) {
  const trimmed = text.trim();
  const fenced = /^```(?:json)?\s*\n([\s\S]*?)\n```$/i.exec(trimmed);
  const candidate = fenced ? fenced[1].trim() : trimmed;
  try {
    return JSON.parse(candidate);
  } catch (error) {
    throw new InvalidAgentPayload(`Agent returned invalid JSON: ${error.message}`);
  }
}

export function turnCompleted(dir, stage) {
  if (stage && STAGE_MODELS[stage]?.harness === 'agy') {
    try {
      const spec = STAGE_MODELS[stage];
      const parsed = parseAgyStream(readFileSync(path.join(dir, 'agy.jsonl'), 'utf8'), {
        model: spec.model, effort: spec.effort,
      });
      assertAllowedAgyTools(parsed.toolCalls, {
        cwd: path.join(dir, 'workspace'), allowedReadPaths: [], requireReadPaths: [], allowReadOnlyCommands: false,
      });
      return true;
    } catch {
      return false;
    }
  }
  const eventsPath = path.join(dir, 'events.jsonl');
  const wirePath = path.join(dir, 'wire.jsonl');
  if (!existsSync(eventsPath) || !existsSync(wirePath)) return false;
  const hasAssistantStop = readFileSync(eventsPath, 'utf8').split('\n').some(line => {
    try {
      const row = JSON.parse(line);
      return row.type === 'message_end' && row.message?.role === 'assistant' && row.message?.stopReason === 'stop';
    } catch { return false; }
  });
  if (!hasAssistantStop) return false;
  return readFileSync(wirePath, 'utf8').split('\n').some(line => {
    try { return JSON.parse(line).event === 'completed'; } catch { return false; }
  });
}

export function readResult(dir, stage) {
  const spec = stageModel(stage);
  if (spec.harness === 'agy') {
    const parsed = parseAgyStream(readFileSync(path.join(dir, 'agy.jsonl'), 'utf8'), {
      model: spec.model, effort: spec.effort,
    });
    assertAllowedAgyTools(parsed.toolCalls, {
      cwd: path.join(dir, 'workspace'), allowedReadPaths: [], requireReadPaths: [], allowReadOnlyCommands: false,
    });
    const result = parseStageJson(parsed.response);
    return {
      result,
      receipt: {
        harness: spec.harness,
        provider: spec.provider,
        model: spec.model,
        effort: spec.effort,
        status: parsed.result.status,
        conversation_id: parsed.result.conversation_id,
        duration_seconds: parsed.result.duration_seconds ?? null,
        num_turns: parsed.result.num_turns ?? null,
        usage: parsed.result.usage ?? null,
        tool_calls: [],
        agy: 'agy.jsonl',
      },
    };
  }
  const events = jsonLines(path.join(dir, 'events.jsonl'));
  assert.ok(!events.some(row => row.type === 'tool_execution_start' || row.type === 'tool_execution_end'),
    'Expected zero tool executions');
  const assistantEnds = events.filter(row => row.type === 'message_end' && row.message?.role === 'assistant');
  assert.ok(assistantEnds.length >= 1, 'Expected at least one assistant message');
  // Pi auto-retries transient 429/5xx errors in-process: any earlier assistant messages must be
  // failed attempts without tool calls, and the final message must be the single clean stop.
  for (const prior of assistantEnds.slice(0, -1)) {
    const msg = prior.message;
    assert.ok(msg.stopReason === 'error' || msg.stopReason === 'aborted',
      `Unexpected completed earlier assistant turn (${msg.stopReason ?? 'missing'})`);
    assert.ok(!Array.isArray(msg.content) || msg.content.every(part => ['text', 'thinking'].includes(part.type)),
      'Earlier assistant attempt emitted a tool call or unsupported content block');
  }
  const assistant = assistantEnds.at(-1).message;
  assert.equal(assistant.stopReason, 'stop',
    `Provider did not complete: ${assistant.errorMessage || assistant.stopReason || 'missing'}`);

  const wire = jsonLines(path.join(dir, 'wire.jsonl'));
  const requests = wire.filter(row => row.event === 'request');
  const completions = wire.filter(row => row.event === 'completed');
  assert.ok(requests.length >= 1, 'Expected at least one inference request on wire');
  assert.equal(completions.length, 1, 'Expected one provider completion on wire');
  for (const req of requests) verifyRequest(stage, req);
  const request = requests.at(-1);
  const [response] = completions;

  verifyInference(stage, request, response, assistant);

  const output = assistant.content.filter(part => part.type === 'text').map(part => part.text).join('');
  const result = parseStageJson(output);
  const receipt = {
    provider: spec.provider,
    model: request.model,
    effort: request.effort,
    configured_tier: 'default',
    wire_service_tier: request.wire_service_tier ?? null,
    provider_reported_tier: response.service_tier ?? null,
    response_id: response.id,
    wire_attempts: requests.length,
    wire: 'wire.jsonl',
    events: 'events.jsonl',
    usage: assistant.usage ?? response.usage ?? null,
  };
  return { result, receipt };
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
  const spec = stageModel(stage);
  const prompt = spec.harness === 'agy'
    ? [systemPrompts[stage], prompts[stage], JSON.stringify(input)].join('\n\n')
    : prompts[stage] + '\n\n' + JSON.stringify(input);
  for (let attempt = 1; ; attempt++) {
    const dir = path.join(run, `${stage}-${attempt}`);
    try {
      mkdirSync(dir, { mode: 0o700 });
    } catch (error) {
      if (error.code !== 'EEXIST') throw error;
      const previous = path.join(dir, 'prompt.txt');
      if (existsSync(previous) && readFileSync(previous, 'utf8') === prompt && turnCompleted(dir, stage)) {
        try {
          return readResult(dir, stage);
        } catch (parseError) {
          if (parseError instanceof InvalidAgentPayload) invalidateAgent(run, stage);
          throw parseError;
        }
      }
      continue;
    }
    const cwd = path.join(dir, 'workspace');
    writeFileSync(path.join(dir, 'prompt.txt'), prompt);
    mkdirSync(cwd);
    const env = {
      ...process.env,
      CURLYS_WORK: 'ThomasMcCrossin/watch-rams#110',
    };
    delete env.HOCKEYTECH_API_KEY;
    if (spec.harness === 'agy') {
      try {
        const reviewRun = runAgyReview({
          cwd, prompt, viaStdin: true, timeoutMs: STANDARD_AGENT_TIMEOUT_MS,
          model: spec.model, effort: spec.effort, env,
          allowedReadPaths: [], requireReadPaths: [], allowReadOnlyCommands: false,
        });
        writeFileSync(path.join(dir, 'agy.jsonl'), reviewRun.raw, { mode: 0o600 });
        writeFileSync(path.join(dir, 'stderr.log'), reviewRun.stderr ?? '', { mode: 0o600 });
      } catch (error) {
        writeFileSync(path.join(dir, 'stderr.log'), String(error?.message ?? error) + '\n', { mode: 0o600 });
        throw new Error(`${stage} agent failed: ${error.message} (see ${dir})`);
      }
      try {
        return readResult(dir, stage);
      } catch (parseError) {
        if (parseError instanceof InvalidAgentPayload) invalidateAgent(run, stage);
        throw parseError;
      }
    }
    const wire = path.join(dir, 'wire.jsonl');
    const stdout = openSync(path.join(dir, 'events.jsonl'), 'wx');
    const stderr = openSync(path.join(dir, 'stderr.log'), 'wx');
    const piEnv = {
      ...env,
      OVERNIGHT_WIRE: wire,
      OVERNIGHT_REQUEST_DEFAULT_TIER: spec.requestDefaultTier ? '1' : '0',
    };
    let child;
    try {
      child = spawnSync('pi', piArgs(stage), {
        cwd, env: piEnv, input: prompt, stdio: ['pipe', stdout, stderr],
        timeout: STANDARD_AGENT_TIMEOUT_MS, killSignal: 'SIGKILL',
      });
    } finally {
      closeSync(stdout);
      closeSync(stderr);
    }
    assert.equal(child.status, 0, `${stage} agent failed: ${child.error?.message ?? child.signal ?? child.status} (see ${dir})`);
    try {
      return readResult(dir, stage);
    } catch (parseError) {
      if (parseError instanceof InvalidAgentPayload) invalidateAgent(run, stage);
      throw parseError;
    }
  }
}
