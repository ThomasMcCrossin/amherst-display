import assert from 'node:assert/strict';
import { appendFileSync, existsSync, mkdirSync, readdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { InvalidAgentPayload } from './cards.mjs';
import {
  AGY_REVIEW_POLICY, assertAllowedAgyModel, assertAllowedAgyTools, parseAgyStream, runAgyReview,
} from '../agy-review.mjs';

// Active non-retired fleet route on cubuntucanteen (#1674, #1745): independent review runs on
// first-party Antigravity Gemini Helium. The old idea-generation stage was removed in #93.
export const STAGE_MODELS = Object.freeze({
  review: Object.freeze({ ...AGY_REVIEW_POLICY }),
});

// A complex post-game review can exceed five minutes. The full run reuses any completed
// inference receipt, so a longer high-effort call is cheaper than a premature SIGKILL.
export const STANDARD_AGENT_TIMEOUT_MS = 10 * 60_000;

const systemPrompts = {
  review: 'You are the independent MHL Game TV content reviewer. Do not call tools. Return only raw JSON matching the requested schema, with no markdown code fences or extra text.',
};

const prompts = {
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

export function stageModel(stage) {
  const spec = STAGE_MODELS[stage];
  assert.ok(spec, `Unknown overnight stage: ${stage}`);
  assert.equal(spec.harness, 'agy', `${stage} must use first-party agy`);
  assertAllowedAgyModel({ model: spec.model, effort: spec.effort });
  return spec;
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

export function turnCompleted(dir, stage = 'review') {
  try {
    const spec = stageModel(stage);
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

export function readResult(dir, stage = 'review') {
  const spec = stageModel(stage);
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
  const prompt = [systemPrompts[stage], prompts[stage], JSON.stringify(input)].join('\n\n');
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
    try {
      runAgyReview({
        cwd, prompt, viaStdin: true, timeoutMs: STANDARD_AGENT_TIMEOUT_MS,
        model: spec.model, effort: spec.effort, env,
        allowedReadPaths: [], requireReadPaths: [], allowReadOnlyCommands: false,
        tracePath: path.join(dir, 'agy.jsonl'), stderrPath: path.join(dir, 'stderr.log'),
      });
    } catch (error) {
      appendFileSync(path.join(dir, 'stderr.log'), String(error?.message ?? error) + '\n', { mode: 0o600 });
      throw new Error(`${stage} agent failed: ${error.message} (see ${dir})`);
    }
    try {
      return readResult(dir, stage);
    } catch (parseError) {
      if (parseError instanceof InvalidAgentPayload) invalidateAgent(run, stage);
      throw parseError;
    }
  }
}
