import assert from 'node:assert/strict';
import { appendFileSync, existsSync, mkdirSync, readdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { isDeepStrictEqual } from 'node:util';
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

// The CLI silently drops the end of an oversized prompt (seen near 187,000 bytes).
export const MAX_PROMPT_BYTES = 170_000;

const systemPrompts = {
  review: 'You are the independent MHL Game TV content reviewer. Do not call tools. Return only raw JSON matching the requested schema, with no markdown code fences or extra text.',
};

const prompts = {
  review: `You are the independent MHL Game TV content reviewer. The exact HockeyTech snapshot and the entire
candidate pool follow as data. Fact-check each name, date, number, score, rank, streak and implied relationship
against that snapshot. The snapshot is losslessly compacted: {"columns":[...],"rows":[[...]]} is a list of objects,
each row's values in column order; a text value in place of "recent" or a game's "scorers" means the list is exactly
the rows it names. Image links are omitted. Assess the candidate's headline, detail and stat together. Reject missing, stale, misleading,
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

const isObject = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const IMAGE_KEYS = new Set(['logo_url', 'headshot_url']);

// Lists of objects sharing one exact key set become tables, so absent and null stay distinct.
function compact(value) {
  if (Array.isArray(value)) {
    const rows = value.map(compact);
    if (rows.length < 2 || !rows.every(isObject)) return rows;
    const columns = Object.keys(rows[0]);
    const same = row => Object.keys(row).length === columns.length && columns.every(key => Object.hasOwn(row, key));
    return rows.every(same) ? { columns, rows: rows.map(row => columns.map(key => row[key])) } : rows;
  }
  if (!isObject(value)) return value;
  return Object.fromEntries(Object.entries(value)
    .filter(([key]) => !IMAGE_KEYS.has(key)).map(([key, item]) => [key, compact(item)]));
}

// Prompt encoding only: repeated copies become references when they are exactly equal.
function compactSnapshot(snapshot) {
  const dedupe = game => game.goals && isDeepStrictEqual(game.scorers, game.goals.filter(goal => goal.mine === true))
    ? { ...game, scorers: 'goals with mine=true' } : game;
  const { recent, season_results: season } = snapshot;
  const view = { ...snapshot };
  if (season) view.season_results = season.map(dedupe);
  if (recent) {
    view.recent = season && isDeepStrictEqual(recent, season.slice(0, recent.length))
      ? `first ${recent.length} rows of season_results` : recent.map(dedupe);
  }
  return compact(view);
}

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
  const data = input.snapshot ? { ...input, snapshot: compactSnapshot(input.snapshot) } : input;
  const prompt = [systemPrompts[stage], prompts[stage], JSON.stringify(data)].join('\n\n');
  const bytes = Buffer.byteLength(prompt);
  assert.ok(bytes <= MAX_PROMPT_BYTES,
    `${stage} prompt is ${bytes} bytes, over the ${MAX_PROMPT_BYTES}-byte limit; refusing to send a prompt that would be truncated`);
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
