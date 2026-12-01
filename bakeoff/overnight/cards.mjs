import assert from 'node:assert/strict';
import { freshnessProblem, generateCandidates, reviewCandidates } from '../review_candidates.mjs';
import { validate } from '../build_insights.mjs';

const DAY = 86_400_000;
const MAX_AGE = 30 * 60_000;
const lastName = name => name.split(' ').slice(1).join(' ') || name;

// A snapshot, its evidence or a reviewed card that goes stale between generation and publication is
// a freshness failure: the caller retries from a new snapshot instead of blaming the agent's answer
// or writing a terminal refusal for the game.
export class FreshnessFailure extends Error {
  constructor(message) {
    super(message);
    this.name = 'FreshnessFailure';
  }
}

const fresh = (condition, message) => {
  if (!condition) throw new FreshnessFailure(message);
};

export function revision(board) {
  const final = board.season_results?.[0];
  if (!final?.final || !Number.isSafeInteger(final.id)) return null;
  return [
    final.id, final.score.for, final.score.against, board.season,
    board.season_results.length, board.next_game?.id ?? null, board.next_game?.start_iso ?? null,
  ];
}

export function checkSnapshot(board, gameId, now) {
  const built = Date.parse(board.generated_at);
  assert.ok(built <= now, 'Stale or future HockeyTech snapshot');
  fresh(now - built < MAX_AGE, 'Stale or future HockeyTech snapshot');
  assert.equal(revision(board)?.[0], gameId, 'Snapshot does not cover the latest official final');
  assert.equal(board.recent[0].id, gameId, 'Recent and season results disagree');
  const finalIds = new Set();
  for (const game of board.season_results) {
    assert.ok(game.final && !finalIds.has(game.id) && Array.isArray(game.goals) &&
      Number.isInteger(game.score.for) && Number.isInteger(game.score.against) &&
      Number.isFinite(Date.parse(game.start_iso)), 'Incomplete official final or game sheet');
    finalIds.add(game.id);
  }
  const club = board.standings.divisions.flatMap(division => division.rows).find(row => row.is_ramblers);
  assert.equal(club?.gp, finalIds.size, 'Standings and official season results disagree');
  const required = ['schedule', 'schedule_prev', 'teams_overall', 'teams_special', 'statviewtype_skaters',
    'statviewtype_goalies', 'league_skaters', 'league_goalies', ...[...finalIds].map(id => `gameSummary_${id}`)];
  for (const key of required) {
    const time = Date.parse(board.source_fetched_at[key]);
    assert.ok(time <= built, `Fresh HockeyTech source required: ${key}`);
    fresh(now - time < MAX_AGE, `Fresh HockeyTech source required: ${key}`);
  }
}

function postgameAngles(board) {
  const game = board.season_results[0];
  const evidence = ['schedule', `gameSummary_${game.id}`];
  const date = new Intl.DateTimeFormat('en-CA', { month: 'short', day: 'numeric',
    timeZone: 'America/Halifax' }).format(new Date(game.start_iso));
  const against = game.home ? `vs ${game.opp.abbr}` : `at ${game.opp.abbr}`;
  const candidates = [];
  const add = (topic, player, score, headline, detail, stat, verdict = null) => {
    const subject = player?.id;
    candidates.push({ topic, subject, score, evidence, verdict, item: {
      id: `postgame-${topic}-${subject ?? game.id}`, kind: player ? 'player' : 'team', priority: 2,
      ...(player ? { player_id: subject } : {}), confidence: 'derived', sources: evidence,
      headline, detail, stat, valid_until: new Date(Date.parse(game.start_iso) + 7 * DAY).toISOString(),
    } });
  };
  for (const player of board.skaters.filter(p => p.pos !== 'G')) {
    const goals = game.scorers.filter(goal => goal.scorer_id === player.id);
    const assists = game.scorers.filter(goal => goal.assists.includes(player.name));
    const star = game.three_stars.find(p => p.id === player.id && p.team === board.team.abbr);
    const name = lastName(player.name);
    const points = goals.length + assists.length;
    if (assists.length >= 3) {
      add('playmaking', player, 94, `${name} set up ${assists.length} goals ${against}`,
        `${player.name} assisted on ${assists.length} of Amherst’s ${game.score.for} goals on ${date}.`,
        { value: String(assists.length), label: 'assists last game' });
    }
    if (star) {
      const place = ['first', 'second', 'third'][star.star - 1];
      if (!place) continue;
      add('game-stars', player, 84 + points, `${name} named ${place} star ${against}`,
        `${player.name} had ${goals.length} goals and ${assists.length} assists on ${date}.`,
        { value: ['1st', '2nd', '3rd'][star.star - 1], label: 'game star' },
        star.star === 3 && points < 3 ? 'Third star with fewer than three points.' : null);
    }
    const winner = goals.find(goal => goal.gwg);
    if (winner && game.result === 'W' && winner.period.toLowerCase().includes('overtime')) {
      add('overtime-winner', player, 96, `${name} scored the overtime winner ${against}`,
        `${player.name} finished Amherst’s ${game.score.for}–${game.score.against} win on ${date}.`,
        { value: 'OT', label: 'game-winning goal' });
    }
  }
  const third = game.scorers.filter(goal => goal.period === '3rd').length;
  if (third >= 3) {
    add('third-period-scoring', null, 85, `Amherst scored ${third} in the third ${against}`,
      `${third} of the Ramblers’ ${game.score.for} goals came in the third period on ${date}.`,
      { value: String(third), label: 'third-period goals' });
  }
  return candidates;
}

export function factBank(board, now) {
  const candidates = [...generateCandidates(board), ...postgameAngles(board)];
  for (const candidate of candidates) {
    if (candidate.topic === 'local-crowd') candidate.verdict = 'Standalone attendance counts belong in the attendance visual.';
  }
  return reviewCandidates(board, candidates, now, { shortlist: false }).reviewed;
}

// A malformed agent response is an inference fault, not a factual refusal: the caller retries it
// instead of writing a terminal receipt that would remove the game from the queue.
export class InvalidAgentPayload extends Error {
  constructor(message) {
    super(message);
    this.name = 'InvalidAgentPayload';
  }
}

const valid = (condition, message) => {
  if (!condition) throw new InvalidAgentPayload(message);
};

function exactKeys(value, keys) {
  valid(value && typeof value === 'object' && !Array.isArray(value), 'Expected a JSON object');
  valid(JSON.stringify(Object.keys(value).sort()) === JSON.stringify([...keys].sort()),
    'Unexpected JSON fields');
}

const playerScopes = {
  'last-game-standout': 'Last game', 'playmaking': 'Last game', 'game-stars': 'Last game', 'overtime-winner': 'Last game',
  'recent-scoring': 'Recent form', 'recent-stars': 'Recent form', 'league-scoring': 'Season totals',
};

export function candidatePool(facts, generation) {
  exactKeys(generation, ['ideas']);
  valid(Array.isArray(generation.ideas) && generation.ideas.length <= 12, 'Invalid generated idea list');
  const byId = new Map(facts.map(fact => [fact.item.id, fact]));
  const used = new Set();
  const ideas = generation.ideas.map(idea => {
    exactKeys(idea, ['lead', 'context']);
    const lead = byId.get(idea.lead) ?? facts.find(({ item }) =>
      idea.lead === `${item.headline} — ${item.stat?.value} ${item.stat?.label}`);
    const context = byId.get(idea.context) ?? facts.find(({ item, subject }) =>
      subject === lead?.subject && idea.context === item.detail && item.id !== lead?.item.id);
    valid(lead?.decision === 'kept' && context?.decision === 'kept' && lead !== context &&
      lead.item.kind === 'player' && context.item.kind === 'player' &&
      lead.subject && lead.subject === context.subject, 'Generated idea has unverified or unrelated facts');
    valid(lead.item.detail !== context.item.detail, 'Generated idea repeats the same detail');
    const leadScope = playerScopes[lead.topic], contextScope = playerScopes[context.topic];
    valid(leadScope && contextScope, 'Generated idea has an unknown statistical scope');
    const detail = leadScope === contextScope ? context.item.detail : `${contextScope} · ${context.item.detail}`;
    const id = `agent-${lead.item.id}-with-${context.item.id}`;
    valid(!used.has(id), 'Duplicate generated idea');
    used.add(id);
    const sources = [...new Map([...lead.sources, ...context.sources].map(s => [s.key, s])).values()];
    const windows = [lead.item.valid_until, context.item.valid_until].filter(Boolean).map(Date.parse);
    return { ...lead, sources, evidence: sources.map(s => s.key), item: { ...lead.item, id,
      detail, sources: sources.map(s => s.key),
      valid_until: windows.length ? new Date(Math.min(...windows)).toISOString() : null,
    } };
  });
  return [...facts, ...ideas];
}

export function approve(board, gameId, selection, now, { snapshot = checkSnapshot, candidates } = {}) {
  assert.ok(Array.isArray(candidates), 'A review is approved only against the pool it received');
  snapshot(board, gameId, now);
  const pool = candidates;
  exactKeys(selection, ['decisions']);
  valid(Array.isArray(selection.decisions) && selection.decisions.length === pool.length, 'Review must cover the whole pool');
  const decisions = new Map();
  const byId = new Map(pool.map(fact => [fact.item.id, fact]));
  for (const row of selection.decisions) {
    exactKeys(row, ['id', 'score', 'decision', 'reason']);
    valid(byId.has(row.id) && !decisions.has(row.id), 'Unknown or duplicate reviewed candidate');
    valid(Number.isInteger(row.score) && row.score >= 0 && row.score <= 100 &&
      ['kept', 'rejected'].includes(row.decision) && typeof row.reason === 'string' &&
      row.reason.trim().length >= 8 && row.reason.length <= 350, 'Invalid reviewer decision');
    decisions.set(row.id, row);
  }
  const kept = [];
  const topics = new Set(), subjects = new Set();
  const reviewed = pool.map(candidate => {
    const row = decisions.get(candidate.item.id);
    if (row.decision === 'kept') {
      assert.equal(candidate.decision, 'kept', `Rejected by factual gate: ${candidate.item.id} (${candidate.reason})`);
      // The gate accepted this fact when the review started. If it has gone stale since, the
      // reviewer answered truthfully about the pool it received: retry from a new snapshot instead
      // of blaming the answer or writing a terminal refusal for the game.
      const problem = freshnessProblem(board, candidate, now);
      if (problem) throw new FreshnessFailure(`Candidate ${candidate.item.id} went stale during review: ${problem}`);
      assert.ok(row.score >= 70 && !topics.has(candidate.topic) &&
        (!candidate.subject || !subjects.has(candidate.subject)), 'Kept cards must have distinct topics and players');
      topics.add(candidate.topic);
      if (candidate.subject) subjects.add(candidate.subject);
      const next = Date.parse(board.next_game?.start_iso);
      const expires = Math.min(Date.parse(board.recent[0].start_iso) + 7 * DAY,
        candidate.item.valid_until ? Date.parse(candidate.item.valid_until) : Infinity,
        Number.isFinite(next) ? next : Infinity);
      if (!(expires > now)) throw new FreshnessFailure('Approved card has already expired');
      kept.push({ ...candidate.item, valid_until: new Date(expires).toISOString(), score: row.score,
        source_fetched_at: Object.fromEntries(candidate.sources.map(source => [source.key, source.fetched_at])) });
    }
    return { ...candidate, ...row };
  });
  assert.ok(kept.length >= 1 && kept.length <= 6, 'Review must keep one to six distinct cards');
  const cards = kept.sort((a, b) => b.score - a.score).map(({ score, ...item }) => item);
  assert.deepEqual(validate(cards, board), [], 'Approved copy failed independent board validation');
  return { source_generated_at: board.generated_at, reviewed_at: new Date(now).toISOString(),
    game_id: gameId, revision: revision(board), kept: cards, reviewed };
}
