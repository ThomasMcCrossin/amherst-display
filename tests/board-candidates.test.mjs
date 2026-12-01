import assert from 'node:assert/strict';
import test from 'node:test';
import { generateCandidates, reviewCandidates } from '../bakeoff/review_candidates.mjs';
import { publishCandidates } from '../bakeoff/publish_candidates.mjs';

const generated_at = '2026-12-01T04:00:00.000Z';
const now = Date.parse(generated_at) + 1000;
const game = i => ({
  id: 50 - i, date: `2026-11-${28 - i}`, start_iso: `2026-11-${28 - i}T19:00:00-04:00`,
  home: true, opp: { id: 2, abbr: 'VAL' }, score: { for: 4, against: 1 },
  pp: { for: '2/4' }, three_stars: [],
});
const season_results = Array.from({ length: 5 }, (_, i) => game(i));
season_results[0].starting_goalie = { for: { id: 9, name: 'Drew Grant', sv: 42, sa: 43 } };
const last5 = season_results.map(g => ({ game_id: g.id, pts: 2, g: 1, a: 1 }));
const skaters = [
  { id: 42, name: 'Jamie Miller', last5: [{ ...last5[0], pts: 4, a: 3 }, ...last5.slice(1)] },
  { id: 43, name: 'Alex White', last5 },
];
const board = {
  generated_at, season_results, recent: season_results, skaters,
  goalies: [{ id: 9, name: 'Drew Grant' }], next_game: null,
  standings: { divisions: [{ rows: [{ is_ramblers: true, gp: 5 }] }] },
  league_leaders: {}, source_fetched_at: Object.fromEntries([
    'schedule', 'teams_overall', 'player_42', 'player_43', ...season_results.map(g => `gameSummary_${g.id}`),
  ].map(key => [key, generated_at])),
};

test('publishes exact approved copy with current evidence and retains regular insights', () => {
  const snapshot = structuredClone(board);
  const miller = snapshot.skaters[0];
  miller.name = 'Coen Miller';
  miller.last5[0] = { ...miller.last5[0], pts: 6, g: 0, a: 6 };
  const regular = {
    id: 'existing', kind: 'team', priority: 2, confidence: 'fact', sources: ['schedule'],
    headline: 'Amherst schedule', detail: 'The club has played five games.',
  };
  const insights = { source_generated_at: generated_at, items: [regular] };
  assert.deepEqual(publishCandidates(snapshot, insights, now).items, [{
    id: 'scoring-surge-42', kind: 'player', player_id: 42,
    priority: 2, confidence: 'derived', valid_until: '2026-12-05T23:00:00.000Z',
    headline: 'Miller put up 14 points in Amherst’s last five games',
    detail: 'Coen Miller had 4 goals and 10 assists in 5 appearances through Nov 28.',
    stat: { value: '14', label: 'points in team’s last 5' },
    sources: ['schedule', 'player_42'],
    source_fetched_at: { schedule: generated_at, player_42: generated_at },
  }, regular]);
  assert.deepEqual(publishCandidates(snapshot, insights, now + 30 * 60000).items, [regular]);
  const collision = { ...regular, id: 'scoring-surge-42' };
  assert.deepEqual(publishCandidates(snapshot, { ...insights, items: [collision] }, now).items, [collision]);
  const later = '2026-12-06T00:00:00.000Z';
  const refreshed = { ...snapshot, generated_at: later, source_fetched_at: { schedule: later, player_42: later } };
  assert.deepEqual(publishCandidates(refreshed, { ...insights, source_generated_at: later }, Date.parse(later)).items,
    [regular]);
  miller.last5[0].g = 1;
  miller.last5[0].a = 5;
  assert.deepEqual(publishCandidates(snapshot, insights, now).items, [regular]);
  assert.throws(() => publishCandidates(snapshot, { ...insights, source_generated_at: 'old' }, now),
    /Board and insights revisions differ/);
});

test('ranks real claims and rejects duplicate angles and weaker stories', () => {
  const { kept, reviewed } = reviewCandidates(board, generateCandidates(board), now);
  assert.deepEqual(kept.map(i => i.headline), [
    'Miller put up 12 points in Amherst’s last five games',
    'Amherst’s power play went 10-for-20 in five games',
    'Grant made 42 saves against VAL',
  ]);
  const verdicts = Object.fromEntries(reviewed.map(r => [r.item.id, r.reason]));
  assert.equal(verdicts['scoring-surge-43'], 'Same angle as higher-ranked scoring-surge-42.');
  assert.equal(verdicts['latest-skaters-42'], 'Same player as higher-ranked scoring-surge-42.');
  assert.equal(verdicts['latest-skaters-43'], 'Two points falls short of the three-point game threshold.');
  assert.deepEqual(reviewed[0].sources, [
    { key: 'schedule', fetched_at: generated_at },
    { key: 'player_42', fetched_at: generated_at },
  ]);
});

test('refuses an unverified goalie claim, negative individual copy and stale evidence', () => {
  const candidates = generateCandidates(board);
  const goalie = candidates.find(c => c.item.id === 'save-night-50');
  const skater = candidates.find(c => c.item.id === 'scoring-surge-42');
  const boardCopy = { ...board, source_fetched_at: { ...board.source_fetched_at, player_43: '2026-11-30T00:00:00Z' } };
  const { kept, reviewed } = reviewCandidates(boardCopy, [
    { ...goalie, item: { ...goalie.item, headline: 'Grant starts for Amherst on Friday' } },
    { ...skater, item: { ...skater.item, headline: 'Miller is in a slump' } },
    candidates.find(c => c.item.id === 'scoring-surge-43'),
  ], now);
  assert.deepEqual(kept, []);
  assert.deepEqual(reviewed.map(r => r.reason), [
    'scoring-surge-42: negative wording about a Ramblers player: Miller is in a slump Jamie Miller had 5 goals and 7 assists in 5 appearances through Nov 28. 12 points in team’s last 5',
    'Missing or stale HockeyTech timestamp for player_43.',
    'Goalie copy must match a completed HockeyTech game sheet.',
  ]);
  const future = reviewCandidates(board, [skater], now + 31 * 60000);
  assert.equal(future.reviewed[0].reason, 'Board snapshot is missing, future-dated, or over 30 minutes old.');
});

test('uses the goalie game date for expiry even when a newer final has arrived', () => {
  const copy = structuredClone(board);
  copy.season_results[2].starting_goalie = { for: { id: 9, name: 'Drew Grant', sv: 58, sa: 59 } };
  copy.season_results[2].date = '2026-11-20';
  copy.season_results[2].start_iso = '2026-11-20T19:00:00-04:00';
  const report = reviewCandidates(copy, generateCandidates(copy), now);
  assert.equal(report.reviewed.find(r => r.item.id === 'save-night-48').reason, 'The story has expired.');
  assert.equal(report.kept.find(i => i.kind === 'goalie').headline, 'Grant made 42 saves against VAL');
});

test('invalid source data suppresses only the affected candidate', () => {
  const copy = structuredClone(board);
  copy.season_results[0].starting_goalie.for.sv = undefined;
  copy.season_results[1].starting_goalie = { for: { id: 9, name: 'Drew Grant', sv: 52, sa: 51 } };
  copy.season_results[2].starting_goalie = { for: { id: 9, name: 'Drew Grant', sv: 42, sa: 43 } };
  copy.season_results[2].start_iso = 'unknown';
  const report = reviewCandidates(copy, generateCandidates(copy), now);
  assert.equal(report.reviewed.some(r => r.item.kind === 'goalie'), false);
  assert.equal(report.kept[0].headline, 'Miller put up 12 points in Amherst’s last five games');
});

test('invalid upcoming dates leave unrelated candidates eligible', () => {
  const copy = structuredClone(board);
  const upcoming = { id: 51, home: true, opp: { id: 2, abbr: 'VAL' }, start_iso: '2026-12-04T19:00:00-04:00' };
  copy.season_results[0].score.for = 6;
  copy.upcoming = [upcoming];
  copy.next_game = { ...upcoming, opponent: upcoming.opp };
  assert.equal(generateCandidates(copy).find(c => c.item.id === 'last-visit-51').item.headline,
    'Amherst scored 6 last time Valley visited');
  copy.next_game.start_iso = 20261204;
  upcoming.start_iso = '2026-11-31T19:00:00-04:00';
  const report = reviewCandidates(copy, generateCandidates(copy), now);
  assert.equal(report.reviewed.some(r => r.item.kind === 'matchup'), false);
  assert.equal(report.kept[0].headline, 'Miller put up 12 points in Amherst’s last five games');
});
