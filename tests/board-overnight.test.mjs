import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { verifyInference } from '../bakeoff/overnight/agent.mjs';
import { approve, candidatePool, checkSnapshot, factBank } from '../bakeoff/overnight/cards.mjs';
import { runOvernight, selectGame } from '../bakeoff/overnight/run.mjs';

const generatedAt = '2026-12-01T05:20:00.000Z';
const now = Date.parse(generatedAt) + 1000;
const gameId = 5137;
const game = offset => ({
  id: gameId - offset, date: `2026-11-${28 - offset}`, start_iso: `2026-11-${28 - offset}T19:00:00-04:00`,
  final: true, home: true, opp: { id: 2, abbr: 'VAL' }, score: { for: 4, against: 1 }, result: 'W',
  pp: { for: '2/4' }, goals: [], scorers: [], three_stars: [], attendance: 850,
});
const season = Array.from({ length: 5 }, (_, i) => game(i));
season[0].starting_goalie = { for: { id: 9, name: 'Drew Grant', sv: 42, sa: 43 } };
const board = {
  generated_at: generatedAt, team: { id: 1, abbr: 'AMH' }, season: '2026-27', season_results: season, recent: season,
  skaters: [{ id: 42, name: 'Coen Miller', last5: season.map((g, i) => ({ game_id: g.id, pts: i ? 2 : 3, g: 1, a: i ? 1 : 2 })) }],
  goalies: [{ id: 9, name: 'Drew Grant' }], next_game: { id: 5146, start_iso: '2026-12-04T19:00:00-04:00', opponent: { id: 5 } },
  standings: { divisions: [{ rows: [{ is_ramblers: true, gp: season.length }] }] }, league_leaders: {},
  source_fetched_at: Object.fromEntries(['schedule', 'schedule_prev', 'teams_overall', 'teams_special',
    'statviewtype_skaters', 'statviewtype_goalies', 'league_skaters', 'league_goalies', 'player_42',
    ...season.map(g => `gameSummary_${g.id}`)].map(key => [key, generatedAt])),
};
const generation = { ideas: [{ lead: 'latest-skaters-42', context: 'scoring-surge-42' }] };
const candidateIds = candidatePool(factBank(board, now), generation).map(row => row.item.id);
const review = (...keep) => ({ decisions: candidateIds.map(id =>
  ({ id, score: keep.includes(id) ? 90 : 40, decision: keep.includes(id) ? 'kept' : 'rejected',
    reason: keep.includes(id) ? 'Verified in the official game sheet.' : 'Less timely than the selected angles.' })) });
const combined = 'agent-latest-skaters-42-with-scoring-surge-42';
const copy = (...keep) => approve(board, gameId, generation, review(...keep), now);

test('selects only the latest recent final during the Halifax overnight window', () => {
  assert.deepEqual(selectGame(board, () => false, now), { status: 'new-final', game_id: gameId });
  assert.deepEqual(selectGame(board, () => true, now), { status: 'already-published', game_id: gameId });
  assert.equal(selectGame(board, () => false, now + 9 * 3600000).status, 'outside-overnight-window');
  assert.equal(selectGame(board, () => false, now + 9 * 3600000, gameId).status, 'new-final');
  const upcoming = { ...board, season_results: [{ ...season[0], final: false }] };
  assert.equal(selectGame(upcoming, () => false, now).status, 'no-final');
  assert.throws(() => selectGame(board, () => false, now, gameId - 1), /latest official final/);
});

test('requires observed standard tier and high effort on the inference wire', () => {
  const request = { model: 'gpt-6.2-sol', reasoning: { effort: 'high' } };
  assert.doesNotThrow(() => verifyInference(request, {}));
  assert.doesNotThrow(() => verifyInference({ ...request, service_tier: 'default' }, { service_tier: 'default' }));
  assert.throws(() => verifyInference({ ...request, service_tier: 'ultrafast' }, {}), /standard\/default inference tier/);
  assert.throws(() => verifyInference(request, { service_tier: 'ultrafast' }), /nonstandard tier/);
  assert.throws(() => verifyInference({ ...request, model: 'wrong-model' }, {}), /Wrong model/);
  assert.throws(() => verifyInference({ ...request, reasoning: { effort: 'low' } }, {}), /Wrong reasoning effort/);
});

test('builds agent compositions from verified facts and caps validity at the next game', () => {
  const report = copy(combined, 'save-night-5137');
  assert.deepEqual(report.kept.map(item => ({ id: item.id, expiry: item.valid_until })), [
    { id: 'save-night-5137', expiry: '2026-12-04T23:00:00.000Z' },
    { id: combined, expiry: '2026-12-04T23:00:00.000Z' },
  ]);
  assert.equal(report.kept[1].detail, 'Recent form · Coen Miller had 5 goals and 6 assists in 5 appearances through Nov 28.');
  assert.throws(() => copy(combined, 'scoring-surge-42'), /distinct topics and players/);
  assert.throws(() => copy('home-crowd'), /Standalone attendance counts/);
});

test('rejects injected numbers, goalie projections, missing evidence and expired cards', () => {
  const pool = factBank(board, now);
  assert.throws(() => candidatePool(pool, { ideas: [{ lead: 'latest-skaters-42', context: 'save-night-5137' }] }),
    /unverified or unrelated facts/);
  assert.throws(() => candidatePool(pool, { ideas: [{ ...generation.ideas[0], headline: 'Miller scored 99 goals' }] }),
    /Unexpected JSON fields/);
  const injected = review('save-night-5137');
  injected.decisions.find(row => row.decision === 'kept').detail = 'Grant gets the nod on Friday.';
  assert.throws(() => approve(board, gameId, generation, injected, now), /Unexpected JSON fields/);
  const missing = { ...board, source_fetched_at: { ...board.source_fetched_at, player_42: null } };
  const noGeneration = { ideas: [] };
  const rejected = { decisions: factBank(missing, now).map(({ item }) => ({
    id: item.id, decision: item.id === 'latest-skaters-42' ? 'kept' : 'rejected', score: 90, reason: 'Claim checked carefully.',
  })) };
  assert.throws(() => approve(missing, gameId, noGeneration, rejected, now), /Missing or stale HockeyTech timestamp for player_42/);
  const expired = { ...board, next_game: { ...board.next_game, start_iso: '2026-12-01T05:19:00Z' } };
  assert.throws(() => approve(expired, gameId, generation, review(combined), now), /already expired/);
  assert.throws(() => checkSnapshot(board, gameId, now + 30 * 60000), /Stale or future/);
  const missingSheet = { ...board, source_fetched_at: { ...board.source_fetched_at, gameSummary_5137: null } };
  assert.throws(() => checkSnapshot(missingSheet, gameId, now), /Fresh HockeyTech source required: gameSummary_5137/);
});

function setup(t) {
  const parent = path.join(homedir(), '.local/state/watch-rams');
  mkdirSync(parent, { recursive: true });
  const root = mkdtempSync(path.join(parent, 'overnight-test-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const deploy = path.join(root, 'deploy'), state = path.join(root, 'state'), data = path.join(deploy, 'data');
  mkdirSync(data, { recursive: true });
  const live = path.join(data, 'overnight-storylines.json');
  const original = '{"lastKnownGood": true}\r\n';
  writeFileSync(live, original);
  writeFileSync(path.join(data, 'board.json'), JSON.stringify(board));
  const seen = [];
  return { deploy, state, live, original, seen, args: {
    deploy, state, clock: () => now, log: () => {},
    snapshot: run => {
      writeFileSync(path.join(run, 'board.json'), JSON.stringify(board));
      const raw = path.join(run, 'raw');
      mkdirSync(raw);
      for (const game of season) writeFileSync(path.join(raw, `gameSummary_${game.id}.json`), JSON.stringify({
        details: { id: game.id, final: '1' },
        homeTeam: { info: { id: board.team.id }, stats: { goals: game.score.for } },
        visitingTeam: { info: { id: game.opp.id }, stats: { goals: game.score.against } },
      }));
    },
    agent: (run, stage) => { seen.push(stage); return { result: stage === 'generation' ? generation : review(combined), receipt: {} }; },
    render: () => {},
    connect: async () => ({ close: async () => {}, verify: async () => {} }),
  } };
}

test('fails closed on a render rejection and writes the fresh home-final event', async t => {
  const { args, live, original, state } = setup(t);
  await assert.rejects(runOvernight({ ...args, render: () => { throw new Error('render clipping'); } }), /render clipping/);
  assert.equal(readFileSync(live, 'utf8'), original);
  const [run] = readdirSync(path.join(state, String(gameId)));
  assert.equal(JSON.parse(readFileSync(path.join(state, String(gameId), run, 'failure.json'))).stage, 'render');
  assert.equal(JSON.parse(readFileSync(path.join(state, 'home-finals', `${gameId}.json`))).game_id, gameId);
});

test('rolls back byte-for-byte if the real-kiosk gate fails after atomic replacement', async t => {
  const { args, live, original, deploy, state } = setup(t);
  await assert.rejects(runOvernight({ ...args, connect: async () => ({
    close: async () => {}, verify: async feed => {
      assert.deepEqual(JSON.parse(readFileSync(live)), feed);
      assert.deepEqual(readdirSync(path.join(deploy, 'data')).sort(), ['board.json', 'overnight-storylines.json']);
      throw new Error('Pi did not show candidate');
    },
  }) }), /Pi did not show candidate/);
  assert.equal(readFileSync(live, 'utf8'), original);
  assert.ok(!readdirSync(state).includes('publish-pending.json'));
  assert.ok(!readdirSync(path.join(state, String(gameId))).includes('published.json'));
});

test('keeps an atomically verified publication and skips repeat runs with zero agent calls', async t => {
  const { args, live, seen, state } = setup(t);
  const result = await runOvernight(args);
  assert.equal(result.status, 'published');
  assert.deepEqual(result.kept, [combined]);
  assert.equal(JSON.parse(readFileSync(live)).items[0].id, combined);
  assert.equal(JSON.parse(readFileSync(path.join(state, String(gameId), 'published.json'))).game_id, gameId);
  assert.deepEqual(await runOvernight({ ...args, forceGame: gameId }), { status: 'already-published', game_id: gameId });
  assert.deepEqual(seen, ['generation', 'review']);
});

test('recovers a crashed unaccepted swap before advancing the game gate', async t => {
  const { args, live, original, state, seen } = setup(t);
  const gameDir = path.join(state, String(gameId)), run = path.join(gameDir, 'run-crashed');
  mkdirSync(run, { recursive: true });
  const feed = '{"interrupted":true}\n';
  writeFileSync(path.join(run, 'previous.json'), original);
  writeFileSync(path.join(run, 'feed.json'), feed);
  writeFileSync(path.join(state, 'publish-pending.json'), JSON.stringify({ game: gameDir, run, liveFile: live, had_previous: true }));
  writeFileSync(live, feed);
  const replacementDeploy = path.join(path.dirname(args.deploy), 'replacement-deploy');
  mkdirSync(path.join(replacementDeploy, 'data'), { recursive: true });
  writeFileSync(path.join(replacementDeploy, 'data', 'board.json'), JSON.stringify(board));
  assert.equal((await runOvernight({
    ...args, deploy: replacementDeploy, clock: () => now + 9 * 3600000,
  })).status, 'outside-overnight-window');
  assert.equal(readFileSync(live, 'utf8'), original);
  assert.deepEqual(seen, []);
});
