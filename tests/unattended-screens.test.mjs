// Both public screens must stay readable when a feed hangs, drops out or carries markup. All data here is made up.
import test, { after, before } from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { launchLocalBrowser } from '../scripts/browser.mjs';

const ROOT = fileURLToPath(new URL('../', import.meta.url));
const NOW = '2026-12-22T20:30:00-04:00';
const HOUR = 3600_000;
const X = '<b class="hostile">x</b>';

/** One of everything the arena screen shows. `mark` is added to each displayed value. */
function arenaFeeds(mark = '') {
  const n = value => (mark ? `${value}${mark}` : value);
  const leader = (id, name, team) => ({ player_id: n(id), name: n(name), team, goals: n(9), assists: n(8), points: n(17) });
  const team = (name, slug, division, pts) => ({ team: n(name), slug, division, gp: n(20), w: n(10), l: n(8), otl: n(2), pts: n(pts), gf: n(50), ga: n(40), diff: n(10) });
  const special = [{ code: 'AMH', pp_pct: n(25), pk_pct: n(85) }];
  const player = (id, name, position) => ({ player_id: `mhl-${id}`, name: n(name), number: n(9), position, headshot_url: n('https://img.test/a.jpg'),
    stats: { games_played: n(20), goals: n(9), assists: n(8), points: n(17), wins: n(10), losses: n(8), save_percentage: n(0.91), goals_against_average: n(2.5) } });
  const goal = { period: n('1'), team: n('ramblers'), scorer: { name: n('Alex Testa') } };
  return {
    'teams.json': { teams: [{ name: n('Testville Testers'), slug: 'testville-testers', team_code: 'TST' }] },
    'games/amherst-ramblers.json': { games: [
      { game_id: '2', date: '2026-12-19', home_game: true, venue: n('Amherst Stadium'), opponent: { team_name: n('Testville Testers'), team_code: n('TST') },
        result: { won: true, ramblers_score: n(4), opponent_score: n(1) }, scoring: [goal], three_stars: [1, 2, 3].map(i => ({ name: n(`Star ${i}`), stat_line: n('1G') })) },
      { game_id: '3', date: '2026-12-31', home_game: true, opponent: { team_name: n('Testville Testers'), team_code: n('TST') } },
    ] },
    'rosters/amherst-ramblers.json': { players: [player(9001, 'Alex Testa', 'C'), player(9004, 'Robin Sampleton', 'G')] },
    'standings_mhl.json': { rows: [team('Amherst Ramblers', 'amherst-ramblers', 'Eastlink South', 28), team('Testville Testers', 'testville-testers', 'Eastlink North', 30)] },
    'games.json': { events: [{ game_id: '1', season_id: '46', start: '2026-12-31T19:00:00-04:00', location: n('Amherst Stadium'),
      home_slug: 'amherst-ramblers', away_slug: 'testville-testers', home_team: n('Amherst Ramblers'), away_team: n('Testville Testers') }] },
    'league_stats.json': {
      leaders: { points: [leader('1', 'Pat Fixter', n('TST')), leader('9001', 'Alex Testa', 'AMH')] },
      goalies: { sv_pct: [{ name: n('Robin Sampleton'), team: n('TST'), sv_pct: n(0.91) }] },
      streaks: { goals: [{ player_id: '1', name: n('Alex Testa'), team: 'AMH', active: true, streak_length: n(5) }],
        points: [{ player_id: '2', name: n('Sam Mockford'), team: 'AMH', active: true, streak_length: n(6) }] },
      special_teams: { powerplay: special, penaltykill: special },
    },
  };
}
const minorFeed = (mark = '') => ({ generated_at: '2026-12-22T14:30:00Z', games: [
  { home_team: `Testville U13${mark}`, away_team: `Mockton U13${mark}`, league: `U13 A${mark}`, location: `Amherst Stadium${mark}`, start: '2026-12-23T21:30:00-04:00', end: '2026-12-23T22:30:00-04:00' },
] });

let browser;
before(async () => { browser = await launchLocalBrowser({ headless: true }); });
after(() => browser?.close());

/** Open a screen. `net.mode` can change while it runs: 'ok', 'offline', 'hung' or 'null' (an empty answer). */
async function openScreen(t, file, feeds, { mode = 'ok', storage } = {}) {
  const net = { mode };
  const context = await browser.newContext({ viewport: { width: 1920, height: 1080 }, timezoneId: 'America/Halifax', storageState: storage });
  t.after(() => context.close());
  const page = await context.newPage();
  const errors = [];
  page.on('pageerror', error => errors.push(String(error)));
  page.on('console', message => { if (/\[render\]/.test(message.text())) errors.push(message.text()); });
  await page.clock.install({ time: new Date(NOW) });
  await page.route('**/*', route => {
    const url = new URL(route.request().url());
    const name = url.pathname.replace('/ThomasMcCrossin/amherst-display/main', '').replace('/amherst-display', '').slice(1);
    if (url.hostname === 'board.test' && ['index.html', 'display.js', 'ccmha.html'].includes(name)) return route.fulfill({ path: path.join(ROOT, name) });
    if (!feeds[name]) return route.fulfill({ status: 404, body: '' });
    if (net.mode === 'hung') return; // never answers
    if (net.mode === 'offline') return route.abort('internetdisconnected');
    return route.fulfill({ json: net.mode === 'null' ? null : feeds[name], headers: { 'access-control-allow-origin': '*' } });
  });
  await page.goto(`http://board.test/${file}`);
  return { page, net, context, errors };
}
const shows = (page, selector, pattern) => page.locator(selector).filter({ hasText: pattern }).first().waitFor({ timeout: 5000 });

test('arena screen: a hung feed times out and leaves the last good board, dated', async t => {
  const { page, net, errors } = await openScreen(t, 'index.html', arenaFeeds());
  await shows(page, '#statusText', /^Next vs Testers • Dec 31$/);
  net.mode = 'hung';
  await page.clock.runFor(5 * 60_000 + 16_000);
  await shows(page, '#statusText', /^Next vs Testers • Dec 31 • as of Dec 22, 8:3\d PM$/);
  assert.match(await page.locator('#nextHero').innerText(), /Testers/);
  net.mode = 'null';
  await page.clock.runFor(5 * 60_000);
  await shows(page, '#statusText', /as of Dec 22, 8:3\d PM$/);
  net.mode = 'ok';
  await page.clock.runFor(5 * 60_000);
  await shows(page, '#statusText', /^Next vs Testers • Dec 31$/);
  assert.deepEqual(errors, []);
});

test('arena screen: a restart while offline shows a two-day-old copy and says how old it is', async t => {
  const first = await openScreen(t, 'index.html', arenaFeeds());
  await shows(first.page, '#statusText', /^Next vs/);
  const storage = await first.context.storageState();
  for (const origin of storage.origins) for (const item of origin.localStorage) {
    const saved = JSON.parse(item.value);
    item.value = JSON.stringify({ ...saved, ts: saved.ts - 48 * HOUR });
  }
  const { page, errors } = await openScreen(t, 'index.html', arenaFeeds(), { mode: 'offline', storage });
  await shows(page, '#statusText', /^Next vs Testers • Dec 31 • as of Dec 20, 8:30 PM$/);
  assert.match(await page.locator('#nextHero').innerText(), /Testers/);
  assert.deepEqual(errors, []);
});

test('arena screen: with nothing saved it says so', async t => {
  const { page, errors } = await openScreen(t, 'index.html', arenaFeeds(), { mode: 'offline' });
  await shows(page, '#statusText', /^Data unavailable/);
  assert.deepEqual(errors, []);
});

test('arena screen: markup in any feed value is shown as text', async t => {
  const { page, errors } = await openScreen(t, 'index.html', arenaFeeds(X));
  await shows(page, '#statusText', /Next vs/);
  assert.equal(await page.locator('.hostile').count(), 0);
  const text = await page.locator('#tickerTrack').innerText();
  for (const label of ['Ramblers', 'Next Game', 'Last Game', 'MHL Points Leader', 'Hot Streak', 'Point Streak', 'Power Play', 'Penalty Kill', 'Eastlink South Leader']) {
    assert.match(text, new RegExp(`${label}[^\\n]*(\\n[^\\n]*)?<b class="hostile">`), label);
  }
  assert.deepEqual(errors, []);
});

test('minor hockey screen: a late game sits on its Halifax day and the schedule is dated', async t => {
  const { page, errors } = await openScreen(t, 'ccmha.html', { 'ccmha_games.json': minorFeed() });
  await shows(page, '.day-header', /December 23 - Tomorrow$/);
  await shows(page, '#status', /^Schedule as of .*Dec.* 22, 10:30/);
  assert.deepEqual(errors, []);
});

test('minor hockey screen: hung and offline requests keep the saved games on screen', async t => {
  const feeds = { 'ccmha_games.json': minorFeed() };
  const { page, net, context, errors } = await openScreen(t, 'ccmha.html', feeds);
  await shows(page, '.game-teams', /Testville U13 vs Mockton U13/);
  net.mode = 'hung';
  await page.clock.runFor(10 * 60_000 + 16_000);
  await shows(page, '#status', /^Saved copy, as of/);
  await shows(page, '.game-teams', /Testville U13 vs Mockton U13/);
  const restarted = await openScreen(t, 'ccmha.html', feeds, { mode: 'offline', storage: await context.storageState() });
  await shows(restarted.page, '#status', /^Saved copy, as of/);
  await shows(restarted.page, '.game-teams', /Testville U13 vs Mockton U13/);
  assert.deepEqual([...errors, ...restarted.errors], []);
});

test('minor hockey screen: an old empty feed does not claim the week is empty', async t => {
  const fresh = await openScreen(t, 'ccmha.html', { 'ccmha_games.json': { ...minorFeed(), games: [] } });
  await shows(fresh.page, '.empty-state', /^No games at Amherst Stadium in the next 7 days$/);
  const old = await openScreen(t, 'ccmha.html', { 'ccmha_games.json': { generated_at: '2026-12-15T14:30:00Z', games: [] } });
  await shows(old.page, '.empty-state', /^Schedule not available right now$/);
});

test('minor hockey screen: markup in any feed value is shown as text', async t => {
  const { page, errors } = await openScreen(t, 'ccmha.html', { 'ccmha_games.json': minorFeed(X) });
  await shows(page, '.game-teams', /<b class="hostile">/);
  assert.equal(await page.locator('.hostile').count(), 0);
  assert.deepEqual(errors, []);
});
