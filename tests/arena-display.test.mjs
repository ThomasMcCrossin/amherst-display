// The public arena screen, rendered at its fixed 1920x1080 size with made-up games.
import test, { after, before } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { launchLocalBrowser } from '../scripts/browser.mjs';

const ROOT = fileURLToPath(new URL('../', import.meta.url));
const START = '2026-12-31T19:00:00-04:00';
const FEEDS = {
  'teams.json': { teams: [] },
  'games.json': { events: [{ game_id: '1', season_id: '46', start: START, location: 'Amherst Stadium', home_slug: 'amherst-ramblers',
    away_slug: 'testville-testers', home_team: 'Amherst Ramblers', away_team: 'Testville Testers' }] },
  'games/amherst-ramblers.json': { games: [{ game_id: '2', date: '2026-12-19', home_game: true, opponent: { team_name: 'Testville Testers', team_code: 'TST' },
    result: { won: true, ramblers_score: 4, opponent_score: 1 } }] },
  'standings_mhl.json': { rows: [{ team: 'Amherst Ramblers', slug: 'amherst-ramblers', division: 'Eastlink South', pts: 28 }] },
};

let browser;
before(async () => { browser = await launchLocalBrowser({ headless: true }); });
after(() => browser?.close());

/** Open the board at a moment in time. The screen's own clock is set to UTC to prove Halifax dates are used. */
async function openBoard(t, at, { query = '', timezoneId = 'UTC' } = {}) {
  const context = await browser.newContext({ viewport: { width: 1920, height: 1080 }, timezoneId });
  t.after(() => context.close());
  const page = await context.newPage();
  await page.clock.install({ time: new Date(at) });
  await page.route('**/*', route => {
    const url = new URL(route.request().url());
    const name = url.pathname.replace('/ThomasMcCrossin/amherst-display/main', '').slice(1);
    if (url.hostname === 'raw.githubusercontent.com') return route.fulfill({ json: FEEDS[name] ?? {} });
    if (url.hostname === 'board.test' && ['index.html', 'display.js'].includes(name)) return route.fulfill({ path: path.join(ROOT, name) });
    return route.fulfill({ status: 404, body: '' });
  });
  await page.goto(`http://board.test/index.html${query}`);
  await page.locator('#nextHero .countdown').waitFor();
  return page;
}
const words = async (page, selector) => (await page.locator(selector).innerText()).replace(/\s+/g, ' ').toLowerCase();

for (const [when, at, status, countdown] of [
  ['three hours before', '2026-12-31T16:00:00-04:00', 'game day! vs testers • 7:00 pm', 'today game day'],
  ['just after midnight on game day', '2026-12-31T00:05:00-04:00', 'game day! vs testers • 7:00 pm', 'today game day'],
  ['late the evening before', '2026-12-30T23:30:00-04:00', 'tomorrow vs testers • 7:00 pm', 'tomorrow puck drop 7:00 pm'],
  ['early the day before', '2026-12-30T08:00:00-04:00', 'tomorrow vs testers • 7:00 pm', 'tomorrow puck drop 7:00 pm'],
  ['late evening two days before', '2026-12-29T22:00:00-04:00', 'next vs testers • dec 31', '2 days until puck drop'],
  ['nine days before', '2026-12-22T20:30:00-04:00', 'next vs testers • dec 31', 'dec 31 puck drop 7:00 pm'],
]) {
  test(`${when}: the board counts Halifax calendar days`, async t => {
    const page = await openBoard(t, at);
    assert.equal(await words(page, '#statusText'), status);
    assert.equal(await words(page, '#nextHero .countdown'), countdown);
  });
}

test('the live panel stays off the screen until a feed is set', async t => {
  const plain = await openBoard(t, '2026-12-22T20:30:00-04:00');
  assert.equal(await plain.locator('#liveGame').isVisible(), false);
  assert.doesNotMatch(await plain.locator('body').innerText(), /not configured/i);
  const live = await openBoard(t, '2026-12-22T20:30:00-04:00', { query: '?liveFeedUrl=%2Flive.json' });
  await live.getByText('Live feed unavailable').waitFor();
});

test('the division and points block fits inside the header', async t => {
  const page = await openBoard(t, '2026-12-22T20:30:00-04:00');
  const box = selector => page.locator(selector).boundingBox();
  const [bar, block, clock] = await Promise.all(['.topbar', '.mini', '#clock'].map(box));
  assert.ok(block.y >= bar.y + 12 && block.y + block.height <= bar.y + bar.height - 12, JSON.stringify({ bar, block }));
  assert.ok(block.x > clock.x + clock.width && block.x + block.width <= 1920);
  assert.equal(await words(page, '.mini'), 'division #1 south points 28 pts');
});

test('a result keeps its own date in any screen time zone', async t => {
  for (const timezoneId of ['America/Halifax', 'UTC', 'Asia/Tokyo']) {
    const page = await openBoard(t, '2026-12-22T20:30:00-04:00', { timezoneId });
    assert.match(await words(page, '#lastFive'), /testers dec 19 • h/, timezoneId);
    assert.equal(await words(page, '#clock'), '8:30 pm', timezoneId);
  }
});
