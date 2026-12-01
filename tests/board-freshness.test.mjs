import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import test from 'node:test';
import { chromium } from 'playwright';
import { buildItems } from '../bakeoff/build_insights.mjs';
import { revision } from '../bakeoff/overnight/cards.mjs';
import { captureStories, expectedPages } from '../bakeoff/overnight/browser.mjs';

const generated_at = '2026-12-01T04:00:00Z';
const stats = { is_ramblers: true, team_id: 1, abbr: 'AMH', rank: 1, gp: 9, w: 7, l: 2, otl: 0, sol: 0, pts: 14, gf: 14 };
const player = {
  id: 37, name: 'Alex Fraser', pos: 'F', hometown: 'Amherst, NS', number: 19,
  gp: 9, g: 2, a: 0, pts: 2, career: { gp: 9, g: 2, a: 0, pts: 2 }, last5: [],
};
const games = Array.from({ length: 9 }, (_, i) => {
  const date = i === 0 ? '2026-11-01' : `2026-11-${20 + i}`;
  const goal = { mine: true, period: '1st', time: '1:00', scorer_id: i === 0 || i === 8 ? player.id : 99, scorer: player.name, assists: [] };
  const goals = i < 2 ? [{ ...goal, mine: false }, goal] : [goal];
  return {
    id: i + 1, date, start_iso: date + 'T19:00:00-04:00', home: true, opp: { abbr: 'PCC' },
    score: { for: i < 2 ? 2 : 1, against: i < 2 ? 1 : 0 }, result: 'W',
    ot_so: i < 2 ? 'SO' : null, goals, scorers: [goal], shots: { for: 25, against: 25 },
  };
}).reverse();

function board() {
  return {
    generated_at, team: { id: 1, abbr: 'AMH', division: 'Eastlink South' }, team_stats: {},
    standings: { divisions: [{ name: 'Eastlink South', rows: [stats] }] },
    skaters: [player], goalies: [], streaks: {}, league_leaders: { points: [] },
    recent: games.slice(0, 8), season_results: games, next_game: null,
  };
}

test('season-wide insights include games outside the recap window and retire old first-goal news', () => {
  const snapshot = board();
  const { items } = buildItems(snapshot);
  const overtime = items.find(x => x.id === 'extra-time-points');
  assert.equal(overtime.headline, "4 of the Ramblers' 14 points came in extra time");
  assert.match(overtime.detail, /^Two of nine games/);
  assert.equal(items.some(x => x.id === 'local-first-goal-37'), false);

  const { season_results, ...legacySnapshot } = snapshot;
  const legacyItems = buildItems(legacySnapshot).items;
  assert.equal(legacyItems.some(item => item.id === 'extra-time-points'), false);
  assert.equal(legacyItems.some(item => item.id === 'local-first-goal-37'), false);

  const freshFirst = structuredClone(snapshot);
  freshFirst.skaters[0].g = freshFirst.skaters[0].career.g = 1;
  freshFirst.season_results.at(-1).scorers = [];
  assert.match(buildItems(freshFirst).items.find(x => x.id === 'local-first-goal-37').detail, /on Nov 28/);
});

test('Game TV drops mismatched and expired stories and resumes its panel through refresh', async () => {
  const browser = await chromium.launch({ executablePath: process.env.BOARD_BROWSER || undefined });
  try {
    const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } });
    const snapshot = board();
    const story = (id, headline, valid_until) => ({ id, headline, kind: 'player', priority: 1, valid_until });
    let overnight = null;
    let insights = { generated_at, source_generated_at: '2026-11-30T04:00:00Z', items: [story('stale', 'Stale cached storyline')] };
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.route('https://**/*', route => route.abort());
    await page.route('http://board.test/**', async route => {
      const file = new URL(route.request().url()).pathname.split('/').at(-1);
      if (file === 'board.json') return route.fulfill({ json: snapshot });
      if (file === 'overnight-storylines.json') return route.fulfill({ json: overnight });
      if (file === 'insights.json') return route.fulfill({ json: insights });
      if (['index.html', 'app.js', 'style.css'].includes(file)) {
        const body = await fs.readFile(new URL('../bakeoff/designs/hybrid/' + file, import.meta.url));
        return route.fulfill({ body, contentType: { 'index.html': 'text/html', 'app.js': 'text/javascript', 'style.css': 'text/css' }[file] });
      }
      return route.abort();
    });
    await page.clock.install({ time: new Date(generated_at) });
    await page.goto('http://board.test/designs/hybrid/index.html');
    const ticker = page.locator('#tickRun');
    await ticker.getByText('Alex Fraser leads the Ramblers in scoring').first().waitFor({ state: 'attached' });
    assert.doesNotMatch(await ticker.textContent(), /Stale cached storyline/);

    await page.clock.runFor(59000);
    const before = await page.locator('.panel.active').getAttribute('data-key');
    snapshot.generated_at = '2026-12-01T04:01:00Z';
    insights = {
      generated_at: snapshot.generated_at, source_generated_at: snapshot.generated_at,
      items: [story('fresh', 'Current Ramblers storyline', '2026-12-01T04:01:20Z'), story('expired', 'Expired matchup', '2026-12-01T03:00:00Z')],
    };
    await page.clock.runFor(1100);
    await ticker.getByText('Current Ramblers storyline').first().waitFor({ state: 'attached' });
    assert.doesNotMatch(await ticker.textContent(), /Expired matchup/);
    assert.equal(await page.locator('.panel.active').getAttribute('data-key'), before);
    await page.clock.runFor(30000);
    assert.doesNotMatch(await ticker.textContent(), /Current Ramblers storyline/);
    assert.notEqual(await page.locator('.panel.active').getAttribute('data-key'), before);
    await page.clock.fastForward(31 * 60000);
    await ticker.getByText('Alex Fraser leads the Ramblers in scoring').first().waitFor({ state: 'detached' });
    assert.doesNotMatch(await ticker.textContent(), /Current Ramblers storyline/);

    const later = await page.evaluate(() => Date.now());
    snapshot.generated_at = new Date(later).toISOString();
    snapshot.season_results[0].final = true;
    const items = [
      'Fraser shone against Pictou County', 'Amherst found its scoring touch', 'Ramblers built early pressure',
      'Amherst closed out a home win',
    ].map((headline, index) => ({
      ...story('curated-' + index, headline, new Date(later + 210000).toISOString()),
      detail: 'Alex Fraser scored in the opening period.', stat: { value: '1', label: 'goal in the first' },
    }));
    overnight = { game_id: snapshot.season_results[0].id, revision: revision(snapshot), generated_at: snapshot.generated_at,
      source_generated_at: '2026-12-01T04:00:00Z',
      items: [...items, story('undated', 'Undated card must stay off the board')] };
    await page.reload();
    await ticker.getByText('Fraser shone against Pictou County').first().waitFor({ state: 'attached' });
    await page.clock.runFor(14_000);
    await page.waitForFunction(() => {
      const cards = [...document.querySelectorAll('.panel.active[data-key="stories"] .ic')];
      return cards.length === 3 && cards.every(card => getComputedStyle(card).opacity === '1');
    });
    const sample = await page.evaluate(captureStories);
    assert.doesNotMatch(await ticker.textContent(), /Undated card/);
    assert.deepEqual(sample, { revision: overnight.generated_at, problems: [], cards: expectedPages(items)[0] });
    await page.locator('.panel.active .dt').first().evaluate(el => { el.style.lineHeight = 'normal'; el.textContent = 'Long detail '.repeat(80); });
    assert.match((await page.evaluate(captureStories)).problems.join(' '), /Clipped or empty dt/);
    await page.clock.runFor(13_000);
    await page.waitForFunction(() => {
      const card = document.querySelector('.panel.active[data-key="stories"] .ic');
      return card?.querySelector('.hl')?.textContent === 'Amherst closed out a home win' &&
        [...card.parentNode.children].every(item => getComputedStyle(item).opacity === '1');
    });
    assert.deepEqual((await page.evaluate(captureStories)).cards, expectedPages(items)[1]);
    snapshot.season_results[0].score.for++;
    snapshot.generated_at = new Date(later + 60_000).toISOString();
    await page.clock.runFor(50_000);
    await ticker.getByText('Fraser shone against Pictou County').first().waitFor({ state: 'detached' });
    assert.deepEqual(errors, []);
  } finally {
    await browser.close();
  }
});
