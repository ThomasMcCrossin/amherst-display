// The Game TV final card must list every goal of the game, inside its box, at 1920x1080.
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import http from 'node:http';
import path from 'node:path';
import test, { after, before } from 'node:test';
import { chromium } from 'playwright';

const ROOT = path.resolve(new URL('..', import.meta.url).pathname);
const HYBRID = path.join(ROOT, 'bakeoff', 'designs', 'hybrid');
const SHOTS = process.env.FINAL_CARD_SHOTS; // optional directory for screenshots
const TYPES = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml' };

// Repo fonts stand in for the page's web fonts, never narrower than the real ones: Semi Condensed is wider than Condensed,
// and is enlarged to stand in for regular-width Barlow.
const face = async (family, file, weight, size = 100) =>
  `@font-face{font-family:"${family}";font-weight:${weight};size-adjust:${size}%;src:url(data:font/ttf;base64,${(await fs.readFile(path.join(ROOT, 'assets', 'fonts', file))).toString('base64')})}`;

let server, browser, base, fontCss, board;
before(async () => {
  fontCss = await face('Barlow Condensed', 'BarlowSemiCondensed-SemiBold.ttf', '600 800') + await face('Barlow', 'BarlowSemiCondensed-SemiBold.ttf', '500 700', 112);
  server = http.createServer(async (req, res) => {
    const { pathname } = new URL(req.url, 'http://x');
    if (pathname === '/data/board.json') return res.end(JSON.stringify(board));
    const file = path.join(HYBRID, path.basename(pathname));
    try {
      const body = await fs.readFile(file);
      res.setHeader('content-type', TYPES[path.extname(file)] ?? 'application/octet-stream');
      res.end(body);
    } catch { res.statusCode = 404; res.end(); }
  });
  await new Promise(r => server.listen(0, '127.0.0.1', r));
  base = `http://127.0.0.1:${server.address().port}`;
  browser = await chromium.launch({ executablePath: process.env.BOARD_BROWSER || undefined });
});
after(async () => { await browser?.close(); await new Promise(r => server.close(r)); });

const amh = (period, time, scorer, assists = [], pp = false) => ({ mine: true, team: 'AMH', period, time, scorer, scorer_id: 3867, assists, pp });
const yar = (...a) => ({ ...amh(...a), mine: false, team: 'YAR' });
const STARS = [
  { star: 1, name: 'Brock Lyons', team: 'AMH', id: 3867, line: '3G 1A' },
  { star: 2, name: 'Pierre Olivier-Courtoure', team: 'YAR', id: 3802, line: '2G 0A' },
  { star: 3, name: 'Coen Miller', team: 'AMH', id: 2794, line: '1G 3A' },
];

// 2026-12-18, Amherst 7, Yarmouth 6 in overtime.
const DEC_18 = [
  yar('1st', '5:15', 'Reed Chafe', ['Nathan Morgan', 'Owen O’Donnell'], true),
  amh('1st', '7:05', 'Zach Wheeler', ['Elliot Wright', 'Coen Miller']),
  amh('1st', '7:17', 'Zach Wheeler', ['Brock Lyons']),
  yar('1st', '13:09', 'Maxime Bonin', [], true),
  yar('1st', '18:11', 'Brett Yuzik', ['Nathan Morgan'], true),
  amh('2nd', '8:10', 'Ty Peddigrew', ['Coen Miller', 'Jax Ginnish'], true),
  amh('2nd', '11:00', 'Coen Miller', ['Jax Ginnish'], true),
  yar('2nd', '11:17', 'Brett Yuzik'),
  yar('3rd', '2:25', 'Owen O’Donnell', ['Reed Chafe', 'Nathan Morgan'], true),
  yar('3rd', '13:24', 'Malcolm MacDonald', ['Riley Creelman', 'Brody Dawson']),
  amh('3rd', '13:44', 'Brock Lyons', ['Cohen McNeil', 'Max Sheppard']),
  amh('3rd', '16:26', 'Brock Lyons', ['Elliott Duval']),
  amh('1st OT', '2:21', 'Brock Lyons', ['Coen Miller', 'Owen Dyke'], true),
];
// Longest names in the league feed, every one on the power play.
const LONG = ['Pierre Olivier-Courtoure', 'François-Xavier Mercier', 'Charles-Olivier Giguère', 'Sebastian Erkenbolling', 'Julien Avignon-Bourque'];
const many = (mine, theirs) => Array.from({ length: mine + theirs }, (_, i) =>
  (i < mine ? amh : yar)(['1st', '2nd', '3rd'][Math.floor(i * 3 / (mine + theirs))], `1${i % 10}:${10 + i}`, LONG[i % 5], [LONG[(i + 1) % 5], LONG[(i + 2) % 5]], true));

async function finalCard(name, { goals, score, ot_so = null, result = 'W' }) {
  const opp = { id: 5, name: 'Yarmouth Mariners', abbr: 'YAR', division: 'Eastlink South' };
  const game = { id: 5171, date: '2026-12-18', start_iso: '2026-12-18T19:00:00-04:00', home: true, final: true, venue: 'Amherst Stadium', attendance: 535,
    opp, score: { for: score[0], against: score[1] }, result, ot_so, goals, scorers: goals.filter(g => g.mine), three_stars: STARS };
  board = { generated_at: '2026-12-18T22:00:00-04:00', team: { id: 1, abbr: 'AMH', name: 'Amherst Ramblers', division: 'Eastlink South' },
    team_stats: {}, recent: [game], season_results: [game], upcoming: [] };
  const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } });
  try {
    await page.route('https://**/*', r => r.request().url().startsWith('https://fonts.googleapis.com/') ? r.fulfill({ contentType: 'text/css', body: fontCss }) : r.abort());
    await page.goto(`${base}/designs/hybrid/index.html?now=2026-12-18T22:30:00-04:00`);
    await page.waitForSelector('.panel.active .goals');
    await page.evaluate(() => document.fonts.ready);
    await page.waitForTimeout(1500); // entrance animation
    if (SHOTS) await page.screenshot({ path: path.join(SHOTS, `${name}.png`) });
    return await page.evaluate(() => {
      const box = document.querySelector('.panel.active .goals'), b = box.getBoundingClientRect(), stage = document.getElementById('stage').getBoundingClientRect();
      const rows = [...box.querySelectorAll('.g')], problems = [];
      if (b.bottom > stage.bottom || b.right > 1920) problems.push('goals box leaves the stage');
      for (const row of rows) {
        const r = row.getBoundingClientRect();
        if (r.top < b.top || r.bottom > b.bottom || r.left < b.left || r.right > b.right) problems.push(`row outside box: ${row.textContent}`);
      }
      for (const el of document.querySelectorAll('.panel.active .g > span, .panel.active .star .nm, .panel.active .star .ln')) {
        if (el.scrollWidth > el.clientWidth) problems.push(`clipped: ${el.textContent}`);
        if (el.textContent.includes('…') || getComputedStyle(el).textOverflow === 'ellipsis') problems.push(`ellipsis: ${el.textContent}`);
        if (parseFloat(getComputedStyle(el).fontSize) < 28) problems.push(`too small: ${el.textContent}`);
      }
      const lines = rows.map(r => r.getBoundingClientRect()).sort((x, y) => x.left - y.left || x.top - y.top);
      for (let i = 1; i < lines.length; i++) if (lines[i].left === lines[i - 1].left && lines[i].top < lines[i - 1].bottom - 0.5) problems.push(`rows ${i - 1} and ${i} overlap`);
      return { problems, text: document.querySelector('.panel.active').textContent,
        goals: rows.map(r => [...r.children].map(c => c.firstChild.textContent.trim()).join(' ')),
        lines: rows.map(r => r.textContent) };
    });
  } finally { await page.close(); }
}

test('Dec 18 card lists all 13 goals of the 7-6 overtime win', async () => {
  const card = await finalCard('dec18-7-6-ot', { goals: DEC_18, score: [7, 6], ot_so: 'OT' });
  assert.deepEqual(card.goals, [
    'YAR 1st 5:15 Reed Chafe', 'AMH 1st 7:05 Zach Wheeler', 'AMH 1st 7:17 Zach Wheeler', 'YAR 1st 13:09 Maxime Bonin', 'YAR 1st 18:11 Brett Yuzik',
    'AMH 2nd 8:10 Ty Peddigrew', 'AMH 2nd 11:00 Coen Miller', 'YAR 2nd 11:17 Brett Yuzik', 'YAR 3rd 2:25 Owen O’Donnell', 'YAR 3rd 13:24 Malcolm MacDonald',
    'AMH 3rd 13:44 Brock Lyons', 'AMH 3rd 16:26 Brock Lyons', 'AMH OT 2:21 Brock Lyons']);
  assert.deepEqual(card.problems, []);
  assert.doesNotMatch(card.text, /5171|3867/);
});

for (const [mine, theirs] of [[5, 1], [7, 0], [10, 0], [9, 6], [10, 10], [14, 8]]) {
  test(`${mine}-${theirs} game shows every goal with the longest league names`, async () => {
    const card = await finalCard(`long-${mine}-${theirs}`, { goals: many(mine, theirs), score: [mine, theirs] });
    assert.equal(card.goals.filter(g => g.startsWith('AMH')).length, mine);
    assert.equal(card.goals.filter(g => g.startsWith('YAR')).length, theirs);
    assert.deepEqual(card.problems, []);
  });
}

test('a low-scoring game keeps one line per goal with its assists', async () => {
  const card = await finalCard('low-3-2', { goals: DEC_18.slice(0, 5), score: [2, 3], result: 'L' });
  assert.equal(card.lines[1], 'AMH1st 7:05Zach WheelerElliot Wright, Coen Miller');
  assert.deepEqual(card.problems, []);
});

test('a shootout adds the decider the goal list leaves out, for the team that won it', async () => {
  const goals = DEC_18.slice(0, 12); // 6-6 after overtime
  const won = await finalCard('so-win', { goals, score: [7, 6], ot_so: 'SO' });
  assert.equal(won.goals.length, 13);
  assert.equal(won.goals.at(-1), 'AMH SO Shootout winner');
  assert.deepEqual(won.problems, []);
  const lost = await finalCard('so-loss', { goals, score: [6, 7], ot_so: 'SO', result: 'SOL' });
  assert.equal(lost.goals.at(-1), 'YAR SO Shootout winner');
  const scoreless = await finalCard('so-1-0', { goals: [], score: [1, 0], ot_so: 'SO' });
  assert.deepEqual(scoreless.goals, ['AMH SO Shootout winner']);
});

test('a later overtime period fits beside the scorer', async () => {
  const card = await finalCard('double-ot', { goals: [...DEC_18.slice(0, 12), amh('2nd OT', '16:16', 'Brock Lyons')], score: [7, 6], ot_so: 'OT' });
  assert.equal(card.goals.at(-1), 'AMH 2OT 16:16 Brock Lyons');
  assert.deepEqual(card.problems, []);
});
