import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { chromium } from 'playwright';

const REPO_ROOT = path.resolve(new URL('..', import.meta.url).pathname);

async function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address();
      srv.close(() => resolve(port));
    });
  });
}

async function startServePy(rootDir) {
  let lastError;
  for (let attempt = 0; attempt < 3; attempt++) {
    const port = await freePort();
    const proc = spawn('python3', [path.join(REPO_ROOT, 'bakeoff', 'serve.py'), String(port), '127.0.0.1', rootDir], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const baseUrl = `http://127.0.0.1:${port}`;
    const deadline = Date.now() + 5000;
    let exitedEarly = false;
    while (Date.now() < deadline) {
      if (proc.exitCode !== null) {
        lastError = new Error(`serve.py exited early with code ${proc.exitCode}`);
        exitedEarly = true;
        break;
      }
      try {
        const res = await fetch(`${baseUrl}/designs/hybrid/index.html`);
        if (res.ok) return { proc, baseUrl };
      } catch {}
      await new Promise(r => setTimeout(r, 50));
    }
    if (!exitedEarly) {
      proc.kill('SIGTERM');
      lastError = new Error('serve.py did not become ready in time');
    }
  }
  throw lastError;
}

function makeMidSeasonFixture(generatedAt) {
  const standingsRows = [
    { is_ramblers: false, team_id: 6, team: 'Valley Wildcats', abbr: 'VAL', rank: 1, gp: 32, w: 22, l: 9, otl: 0, sol: 1, pts: 45, gf: 132, ga: 84, streak: '1-0-0-0' },
    { is_ramblers: false, team_id: 2, team: 'Truro Bearcats', abbr: 'TRU', rank: 2, gp: 30, w: 20, l: 7, otl: 2, sol: 1, pts: 43, gf: 118, ga: 78, streak: '4-0-0-0' },
    { is_ramblers: false, team_id: 3, team: 'Summerside Western Capitals', abbr: 'SWC', rank: 3, gp: 33, w: 20, l: 11, otl: 1, sol: 1, pts: 42, gf: 121, ga: 91, streak: '2-0-0-0' },
    { is_ramblers: true, team_id: 1, team: 'Amherst Ramblers', abbr: 'AMH', rank: 4, gp: 31, w: 12, l: 14, otl: 3, sol: 2, pts: 29, gf: 107, ga: 131, pct: 0.468, pp_pct: 19.6, pk_pct: 74.4, streak: '0-1-1-0' },
    { is_ramblers: false, team_id: 4, team: 'Pictou County Weeks Crushers', abbr: 'PCC', rank: 5, gp: 29, w: 12, l: 13, otl: 3, sol: 1, pts: 28, gf: 92, ga: 99, streak: '0-2-0-0' },
    { is_ramblers: false, team_id: 5, team: 'Yarmouth Mariners', abbr: 'YAR', rank: 6, gp: 35, w: 10, l: 21, otl: 2, sol: 2, pts: 24, gf: 102, ga: 150, pct: 0.343, pp_pct: 19.0, pk_pct: 68.9, streak: '1-0-2-1' },
  ];

  // 31 synthetic completed games (newest first), including OT and SO results in the last 5.
  const recentDefs = [
    { id: 5179, date: '2026-12-31', home: true, opp: { id: 3, name: 'Summerside Western Capitals', abbr: 'SWC' }, score: { for: 4, against: 5 }, result: 'OTL', ot_so: 'OT' },
    { id: 5176, date: '2026-12-19', home: false, opp: { id: 6, name: 'Valley Wildcats', abbr: 'VAL' }, score: { for: 3, against: 7 }, result: 'L', ot_so: null },
    { id: 5171, date: '2026-12-18', home: true, opp: { id: 5, name: 'Yarmouth Mariners', abbr: 'YAR' }, score: { for: 7, against: 6 }, result: 'W', ot_so: 'OT' },
    { id: 5167, date: '2026-12-15', home: false, opp: { id: 3, name: 'Summerside Western Capitals', abbr: 'SWC' }, score: { for: 3, against: 4 }, result: 'SOL', ot_so: 'SO' },
    { id: 5163, date: '2026-12-12', home: false, opp: { id: 2, name: 'Truro Bearcats', abbr: 'TRU' }, score: { for: 5, against: 2 }, result: 'W', ot_so: null },
  ];
  const seasonResults = recentDefs.map(g => ({
    ...g,
    start_iso: `${g.date}T19:00:00-04:00`,
    final: true,
    venue: g.home ? 'Amherst Stadium' : `${g.opp.name} Arena`,
    goals: [{ mine: true, team: 'AMH', period: '1st', time: '08:21', scorer: 'Coen Miller', assists: ['Zach Wheeler'] }],
    three_stars: [],
  }));
  for (let i = 5; i < 31; i++) {
    const day = 1 + (i % 28);
    const month = i < 16 ? '11' : '10';
    const date = `2026-${month}-${String(day).padStart(2, '0')}`;
    seasonResults.push({
      id: 5160 - i,
      date,
      start_iso: `${date}T19:00:00-04:00`,
      home: i % 2 === 0,
      final: true,
      venue: i % 2 === 0 ? 'Amherst Stadium' : 'Road Arena',
      opp: { id: 4, name: 'Pictou County Weeks Crushers', abbr: 'PCC' },
      score: { for: i % 3 === 0 ? 4 : 2, against: 3 },
      result: i % 3 === 0 ? 'W' : 'L',
      ot_so: null,
      goals: [],
      three_stars: [],
    });
  }

  const upcoming = [
    { id: 5185, start_iso: '2027-01-02T19:00:00-04:00', home: true, venue: 'Amherst Stadium', opp: { id: 5, name: 'Yarmouth Mariners', abbr: 'YAR', division: 'Eastlink South' } },
    { id: 5192, start_iso: '2027-01-08T19:00:00-04:00', home: false, venue: 'Rath Eastlink Community Centre', opp: { id: 2, name: 'Truro Bearcats', abbr: 'TRU', division: 'Eastlink South' } },
    { id: 5198, start_iso: '2027-01-10T19:00:00-04:00', home: true, venue: 'Amherst Stadium', opp: { id: 4, name: 'Pictou County Weeks Crushers', abbr: 'PCC', division: 'Eastlink South' } },
    { id: 5204, start_iso: '2027-01-15T19:00:00-04:00', home: false, venue: 'Credit Union Place', opp: { id: 3, name: 'Summerside Western Capitals', abbr: 'SWC', division: 'Eastlink South' } },
    { id: 5210, start_iso: '2027-01-17T19:00:00-04:00', home: true, venue: 'Amherst Stadium', opp: { id: 6, name: 'Valley Wildcats', abbr: 'VAL', division: 'Eastlink South' } },
  ];

  const skaters = [
    {
      id: 2794, name: 'Coen Miller', pos: 'LW', number: 16, gp: 31, g: 21, a: 22, pts: 43,
      last5: [
        { date: '2026-12-31', g: 2, a: 1, pts: 3 },
        { date: '2026-12-19', g: 1, a: 1, pts: 2 },
        { date: '2026-12-18', g: 2, a: 1, pts: 3 },
        { date: '2026-12-15', g: 0, a: 1, pts: 1 },
        { date: '2026-12-12', g: 0, a: 0, pts: 0 },
      ],
    },
    {
      id: 3756, name: 'Zach Wheeler', pos: 'C', number: 19, gp: 30, g: 14, a: 20, pts: 34,
      last5: [
        { date: '2026-12-31', g: 0, a: 2, pts: 2 },
        { date: '2026-12-19', g: 1, a: 0, pts: 1 },
        { date: '2026-12-18', g: 0, a: 1, pts: 1 },
        { date: '2026-12-15', g: 1, a: 0, pts: 1 },
        { date: '2026-12-12', g: 0, a: 0, pts: 0 },
      ],
    },
    {
      id: 3867, name: 'Brock Lyons', pos: 'LW', number: 9, gp: 30, g: 16, a: 13, pts: 29,
      last5: [
        { date: '2026-12-31', g: 1, a: 2, pts: 3 },
        { date: '2026-12-19', g: 1, a: 1, pts: 2 },
        { date: '2026-12-18', g: 2, a: 2, pts: 4 },
        { date: '2026-12-15', g: 0, a: 2, pts: 2 },
        { date: '2026-12-12', g: 0, a: 0, pts: 0 },
      ],
    },
    {
      id: 3800, name: 'Elliot Wright', pos: 'C', number: 13, gp: 31, g: 14, a: 13, pts: 27,
      last5: [{ date: '2026-12-31', g: 0, a: 0, pts: 0 }],
    },
    {
      id: 3903, name: 'Jax Ginnish', pos: 'F', number: 22, gp: 28, g: 5, a: 8, pts: 13,
      last5: [
        { date: '2026-12-31', g: 1, a: 1, pts: 2 },
        { date: '2026-12-19', g: 0, a: 1, pts: 1 },
        { date: '2026-12-18', g: 0, a: 2, pts: 2 },
        { date: '2026-12-15', g: 0, a: 0, pts: 0 },
      ],
    },
  ];

  const board = {
    generated_at: generatedAt,
    season: '2026-27',
    team: { id: 1, abbr: 'AMH', name: 'Amherst Ramblers', division: 'Eastlink South' },
    team_stats: {
      record: '12-14-3-2', pts: 29, pct: 0.468, division_rank: 4,
      gf_pg: 3.45, ga_pg: 4.23, pp_pct: 19.6, pk_pct: 74.4,
      league_ranks: { of_teams: 12, gf: 5, ga: 10, pp_pct: 8, pk_pct: 9 },
    },
    standings: { divisions: [{ name: 'Eastlink South', rows: standingsRows }] },
    skaters,
    goalies: [
      { id: 3766, name: 'Brandon Lavoie', gp: 23, sv_pct: 0.907, gaa: 3.64, w: 8, l: 11, otl: 1, sol: 2 },
      { id: 3187, name: 'Hudson Bradley', gp: 10, sv_pct: 0.888, gaa: 4.55, w: 4, l: 2, otl: 2, sol: 0 },
    ],
    streaks: {
      ramblers: [
        { id: 2794, name: 'Coen Miller', kind: 'points', games: 9, g: 7, a: 11, pts: 18, active: false },
      ],
    },
    milestones_near: [
      { id: 4025, name: 'Jonathan Lau', stat: 'career MHL games', current: 24, milestone: 25, needs: 1 },
      { id: 3192, name: 'Ben Manos', stat: 'career MHL points', current: 24, milestone: 25, needs: 1 },
      { id: 4138, name: 'Max Sheppard', stat: 'career MHL games', current: 24, milestone: 25, needs: 1 },
      { id: 2794, name: 'Coen Miller', stat: 'career MHL games', current: 98, milestone: 100, needs: 2 },
    ],
    league_leaders: {
      ramblers_ranks: { points: [{ id: 2794, rank: 6 }] },
      goalies: { sv_pct: [{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }, { id: 3766 }] },
    },
    league_scores: [
      {
        start_iso: '2027-01-02T19:00:00-04:00',
        status: 'scheduled',
        away: { abbr: 'YAR', name: 'Yarmouth Mariners', is_ramblers: false },
        home: { abbr: 'AMH', name: 'Amherst Ramblers', is_ramblers: true },
      },
      {
        start_iso: '2027-01-02T19:00:00-04:00',
        status: 'scheduled',
        away: { abbr: 'PCC', name: 'Pictou County Weeks Crushers', is_ramblers: false },
        home: { abbr: 'TRU', name: 'Truro Bearcats', is_ramblers: false },
      },
      {
        start_iso: '2027-01-03T19:00:00-04:00',
        status: 'final',
        away: { abbr: 'VAL', name: 'Valley Wildcats', goals: 4, is_ramblers: false },
        home: { abbr: 'SWC', name: 'Summerside Western Capitals', goals: 2, is_ramblers: false },
      },
    ],
    recent: seasonResults.slice(0, 8),
    season_results: seasonResults,
    upcoming,
    next_game: {
      ...upcoming[0],
      opponent: { record: { overall: '10-21-2-2' }, standings: standingsRows[5] },
      opponent_form: {
        last5: [
          { result: 'OTL' },
          { result: 'SOL' },
          { result: 'L' },
          { result: 'W' },
          { result: 'L' },
        ],
      },
      h2h_this_season: [
        { id: 5064, date: '2026-10-18', home: false, score: { for: 0, against: 4 }, result: 'L', ot_so: null },
        { id: 5104, date: '2026-11-11', home: true, score: { for: 5, against: 6 }, result: 'SOL', ot_so: 'SO' },
        { id: 5146, date: '2026-12-04', home: false, score: { for: 1, against: 3 }, result: 'L', ot_so: null },
        { id: 5171, date: '2026-12-18', home: true, score: { for: 7, against: 6 }, result: 'W', ot_so: 'OT' },
      ],
      h2h_last_season: [],
    },
  };

  const insights = {
    generated_at: generatedAt,
    source_generated_at: generatedAt,
    items: [
      {
        id: 'stakes-win', kind: 'matchup', priority: 1,
        headline: 'Win Saturday and the Ramblers reach 31 points',
        detail: 'A win makes 31 points. Now 4th with 29; top 4 make the playoffs.',
        stat: { value: '31', label: 'points with a win' },
        valid_until: '2027-01-06T00:00:00-04:00',
      },
      {
        id: 'active-goals-2794', kind: 'streak', priority: 2,
        headline: 'Miller has scored in 3 straight',
        detail: 'Active run through Dec 31.',
        stat: { value: '3', label: 'game goal streak' },
        valid_until: null,
      },
      {
        id: 'active-points-2794', kind: 'streak', priority: 2,
        headline: 'Miller has a point in 4 straight',
        detail: 'Active run through Dec 31.',
        stat: { value: '4', label: 'game point streak' },
        valid_until: null,
      },
      {
        id: 'active-points-3756', kind: 'streak', priority: 2,
        headline: 'Wheeler has a point in 4 straight',
        detail: 'Active run through Dec 31.',
        stat: { value: '4', label: 'game point streak' },
        valid_until: null,
      },
      {
        id: 'birthdays', kind: 'fun', priority: 2,
        headline: 'Birthday on Sunday: Lau',
        detail: 'Jonathan Lau turns 19 on Sunday.',
        stat: { value: '19', label: 'turning' },
        valid_until: '2027-01-06T00:00:00-04:00',
      },
      {
        id: 'extra-time-points', kind: 'team', priority: 2,
        headline: "15 of the Ramblers' 29 points came in extra time",
        detail: 'Amherst has collected 15 points in OT and shootout games.',
        stat: { value: '15 of 29', label: 'points in OT/SO games' },
        valid_until: null,
      },
    ],
  };

  return { board, insights };
}

async function settleActivePanel(page) {
  await page.clock.runFor(2_000);
  return page.evaluate(() => {
    const p = document.querySelector('#stage .panel.active');
    if (p) {
      p.querySelectorAll('.rise').forEach(el => el.getAnimations().forEach(a => a.finish()));
    }
    return {
      key: p?.dataset.key || null,
      docSW: document.documentElement.scrollWidth,
      docCW: document.documentElement.clientWidth,
      panelSW: p ? p.scrollWidth : 0,
      panelCW: p ? p.clientWidth : 0,
      panelSH: p ? p.scrollHeight : 0,
      panelCH: p ? p.clientHeight : 0,
    };
  });
}

test('Hybrid 1920x1080 mid-season layout has zero overflow, full H2H, single-line goalie W-L, dash streak, and diverse stories', async () => {
  const rootDir = await fs.mkdtemp(path.join(os.tmpdir(), 'amherst-hybrid-layout-'));
  const hybridSrc = path.join(REPO_ROOT, 'bakeoff', 'designs', 'hybrid');
  const hybridDst = path.join(rootDir, 'designs', 'hybrid');
  await fs.mkdir(hybridDst, { recursive: true });
  await fs.mkdir(path.join(rootDir, 'data'), { recursive: true });
  for (const name of await fs.readdir(hybridSrc)) {
    await fs.copyFile(path.join(hybridSrc, name), path.join(hybridDst, name));
  }

  let proc = null;
  let browser = null;
  try {
    const started = await startServePy(rootDir);
    proc = started.proc;
    const { baseUrl } = started;
    browser = await chromium.launch({ executablePath: process.env.BOARD_BROWSER || undefined });

    const checkedPanels = new Set();

    // 1. Home game day: covers hero, tix, tape, mhl, standings, leaders, stories.
    {
      const nowIso = '2027-01-02T14:00:00-04:00';
      const { board, insights } = makeMidSeasonFixture(nowIso);
      await fs.writeFile(path.join(rootDir, 'data', 'board.json'), JSON.stringify(board));
      await fs.writeFile(path.join(rootDir, 'data', 'insights.json'), JSON.stringify(insights));

      const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } });
      const errors = [];
      page.on('pageerror', err => errors.push(err.message));
      await page.route('https://**/*', route => route.abort());
      await page.clock.install({ time: new Date(nowIso) });
      await page.goto(`${baseUrl}/designs/hybrid/index.html`);
      await page.waitForSelector('#stage .panel.active[data-key="hero"]');

      const seq = await page.evaluate(() => [...document.querySelectorAll('#stage .panel')].map(p => p.dataset.key).filter(Boolean));
      assert.deepEqual(seq, ['hero', 'tix', 'tape', 'mhl', 'standings', 'leaders', 'stories']);

      for (let i = 0; i < seq.length; i++) {
        if (i > 0) await page.clock.runFor(10_500); // cross 12s dwell + 480ms wipe show
        const m = await settleActivePanel(page);
        assert.equal(m.key, seq[i], `expected panel ${seq[i]}, got ${m.key}`);
        assert.ok(m.docSW <= m.docCW, `${m.key}: document overflow ${m.docSW} > ${m.docCW}`);
        assert.ok(m.panelSW <= m.panelCW, `${m.key}: panel horizontal overflow ${m.panelSW} > ${m.panelCW}`);
        assert.ok(m.panelSH <= m.panelCH, `${m.key}: panel vertical overflow ${m.panelSH} > ${m.panelCH}`);
        checkedPanels.add(m.key);

        if (m.key === 'tape') {
          const tapeCheck = await page.evaluate(() => {
            const p = document.querySelector('#stage .panel.active');
            const items = [...p.querySelectorAll('.h2h-item')].map(el => el.textContent.trim());
            const pills = [...p.querySelectorAll('.side .pill')].map(el => el.textContent.trim());
            const sideRightMax = Math.max(...[...p.querySelectorAll('.side')].map(el => Math.round(el.getBoundingClientRect().right)));
            return { items, pills, sideRightMax };
          });
          assert.equal(tapeCheck.items.length, 4, `expected 4 H2H meetings, got ${tapeCheck.items.length}`);
          assert.ok(tapeCheck.items.some(t => t.includes('0-4')), 'missing 0-4 H2H game');
          assert.ok(tapeCheck.items.some(t => t.includes('5-6 SO')), 'missing 5-6 SO H2H game');
          assert.ok(tapeCheck.items.some(t => t.includes('1-3')), 'missing 1-3 H2H game');
          assert.ok(tapeCheck.items.some(t => t.includes('7-6 OT')), 'missing 7-6 OT H2H game');
          assert.ok(tapeCheck.pills.includes('OT') && tapeCheck.pills.includes('SO'), `expected OT and SO pills, got ${tapeCheck.pills.join(',')}`);
          assert.ok(tapeCheck.sideRightMax <= 1920, `tape right side clipped: ${tapeCheck.sideRightMax} > 1920`);
        }

        if (m.key === 'standings') {
          const stCheck = await page.evaluate(() => {
            const p = document.querySelector('#stage .panel.active');
            const otHeader = p.querySelector('.tr0 span:nth-child(7)')?.textContent?.trim();
            const rows = [...p.querySelectorAll('.tr1')].map(r => ({
              team: r.querySelector('.nm')?.textContent?.trim(),
              streak: r.querySelector('.st')?.textContent?.trim(),
            }));
            return { otHeader, rows };
          });
          assert.equal(stCheck.otHeader, 'OT/SO');
          const yar = stCheck.rows.find(r => r.team === 'Yarmouth Mariners');
          assert.ok(yar, 'expected Yarmouth Mariners row');
          assert.equal(yar.streak, '—', `expected em-dash for Yarmouth streak, got ${JSON.stringify(yar.streak)}`);
        }

        if (m.key === 'leaders') {
          const goalieCheck = await page.evaluate(() => {
            const p = document.querySelector('#stage .panel.active');
            return [...p.querySelectorAll('.gs .nums > div')].map(el => {
              const range = document.createRange();
              range.selectNodeContents(el.firstChild);
              return {
                text: el.firstChild.textContent.trim(),
                rects: range.getClientRects().length,
                height: Math.round(el.getBoundingClientRect().height),
              };
            });
          });
          const wl = goalieCheck.find(x => x.text === '8-11');
          const sv = goalieCheck.find(x => x.text === '.907');
          assert.ok(wl && sv, 'expected Lavoie 8-11 and .907 goalie stat cells');
          assert.equal(wl.rects, 1, `goalie 8-11 wrapped onto ${wl.rects} lines`);
          assert.equal(wl.height, sv.height, `goalie 8-11 height (${wl.height}) did not match .907 (${sv.height})`);
        }

        if (m.key === 'stories') {
          const headlines = await page.evaluate(() =>
            [...document.querySelectorAll('#stage .panel.active .ic .hl')].map(el => el.textContent.trim())
          );
          assert.equal(headlines.length, 3);
          const millerCards = headlines.filter(h => /\bMiller\b/i.test(h));
          assert.equal(millerCards.length, 1, `expected at most 1 Miller card on stories screen, got: ${JSON.stringify(headlines)}`);
        }
      }

      assert.deepEqual(errors, []);
      await page.close();
    }

    // 2. Off day: covers streaks and sched (and verifies active streaks + standardized milestones).
    {
      const offNow = '2027-01-04T14:00:00-04:00';
      const { board, insights } = makeMidSeasonFixture(offNow);
      // Drop the Jan 2 game so Jan 4 is an off day whose next game is Jan 8 away.
      board.upcoming = board.upcoming.slice(1);
      board.next_game = {
        ...board.upcoming[0],
        opponent: { record: { overall: '20-7-2-1' }, standings: board.standings.divisions[0].rows[1] },
        opponent_form: { last5: [{ result: 'W' }, { result: 'W' }, { result: 'W' }, { result: 'W' }, { result: 'L' }] },
        h2h_this_season: [],
        h2h_last_season: [],
      };
      await fs.writeFile(path.join(rootDir, 'data', 'board.json'), JSON.stringify(board));
      await fs.writeFile(path.join(rootDir, 'data', 'insights.json'), JSON.stringify(insights));

      const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } });
      const errors = [];
      page.on('pageerror', err => errors.push(err.message));
      await page.route('https://**/*', route => route.abort());
      await page.clock.install({ time: new Date(offNow) });
      await page.goto(`${baseUrl}/designs/hybrid/index.html`);
      await page.waitForSelector('#stage .panel.active');

      const seq = await page.evaluate(() => [...document.querySelectorAll('#stage .panel')].map(p => p.dataset.key).filter(Boolean));
      assert.ok(seq.includes('streaks') && seq.includes('sched'), `expected streaks & sched in off-day seq: ${seq.join(',')}`);

      for (let i = 0; i < seq.length; i++) {
        if (i > 0) await page.clock.runFor(10_500);
        const m = await settleActivePanel(page);
        assert.ok(m.docSW <= m.docCW, `off:${m.key}: document overflow ${m.docSW} > ${m.docCW}`);
        assert.ok(m.panelSW <= m.panelCW, `off:${m.key}: panel overflow ${m.panelSW} > ${m.panelCW}`);
        assert.ok(m.panelSH <= m.panelCH, `off:${m.key}: panel vertical overflow ${m.panelSH} > ${m.panelCH}`);
        checkedPanels.add(m.key);

        if (m.key === 'streaks') {
          const stData = await page.evaluate(() => {
            const p = document.querySelector('#stage .panel.active');
            const runs = [...p.querySelectorAll('.cd2:first-child .ln2 .gw')].map(el => el.textContent.trim().replace(/\s+/g, ' '));
            const miles = [...p.querySelectorAll('.cd2:nth-child(2) .ln2 .gw small')].map(el => el.textContent.trim());
            return { runs, miles };
          });
          assert.equal(stData.runs.length, 4, `expected 4 runs (season + active), got ${stData.runs.length}`);
          assert.equal(stData.runs.filter(r => r.includes('Coen Miller')).length, 1, 'Coen Miller should not be duplicated in runs');
          assert.ok(stData.runs.some(r => r.includes('Brock Lyons')), 'expected active Brock Lyons streak');
          assert.ok(stData.miles.every(t => /^\d+ away from \d+ career /.test(t)), `inconsistent milestone phrasing: ${JSON.stringify(stData.miles)}`);
        }
      }

      assert.deepEqual(errors, []);
      await page.close();
    }

    for (const key of ['hero', 'tape', 'standings', 'leaders', 'streaks', 'stories', 'mhl', 'sched', 'tix']) {
      assert.ok(checkedPanels.has(key), `expected panel ${key} to be checked`);
    }
  } finally {
    if (browser) await browser.close();
    if (proc) proc.kill('SIGTERM');
    await fs.rm(rootDir, { recursive: true, force: true });
  }
});

async function createHarness() {
  const rootDir = await fs.mkdtemp(path.join(os.tmpdir(), 'amherst-hybrid-review-'));
  const hybridSrc = path.join(REPO_ROOT, 'bakeoff', 'designs', 'hybrid');
  const hybridDst = path.join(rootDir, 'designs', 'hybrid');
  await fs.mkdir(hybridDst, { recursive: true });
  await fs.mkdir(path.join(rootDir, 'data'), { recursive: true });
  for (const name of await fs.readdir(hybridSrc)) {
    await fs.copyFile(path.join(hybridSrc, name), path.join(hybridDst, name));
  }
  const started = await startServePy(rootDir);
  const browser = await chromium.launch({ executablePath: process.env.BOARD_BROWSER || undefined });
  const baseUrl = started.baseUrl;
  return {
    rootDir,
    baseUrl,
    browser,
    async writeData(board, insights) {
      await fs.writeFile(path.join(rootDir, 'data', 'board.json'), JSON.stringify(board));
      await fs.writeFile(path.join(rootDir, 'data', 'insights.json'), JSON.stringify(insights));
    },
    async openPage(nowIso) {
      const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } });
      const errors = [];
      page.on('pageerror', err => errors.push(err.message));
      await page.route('https://**/*', route => route.abort());
      await page.clock.install({ time: new Date(nowIso) });
      await page.goto(`${baseUrl}/designs/hybrid/index.html`);
      await page.waitForSelector('#stage .panel.active');
      page.__errors = errors;
      return page;
    },
    async close() {
      try {
        await browser.close();
      } finally {
        started.proc.kill('SIGTERM');
        await fs.rm(rootDir, { recursive: true, force: true });
      }
    },
  };
}

async function advancePanel(page) {
  const before = await page.evaluate(() => document.querySelector('#stage .panel.active')?.dataset.key || null);
  for (let tries = 0; tries < 5; tries++) {
    await page.clock.runFor(10_500);
    const m = await settleActivePanel(page);
    if (m.key !== before) return m;
  }
  throw new Error(`panel did not advance from ${before}`);
}

async function advanceToKey(page, targetKey) {
  const seq = await page.evaluate(() => [...document.querySelectorAll('#stage .panel')].map(p => p.dataset.key).filter(Boolean));
  assert.ok(seq.includes(targetKey), `expected ${targetKey} panel in sequence: ${seq.join(',')}`);
  let active = await page.evaluate(() => document.querySelector('#stage .panel.active')?.dataset.key || null);
  let guard = 0;
  while (active !== targetKey) {
    assert.ok(guard++ < seq.length + 2, `did not reach ${targetKey} panel`);
    const m = await advancePanel(page);
    active = m.key;
  }
  return settleActivePanel(page);
}

function makeOffDayFixture(nowIso) {
  const { board, insights } = makeMidSeasonFixture(nowIso);
  board.upcoming = board.upcoming.slice(1);
  board.next_game = {
    ...board.upcoming[0],
    opponent: { record: { overall: '20-7-2-1' }, standings: board.standings.divisions[0].rows[1] },
    opponent_form: { last5: [{ result: 'W' }, { result: 'W' }, { result: 'W' }, { result: 'W' }, { result: 'L' }] },
    h2h_this_season: [],
    h2h_last_season: [],
  };
  return { board, insights };
}

test('teamRuns keeps the longest streak per player and marks 5+ capped active streaks', async () => {
  const harness = await createHarness();
  try {
    const offNow = '2027-01-04T14:00:00-04:00';
    const { board, insights } = makeOffDayFixture(offNow);
    board.streaks = {
      ramblers: [
        { id: 2794, name: 'Coen Miller', kind: 'goals', games: 3, g: 3, pts: 3, active: true },
        { id: 2794, name: 'Coen Miller', kind: 'points', games: 9, g: 7, pts: 18, active: false },
      ],
    };
    const wheeler = board.skaters.find(s => s.id === 3756);
    wheeler.last5 = wheeler.last5.map(x => ({ ...x, pts: Math.max(1, x.pts || 1) }));
    await harness.writeData(board, insights);
    const page = await harness.openPage(offNow);
    await advanceToKey(page, 'streaks');
    const runs = await page.evaluate(() => {
      const p = document.querySelector('#stage .panel.active');
      return [...p.querySelectorAll('.cd2:first-child .ln2 .gw')].map(el => el.textContent.trim().replace(/\s+/g, ' '));
    });
    assert.ok(runs.some(r => r.includes('Coen Miller') && r.includes('9-game point streak')), `expected Coen Miller 9-game point streak, got ${JSON.stringify(runs)}`);
    assert.ok(!runs.some(r => r.includes('3-game goal streak')), `dropped longer point streak for goal streak: ${JSON.stringify(runs)}`);
    assert.ok(runs.some(r => r.includes('Zach Wheeler') && r.includes('5+ game point streak (active)')), `expected Wheeler 5+ capped active streak, got ${JSON.stringify(runs)}`);
    assert.deepEqual(page.__errors, []);
    await page.close();
  } finally {
    await harness.close();
  }
});

test('story pages cover every card across a cycle and prioritize distinct subjects', async () => {
  const harness = await createHarness();
  try {
    const nowIso = '2027-01-02T14:00:00-04:00';
    const { board, insights } = makeMidSeasonFixture(nowIso);
    insights.items = [
      { id: 'story-a1-1', kind: 'streak', priority: 1, headline: 'Alpha one', detail: 'a1', stat: { value: '1', label: 'x' }, valid_until: null },
      { id: 'story-a2-1', kind: 'streak', priority: 1, headline: 'Alpha two', detail: 'a2', stat: { value: '2', label: 'x' }, valid_until: null },
      { id: 'story-a3-1', kind: 'streak', priority: 1, headline: 'Alpha three', detail: 'a3', stat: { value: '3', label: 'x' }, valid_until: null },
      { id: 'story-b-2', kind: 'streak', priority: 1, headline: 'Bravo one', detail: 'b', stat: { value: '4', label: 'x' }, valid_until: null },
      { id: 'story-c-3', kind: 'streak', priority: 1, headline: 'Charlie one', detail: 'c', stat: { value: '5', label: 'x' }, valid_until: null },
      { id: 'story-d-4', kind: 'streak', priority: 1, headline: 'Delta one', detail: 'd', stat: { value: '6', label: 'x' }, valid_until: null },
    ];
    await harness.writeData(board, insights);
    const page = await harness.openPage(nowIso);
    const readStories = () => page.evaluate(() =>
      [...document.querySelectorAll('#stage .panel.active .ic .hl')].map(el => el.textContent.trim())
    );
    await advanceToKey(page, 'stories');
    const pages = [await readStories()];
    const seqLen = await page.evaluate(() => [...document.querySelectorAll('#stage .panel')].map(p => p.dataset.key).filter(Boolean).length);
    let guard = 0;
    while (pages.length < 2) {
      assert.ok(guard++ < seqLen + 2, 'did not return to stories panel');
      const m = await advancePanel(page);
      if (m.key === 'stories') pages.push(await readStories());
    }
    const subjectOf = h => h.startsWith('Alpha') ? 'A' : h.startsWith('Bravo') ? 'B' : h.startsWith('Charlie') ? 'C' : h.startsWith('Delta') ? 'D' : '?';
    assert.equal(pages[0].length, 3, `expected 3 cards on first story page, got ${JSON.stringify(pages[0])}`);
    assert.equal(new Set(pages[0].map(subjectOf)).size, 3, `expected 3 distinct subjects on first page, got ${JSON.stringify(pages[0])}`);
    const all = new Set(pages.flat());
    assert.equal(all.size, 6, `expected all 6 cards across a cycle, got ${JSON.stringify([...all])}`);
    assert.deepEqual(page.__errors, []);
    await page.close();
  } finally {
    await harness.close();
  }
});

test('H2H handles 0, 1, and 6+ meetings with fallback copy and no overflow', async () => {
  const harness = await createHarness();
  try {
    const nowIso = '2027-01-02T14:00:00-04:00';
    for (const variant of [{ meetings: 0 }, { meetings: 1 }, { meetings: 8 }]) {
      const { board, insights } = makeMidSeasonFixture(nowIso);
      const meetings = [];
      for (let i = 0; i < variant.meetings; i++) {
        meetings.push({
          id: 5300 + i,
          date: `2026-${i < 3 ? '10' : '11'}-${String(10 + i).padStart(2, '0')}`,
          home: i % 2 === 0,
          score: { for: i % 2 === 0 ? 4 : 2, against: i % 2 === 0 ? 1 : 3 },
          result: i % 2 === 0 ? 'W' : 'L',
          ot_so: i % 3 === 0 ? 'OT' : null,
        });
      }
      board.next_game.h2h_this_season = meetings;
      board.next_game.h2h_last_season = [];
      await harness.writeData(board, insights);
      const page = await harness.openPage(nowIso);
      await advanceToKey(page, 'tape');
      const m = await settleActivePanel(page);
      assert.equal(m.key, 'tape', `${variant.meetings} meetings`);
      assert.ok(m.docSW <= m.docCW, `${variant.meetings} meetings: document overflow ${m.docSW} > ${m.docCW}`);
      assert.ok(m.panelSW <= m.panelCW, `${variant.meetings} meetings: panel horizontal overflow ${m.panelSW} > ${m.panelCW}`);
      assert.ok(m.panelSH <= m.panelCH, `${variant.meetings} meetings: panel vertical overflow ${m.panelSH} > ${m.panelCH}`);
      const info = await page.evaluate(() => {
        const p = document.querySelector('#stage .panel.active');
        const tf = p.querySelector('.tf-h2h');
        return {
          items: [...p.querySelectorAll('.h2h-item')].map(el => el.textContent.trim()),
          text: tf ? tf.textContent.replace(/\s+/g, ' ').trim() : '',
        };
      });
      assert.equal(info.items.length, variant.meetings, `${variant.meetings} meetings: expected ${variant.meetings} H2H items, got ${info.items.length}`);
      if (variant.meetings === 0) assert.ok(info.text.includes('First meeting of the season'), `0 meetings fallback copy missing: ${info.text}`);
      if (variant.meetings === 1) assert.ok(info.items[0].includes('4-1'), `1 meeting item wrong: ${JSON.stringify(info.items)}`);
      assert.deepEqual(page.__errors, []);
      await page.close();
    }
  } finally {
    await harness.close();
  }
});

test('long goalie name truncates instead of overlapping stat numbers', async () => {
  const harness = await createHarness();
  try {
    const nowIso = '2027-01-02T14:00:00-04:00';
    const { board, insights } = makeMidSeasonFixture(nowIso);
    board.goalies[0].name = 'Christopher Alexander-Rousseau';
    board.goalies[1].name = 'Hudson Maximilian Bradley';
    await harness.writeData(board, insights);
    const page = await harness.openPage(nowIso);
    await advanceToKey(page, 'leaders');
    const rows = await page.evaluate(() => {
      const p = document.querySelector('#stage .panel.active');
      return [...p.querySelectorAll('.gs')].map(gs => {
        const name = gs.querySelector('.n');
        const nums = gs.querySelector('.nums');
        const nr = name.getBoundingClientRect();
        const ur = nums.getBoundingClientRect();
        const cs = getComputedStyle(name);
        const range = document.createRange();
        range.selectNodeContents(name);
        const rr = range.getBoundingClientRect();
        return {
          name: name.textContent.trim(),
          nameRight: nr.right,
          textRight: rr.right,
          numsLeft: ur.left,
          parentRight: gs.getBoundingClientRect().right,
          overflow: cs.overflow,
          overflowX: cs.overflowX,
          textOverflow: cs.textOverflow,
          scrollW: name.scrollWidth,
          clientW: name.clientWidth,
        };
      });
    });
    assert.ok(rows.length >= 1, 'expected goalie rows');
    const longRow = rows.find(r => r.name.length > 25);
    assert.ok(longRow, `expected a goalie name longer than 25 chars, got ${JSON.stringify(rows.map(r => r.name))}`);
    assert.ok(longRow.overflowX === 'hidden' || longRow.overflowX === 'clip', `expected hidden/clip overflow on long goalie name, got ${longRow.overflowX}`);
    assert.equal(longRow.textOverflow, 'ellipsis', `expected ellipsis on long goalie name, got ${longRow.textOverflow}`);
    assert.ok(longRow.scrollW > longRow.clientW, `expected long goalie name to trigger ellipsis (${longRow.scrollW} <= ${longRow.clientW})`);
    for (const r of rows) {
      assert.ok(r.nameRight <= r.numsLeft + 1, `${r.name}: name right ${r.nameRight} overlaps nums left ${r.numsLeft}`);
      assert.ok(r.numsLeft <= r.parentRight, `${r.name}: nums overflow row`);
    }
    assert.deepEqual(page.__errors, []);
    await page.close();
  } finally {
    await harness.close();
  }
});

test('3-Stars headshots render in circular frames with portrait focus and clean fallback on missing images', async () => {
  const harness = await createHarness();
  try {
    const nowIso = '2027-02-14T15:00:00-04:00';
    const { board, insights } = makeMidSeasonFixture(nowIso);
    const svgPortrait = 'data:image/svg+xml,' + encodeURIComponent('<svg xmlns="http://www.w3.org/2000/svg" width="240" height="240"><rect width="240" height="240" fill="#e6edf5"/><circle cx="120" cy="88" r="46" fill="#4b2a7b"/></svg>');
    board.generated_at = nowIso;
    insights.generated_at = nowIso;
    insights.source_generated_at = nowIso;
    board.recent = [{
      id: 9401,
      date: '2027-02-13',
      start_iso: '2027-02-13T19:00:00-04:00',
      home: true,
      final: true,
      venue: 'Harbor Civic Arena',
      attendance: 640,
      opp: { id: 42, name: 'Northshore Pines', abbr: 'NSP' },
      score: { for: 5, against: 2 },
      result: 'W',
      ot_so: null,
      goals: [{ mine: true, team: 'AMH', period: '1st', time: '07:14', scorer: 'Kieran Holt', assists: ['Devon Park'] }],
      three_stars: [
        { star: 1, name: 'Kieran Holt', team: 'AMH', id: 9001, headshot_url: svgPortrait, line: '2G 1A' },
        { star: 2, name: 'Devon Park', team: 'NSP', id: 9002, line: '34 saves' },
        { star: 3, name: 'Toby Mercer', team: 'AMH', id: null, line: '1G 2A' },
      ],
    }];
    board.season_results = board.recent;
    board.upcoming = [{ id: 9410, start_iso: '2027-02-18T19:00:00-04:00', home: true, venue: 'Harbor Civic Arena', opp: { id: 42, name: 'Northshore Pines', abbr: 'NSP', division: 'Eastlink South' } }];
    await harness.writeData(board, insights);

    const page = await harness.openPage(nowIso);
    await advanceToKey(page, 'last');
    const stars = await page.evaluate(() => {
      const p = document.querySelector('#stage .panel.active');
      return [...p.querySelectorAll('.star')].map(card => {
        const ph = card.querySelector('.ph');
        const av = card.querySelector('.av');
        const img = card.querySelector('.ph img');
        const fb = card.querySelector('.av-fb');
        const sn = card.querySelector('.sn');
        const phR = ph.getBoundingClientRect();
        const avR = av.getBoundingClientRect();
        const snR = sn.getBoundingClientRect();
        const avCS = getComputedStyle(av);
        const imgCS = img ? getComputedStyle(img) : null;
        const fbCS = fb ? getComputedStyle(fb) : null;
        return {
          fallback: av.classList.contains('fallback'),
          avRadius: avCS.borderRadius,
          avW: Math.round(avR.width),
          avH: Math.round(avR.height),
          insidePh: avR.top >= phR.top - 1 && avR.bottom <= phR.bottom + 1 && avR.left >= phR.left - 1 && avR.right <= phR.right + 1,
          clearOfBadge: avR.left >= snR.right - 1,
          hasImg: !!img,
          imgFit: imgCS?.objectFit ?? null,
          imgPos: imgCS?.objectPosition ?? null,
          imgDisplay: imgCS?.display ?? null,
          fbDisplay: fbCS?.display ?? null,
          fbText: fb?.textContent?.trim() ?? '',
        };
      });
    });

    assert.equal(stars.length, 3, 'expected 3 star cards');
    for (const st of stars) {
      assert.equal(st.avRadius, '50%', 'star portrait frame must be circular');
      assert.equal(st.avW, st.avH, `star portrait frame must stay 1:1 (${st.avW}x${st.avH})`);
      assert.ok(st.insidePh, 'star portrait frame must fit cleanly inside .star .ph');
      assert.ok(st.clearOfBadge, 'star portrait frame must not overlap the star rank badge');
    }
    assert.equal(stars[0].fallback, false, 'loaded star headshot must not be in fallback mode');
    assert.equal(stars[0].imgFit, 'cover');
    assert.equal(stars[0].imgPos, '50% 18%');
    assert.equal(stars[1].fallback, true, 'aborted remote headshot must trigger clean fallback');
    assert.equal(stars[1].fbDisplay, 'flex');
    assert.equal(stars[1].fbText, 'DP');
    assert.equal(stars[2].hasImg, false, 'missing star id must not emit an <img> tag');
    assert.equal(stars[2].fallback, true);
    assert.equal(stars[2].fbDisplay, 'flex');
    assert.equal(stars[2].fbText, 'TM');
    assert.deepEqual(page.__errors, []);
    await page.close();
  } finally {
    await harness.close();
  }
});

test('bottom ticker and footer fit cleanly inside #foot at 1920x1080 across all four board modes', async () => {
  const harness = await createHarness();
  try {
    const scenarios = [
      { mode: 'home', nowIso: '2027-02-18T14:00:00-04:00', home: true, recentDate: '2027-02-10' },
      { mode: 'away', nowIso: '2027-02-18T14:00:00-04:00', home: false, recentDate: '2027-02-10' },
      { mode: 'recap', nowIso: '2027-02-14T14:00:00-04:00', home: true, recentDate: '2027-02-13' },
      { mode: 'off', nowIso: '2027-02-16T14:00:00-04:00', home: true, recentDate: '2027-02-10' },
    ];
    for (const sc of scenarios) {
      const { board, insights } = makeMidSeasonFixture(sc.nowIso);
      board.copyright = 'Official statistics provided by Synthetic Hockey League. Powered by SyntheticStats International Broadcasting Services Group Limited Worldwide Distribution Network 2027 Extra Long Attribution Line.';
      const longOpp = { id: 43, name: 'Cedar Valley Regional Metropolitan Icebreakers Hockey Club', abbr: 'CVR', division: 'Eastlink South' };
      board.recent = [{
        id: 9501,
        date: sc.recentDate,
        start_iso: `${sc.recentDate}T19:00:00-04:00`,
        home: true,
        final: true,
        venue: 'Harbor Civic Arena',
        opp: longOpp,
        score: { for: 6, against: 4 },
        result: 'W',
        ot_so: null,
        goals: [{ mine: true, team: 'AMH', period: '1st', time: '05:00', scorer: 'Kieran Holt', assists: [] }],
        three_stars: [],
      }];
      board.season_results = board.recent;
      board.upcoming = [{ id: 9510, start_iso: '2027-02-18T19:00:00-04:00', home: sc.home, venue: 'Harbor Civic Arena', opp: longOpp }];
      board.next_game = { ...board.upcoming[0], opponent: { record: { overall: '20-9-1-1' } }, opponent_form: { last5: [] }, h2h_this_season: [], h2h_last_season: [] };
      insights.items = [
        {
          id: 'syn-ticker-long',
          kind: 'headline',
          priority: 1,
          headline: 'Synthetic super-long breaking headline covering multi-overtime championship implications across the entire regional conference division standings table',
          detail: 'Synthetic detail copy.',
          stat: { value: '46', label: 'points' },
          valid_until: null,
        },
      ];
      await harness.writeData(board, insights);

      const page = await harness.openPage(sc.nowIso);
      await settleActivePanel(page);
      const metrics = await page.evaluate(() => {
        const foot = document.getElementById('foot');
        const tick = foot.querySelector('.tick');
        const tag = foot.querySelector('.tick-tag');
        const win = document.getElementById('tickWin');
        const run = document.getElementById('tickRun');
        const credit = document.getElementById('credit');
        const items = [...run.querySelectorAll('.tick-item')];
        const fR = foot.getBoundingClientRect();
        const tR = tick.getBoundingClientRect();
        const wR = win.getBoundingClientRect();
        const cR = credit.getBoundingClientRect();
        const clippedItems = items.filter(el => {
          const r = el.getBoundingClientRect();
          return r.top < wR.top - 0.5 || r.bottom > wR.bottom + 0.5;
        }).map(el => el.textContent.trim());
        return {
          footTop: Math.round(fR.top),
          footBottom: Math.round(fR.bottom),
          footRight: Math.round(fR.right),
          footSW: foot.scrollWidth,
          footCW: foot.clientWidth,
          footSH: foot.scrollHeight,
          footCH: foot.clientHeight,
          tickBottom: Math.round(tR.bottom),
          winMinInline: getComputedStyle(win).minInlineSize,
          tagClipped: tag.scrollWidth > tag.clientWidth || tag.scrollHeight > tag.clientHeight,
          itemCount: items.length,
          clippedItems,
          creditTop: Math.round(cR.top),
          creditBottom: Math.round(cR.bottom),
          creditSH: credit.scrollHeight,
          creditCH: credit.clientHeight,
          creditOverflow: getComputedStyle(credit).overflowX,
          creditEllipsis: getComputedStyle(credit).textOverflow,
          docSW: document.documentElement.scrollWidth,
          docCW: document.documentElement.clientWidth,
        };
      });

      assert.equal(metrics.footBottom, 1080, `${sc.mode}: #foot bottom must sit at 1080`);
      assert.equal(metrics.footRight, 1920, `${sc.mode}: #foot right must sit at 1920`);
      assert.ok(metrics.footSW <= metrics.footCW, `${sc.mode}: #foot horizontal overflow ${metrics.footSW} > ${metrics.footCW}`);
      assert.ok(metrics.footSH <= metrics.footCH, `${sc.mode}: #foot vertical overflow ${metrics.footSH} > ${metrics.footCH}`);
      assert.ok(metrics.docSW <= metrics.docCW, `${sc.mode}: document horizontal overflow ${metrics.docSW} > ${metrics.docCW}`);
      assert.equal(metrics.winMinInline, '0px', `${sc.mode}: .tick-win must have min-inline-size: 0`);
      assert.equal(metrics.tagClipped, false, `${sc.mode}: .tick-tag text clipped`);
      assert.ok(metrics.itemCount >= 4, `${sc.mode}: expected rendered .tick-item elements`);
      assert.deepEqual(metrics.clippedItems, [], `${sc.mode}: vertically clipped ticker items`);
      assert.ok(metrics.creditTop >= metrics.tickBottom - 1 && metrics.creditBottom <= 1080, `${sc.mode}: #credit outside #foot bounds`);
      assert.ok(metrics.creditSH <= metrics.creditCH, `${sc.mode}: #credit wrapped or overflowed vertically (${metrics.creditSH} > ${metrics.creditCH})`);
      assert.equal(metrics.creditEllipsis, 'ellipsis', `${sc.mode}: #credit must truncate long copyright with ellipsis`);
      assert.deepEqual(page.__errors, []);
      await page.close();
    }
  } finally {
    await harness.close();
  }
});
