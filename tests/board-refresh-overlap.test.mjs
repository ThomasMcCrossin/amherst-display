import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { chromium } from 'playwright';
import { revision } from '../bakeoff/overnight/cards.mjs';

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

function makeFixture(generatedAt, record = '14-6-1-0') {
  const teams = [
    { is_ramblers: true, team_id: 1, team: 'Amherst Ramblers', abbr: 'AMH', rank: 1, gp: 21, w: 14, l: 6, otl: 1, sol: 0, pts: 29, gf: 80, ga: 55, streak: '3-0-0-0' },
    { is_ramblers: false, team_id: 2, team: 'Truro Bearcats', abbr: 'TRU', rank: 2, gp: 21, w: 13, l: 7, otl: 1, sol: 0, pts: 27, gf: 74, ga: 60, streak: '1-0-0-0' },
    { is_ramblers: false, team_id: 3, team: 'Summerside Western Capitals', abbr: 'SWC', rank: 3, gp: 20, w: 12, l: 7, otl: 1, sol: 0, pts: 25, gf: 70, ga: 61, streak: '0-1-0-0' },
    { is_ramblers: false, team_id: 4, team: 'Pictou County Crushers', abbr: 'PCC', rank: 4, gp: 20, w: 10, l: 9, otl: 1, sol: 0, pts: 21, gf: 62, ga: 64, streak: '2-0-0-0' },
    { is_ramblers: false, team_id: 5, team: 'Yarmouth Mariners', abbr: 'YAR', rank: 5, gp: 20, w: 9, l: 10, otl: 1, sol: 0, pts: 19, gf: 58, ga: 66, streak: '0-2-0-0' },
    { is_ramblers: false, team_id: 6, team: 'Valley Wildcats', abbr: 'VAL', rank: 6, gp: 20, w: 7, l: 12, otl: 1, sol: 0, pts: 15, gf: 50, ga: 74, streak: '0-3-0-0' },
  ];
  const recentGame = {
    id: 5101,
    date: '2026-12-10',
    start_iso: '2026-12-10T19:00:00-04:00',
    home: true,
    final: true,
    venue: 'Amherst Stadium',
    opp: { id: 2, name: 'Truro Bearcats', abbr: 'TRU' },
    score: { for: 4, against: 2 },
    result: 'W',
    ot_so: null,
    goals: [{ mine: true, team: 'AMH', period: '1st', time: '04:12', scorer: 'Alex Fraser', assists: [] }],
    three_stars: [],
  };
  const upcomingHome = {
    id: 5120,
    start_iso: '2026-12-12T19:00:00-04:00',
    home: true,
    venue: 'Amherst Stadium',
    opp: { id: 2, name: 'Truro Bearcats', abbr: 'TRU', division: 'Eastlink South' },
  };
  const board = {
    generated_at: generatedAt,
    season: '2026-27',
    team: { id: 1, abbr: 'AMH', name: 'Amherst Ramblers', division: 'Eastlink South' },
    team_stats: { record, pts: 29, division_rank: 1, gf_pg: 3.8, ga_pg: 2.6, pp_pct: 24.5, pk_pct: 84.0 },
    standings: { divisions: [{ name: 'Eastlink South', rows: teams }] },
    skaters: [{ id: 37, name: 'Alex Fraser', pos: 'F', number: 19, gp: 21, g: 12, a: 15, pts: 27 }],
    goalies: [{ id: 1, name: 'Sam Bradley', gp: 15, sv_pct: 0.918, gaa: 2.41, w: 10, l: 4 }],
    streaks: { ramblers: [{ name: 'Alex Fraser', kind: 'points', games: 5, pts: 8, g: 4, active: true }] },
    milestones_near: [],
    league_leaders: { ramblers_ranks: { points: [{ id: 37, rank: 4 }] }, goalies: { sv_pct: [] } },
    league_scores: [
      {
        start_iso: '2026-12-12T19:00:00-04:00',
        status: 'scheduled',
        away: { abbr: 'TRU', name: 'Truro Bearcats', is_ramblers: false },
        home: { abbr: 'AMH', name: 'Amherst Ramblers', is_ramblers: true },
      },
    ],
    recent: [recentGame],
    season_results: [recentGame],
    upcoming: [upcomingHome],
    next_game: {
      ...upcomingHome,
      opponent: { record: { overall: '13-7-1-0' }, standings: teams[1] },
      opponent_form: { last5: [{ result: 'W' }, { result: 'L' }] },
      h2h_this_season: [],
      h2h_last_season: [],
    },
  };
  const insights = {
    generated_at: generatedAt,
    source_generated_at: generatedAt,
    items: [
      {
        id: 'ins-1',
        kind: 'STORYLINE',
        priority: 1,
        headline: 'Ramblers ride three-game streak into tonight',
        detail: 'Amherst has outscored opponents 13-5 across its last three wins.',
        valid_until: '2026-12-14T00:00:00-04:00',
        stat: { value: 'W3', label: 'STREAK' },
      },
    ],
  };
  return { board, insights };
}

async function writeServeData(rootDir, board, insights, overnight = null) {
  await fs.writeFile(path.join(rootDir, 'data', 'board.json'), JSON.stringify(board));
  await fs.writeFile(path.join(rootDir, 'data', 'insights.json'), JSON.stringify(insights));
  const ovPath = path.join(rootDir, 'data', 'overnight-storylines.json');
  if (overnight === null) {
    await fs.rm(ovPath, { force: true });
  } else {
    await fs.writeFile(ovPath, JSON.stringify(overnight));
  }
}

async function measureStage(page) {
  return page.evaluate(() => {
    const panels = [...document.querySelectorAll('#stage .panel')];
    const shown = p => {
      const cs = getComputedStyle(p);
      return cs.visibility !== 'hidden' && parseFloat(cs.opacity) > 0.05;
    };
    const key = p => p.dataset.key || null;
    const activeCd = document.querySelector('#stage .panel.active .cd');
    return {
      visible: panels.filter(shown).map(key),
      active: panels.filter(p => p.classList.contains('active')).map(key),
      out: panels.filter(p => p.classList.contains('out')).map(key),
      wipe: document.getElementById('wipe')?.className ?? '',
      bugSec: document.getElementById('bugSec')?.textContent ?? '',
      bugRec: document.getElementById('bugRec')?.textContent ?? '',
      countdownText: activeCd ? activeCd.textContent.trim() : null,
      seq: panels.map(key).filter(Boolean),
    };
  });
}

async function waitForLoadResponses(page) {
  await Promise.all([
    page.waitForResponse(r => r.url().includes('/data/board.json')),
    page.waitForResponse(r => r.url().includes('/data/insights.json')),
    page.waitForResponse(r => r.url().includes('/data/overnight-storylines.json')),
  ]);
  await page.evaluate(() => Promise.resolve().then(() => Promise.resolve()).then(() => Promise.resolve()));
}

test('MHL hybrid board keeps a single visible panel across overlapping refreshes, sequence changes, and transitions', async () => {
  const rootDir = await fs.mkdtemp(path.join(os.tmpdir(), 'amherst-mhl-overlap-'));
  const hybridSrc = path.join(REPO_ROOT, 'bakeoff', 'designs', 'hybrid');
  const hybridDst = path.join(rootDir, 'designs', 'hybrid');
  await fs.mkdir(hybridDst, { recursive: true });
  await fs.mkdir(path.join(rootDir, 'data'), { recursive: true });
  for (const name of await fs.readdir(hybridSrc)) {
    await fs.copyFile(path.join(hybridSrc, name), path.join(hybridDst, name));
  }

  const baseNow = '2026-12-12T16:20:00-04:00';
  const { board, insights } = makeFixture(baseNow);
  await writeServeData(rootDir, board, insights, null);

  let proc = null;
  let browser = null;
  try {
    const started = await startServePy(rootDir);
    proc = started.proc;
    const { baseUrl } = started;
    browser = await chromium.launch({ executablePath: process.env.BOARD_BROWSER || undefined });
    // 1. Mid-transition sequence-changing refresh cancels pending transition/wipe and leaves only panel 0 visible.
    {
      const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } });
      const errors = [];
      page.on('pageerror', err => errors.push(err.message));
      await page.route('https://**/*', route => route.abort());
      await page.clock.install({ time: new Date(baseNow) });
      await page.goto(`${baseUrl}/designs/hybrid/index.html`);
      await page.waitForSelector('#stage .panel.active[data-key="hero"]');

      // Verify single visible panel right across the 480ms/580ms transition boundary (no .panel.out overlap).
      await page.clock.runFor(12_500);
      const midNormal = await measureStage(page);
      assert.deepEqual(midNormal.visible, ['tix']);
      assert.deepEqual(midNormal.active, ['tix']);
      assert.deepEqual(midNormal.out, []);

      // Advance to t=59,500ms (just before the 60s load() + 5th next() collision).
      await page.clock.runFor(47_000);
      const rev = revision(board);
      const t1 = '2026-12-12T16:21:00-04:00';
      const f1 = makeFixture(t1);
      const ov1 = {
        game_id: f1.board.season_results[0].id,
        revision: rev,
        generated_at: t1,
        items: [1, 2, 3, 4].map(n => ({
          id: `ov1-${n}`,
          kind: 'STORYLINE',
          priority: n,
          headline: `Rev1 Headline ${n}`,
          detail: 'Verified storyline detail.',
          valid_until: '2026-12-13T16:21:00-04:00',
          stat: { value: String(n), label: 'GOALS' },
        })),
      };
      await writeServeData(rootDir, f1.board, f1.insights, ov1);

      const loadDone = waitForLoadResponses(page);
      await page.clock.runFor(600); // t=60,100ms: next() starts wipe + 480ms tShow, load() refreshes with new seq
      await loadDone;

      const immediate = await measureStage(page);
      assert.deepEqual(immediate.visible, ['hero']);
      assert.deepEqual(immediate.active, ['hero']);
      assert.deepEqual(immediate.out, []);
      assert.equal(immediate.wipe, '');
      assert.match(immediate.countdownText, /^\d{2}:\d{2}:\d{2}$/);
      assert.equal(immediate.seq[1], 'stories');

      // Advance past stale 480ms show and 1100ms wipe timers: panel 0 must remain the sole visible panel.
      await page.clock.runFor(1_800);
      const settled = await measureStage(page);
      assert.deepEqual(settled.visible, ['hero']);
      assert.deepEqual(settled.active, ['hero']);
      assert.deepEqual(settled.out, []);
      assert.equal(settled.wipe, '');

      // Next scheduled dwell must still rotate cleanly onto the refreshed stories panel.
      await page.clock.runFor(11_000);
      const rotated = await measureStage(page);
      assert.deepEqual(rotated.visible, ['stories']);
      assert.deepEqual(rotated.active, ['stories']);
      assert.deepEqual(rotated.out, []);
      assert.deepEqual(errors, []);
      await page.close();
    }

    // 2. Same-sequence refresh on countdown panel (and during 60s collision) keeps countdown populated and clears wipe.
    {
      const f0 = makeFixture(baseNow);
      // 5 panels (drop tix by making game away) -> 5 * 12s = 60s so t=60s lands right back on hero!
      f0.board.upcoming[0].home = false;
      f0.board.next_game.home = false;
      await writeServeData(rootDir, f0.board, f0.insights, null);

      const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } });
      const errors = [];
      page.on('pageerror', err => errors.push(err.message));
      await page.route('https://**/*', route => route.abort());
      await page.clock.install({ time: new Date(baseNow) });
      await page.goto(`${baseUrl}/designs/hybrid/index.html`);
      await page.waitForSelector('#stage .panel.active[data-key="hero"]');

      // 6 panels (away: hero,tape,mhl,standings,leaders,stories -> 6*12s=72s).
      // Panel 0 (hero) is active from t=288s..300s, so t=300s (5*60s) collides load() + next() right on hero!
      await page.clock.runFor(299_500);
      const beforeCd = await measureStage(page);
      assert.deepEqual(beforeCd.active, ['hero']);
      assert.match(beforeCd.countdownText, /^\d{2}:\d{2}:\d{2}$/);

      const t5 = '2026-12-12T16:25:00-04:00';
      const f5 = makeFixture(t5, '15-6-1-0');
      f5.board.upcoming[0].home = false;
      f5.board.next_game.home = false;
      await writeServeData(rootDir, f5.board, f5.insights, null);

      const loadDone = waitForLoadResponses(page);
      await page.clock.runFor(600); // t=300,100ms: load() and next() collide while hero is active
      await loadDone;

      const afterCd = await measureStage(page);
      assert.deepEqual(afterCd.visible, ['hero']);
      assert.deepEqual(afterCd.active, ['hero']);
      assert.deepEqual(afterCd.out, []);
      assert.equal(afterCd.wipe, '');
      assert.match(afterCd.countdownText, /^\d{2}:\d{2}:\d{2}$/);
      assert.match(afterCd.bugRec, /15-6-1-0/);

      // Past stale 480ms/1100ms timers: hero remains the sole visible panel with ticking countdown.
      await page.clock.runFor(1_500);
      const settledCd = await measureStage(page);
      assert.deepEqual(settledCd.visible, ['hero']);
      assert.equal(settledCd.wipe, '');
      assert.notEqual(settledCd.countdownText, afterCd.countdownText);
      assert.deepEqual(errors, []);
      await page.close();
    }

    // 3. Same-sequence fresh overnight storyline revision while viewing stories does not crash and advances cleanly.
    {
      const f0 = makeFixture(baseNow);
      const rev = revision(f0.board);
      const makeOvernight = (genAt, prefix, count) => ({
        game_id: f0.board.season_results[0].id,
        revision: rev,
        generated_at: genAt,
        items: Array.from({ length: count }, (_, i) => ({
          id: `${prefix}-${i + 1}`,
          kind: 'STORYLINE',
          priority: i + 1,
          headline: `${prefix} Story ${i + 1}`,
          detail: 'Verified overnight detail.',
          valid_until: '2026-12-14T00:00:00-04:00',
          stat: { value: String(i + 1), label: 'GOALS' },
        })),
      });
      // 12 items = 4 pages = 48s dwell on stories (t=12.5s..60.5s), so t=60s hits while stories is active!
      await writeServeData(rootDir, f0.board, f0.insights, makeOvernight(baseNow, 'Rev1', 12));

      const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } });
      const errors = [];
      page.on('pageerror', err => errors.push(err.message));
      await page.route('https://**/*', route => route.abort());
      await page.clock.install({ time: new Date(baseNow) });
      await page.goto(`${baseUrl}/designs/hybrid/index.html`);
      await page.waitForSelector('#stage .panel.active[data-key="hero"]');

      await page.clock.runFor(59_500);
      const onStories = await measureStage(page);
      assert.deepEqual(onStories.active, ['stories']);

      const t1 = '2026-12-12T16:21:00-04:00';
      const f1 = makeFixture(t1);
      await writeServeData(rootDir, f1.board, f1.insights, makeOvernight(t1, 'Rev2', 4));

      const loadDone = waitForLoadResponses(page);
      await page.clock.runFor(600);
      await loadDone;

      const afterFresh = await measureStage(page);
      assert.deepEqual(errors, []);
      assert.deepEqual(afterFresh.visible, ['stories']);
      assert.deepEqual(afterFresh.active, ['stories']);
      assert.equal(afterFresh.wipe, '');
      const page0Text = await page.locator('#stage .panel.active[data-key="stories"]').textContent();
      assert.match(page0Text, /Rev2 Story 1/);

      // Next dwell advances to Rev2 page 2 (Rev2 Story 4).
      await page.clock.runFor(12_600);
      const page1Text = await page.locator('#stage .panel.active[data-key="stories"]').textContent();
      assert.match(page1Text, /Rev2 Story 4/);
      assert.deepEqual(errors, []);
      await page.close();
    }

    // 4. Out-of-order overlapping load() fetches ignore stale earlier responses.
    {
      const f0 = makeFixture(baseNow, '14-6-1-0');
      await writeServeData(rootDir, f0.board, f0.insights, null);

      const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } });
      const errors = [];
      page.on('pageerror', err => errors.push(err.message));
      await page.route('https://**/*', route => route.abort());

      let boardReqCount = 0;
      let releaseStaleReq;
      const staleReqHeld = new Promise(resolve => { releaseStaleReq = resolve; });
      let staleReqStarted;
      const waitStaleStarted = new Promise(resolve => { staleReqStarted = resolve; });

      await page.route('**/data/board.json*', async route => {
        boardReqCount++;
        if (boardReqCount === 2) {
          // Hold the 60s refresh (stale record 15-6-1-0) until AFTER the 120s refresh (newer record 16-6-1-0) finishes!
          const staleBody = JSON.stringify(makeFixture('2026-12-12T16:21:00-04:00', '15-6-1-0').board);
          staleReqStarted();
          await staleReqHeld;
          return route.fulfill({ body: staleBody, contentType: 'application/json' });
        }
        return route.continue();
      });

      await page.clock.install({ time: new Date(baseNow) });
      await page.goto(`${baseUrl}/designs/hybrid/index.html`);
      await page.waitForSelector('#stage .panel.active[data-key="hero"]');

      // Trigger req #2 at t=60s (held in flight).
      await page.clock.runFor(60_100);
      await waitStaleStarted;

      // Write newer req #3 data (16-6-1-0) and advance to t=120s so req #3 completes first.
      const fNewer = makeFixture('2026-12-12T16:22:00-04:00', '16-6-1-0');
      await writeServeData(rootDir, fNewer.board, fNewer.insights, null);
      const newerDone = waitForLoadResponses(page);
      await page.clock.runFor(60_000);
      await newerDone;

      const afterNewer = await measureStage(page);
      assert.match(afterNewer.bugRec, /16-6-1-0/);
      assert.equal(afterNewer.visible.length, 1);

      // Now release stale req #2; it must NOT overwrite req #3's newer record or overlap panels!
      releaseStaleReq();
      await page.evaluate(() => Promise.resolve().then(() => Promise.resolve()).then(() => Promise.resolve()));
      await page.clock.runFor(500);

      const afterStaleResolved = await measureStage(page);
      assert.match(afterStaleResolved.bugRec, /16-6-1-0/);
      assert.equal(afterStaleResolved.visible.length, 1);
      assert.equal(afterStaleResolved.active.length, 1);
      assert.deepEqual(afterStaleResolved.out, []);
      assert.deepEqual(errors, []);
      await page.close();
    }

    // 5. Home-game standings refresh + 18:00 ticket-pickup cutoff mid-transition drops tix cleanly with one visible panel.
    {
      const preCutoff = '2026-12-12T17:58:00-04:00';
      const f0 = makeFixture(preCutoff);
      await writeServeData(rootDir, f0.board, f0.insights, null);

      const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } });
      const errors = [];
      page.on('pageerror', err => errors.push(err.message));
      await page.route('https://**/*', route => route.abort());
      await page.clock.install({ time: new Date(preCutoff) });
      await page.goto(`${baseUrl}/designs/hybrid/index.html`);
      await page.waitForSelector('#stage .panel.active[data-key="hero"]');

      // 7 panels: hero(0), tix(1), tape(2), mhl(3), standings(4), leaders(5), stories(6).
      // Advance to t=59,500ms -> panel 4 (standings) is active with 6 rows.
      await page.clock.runFor(59_500);
      const onStandings = await measureStage(page);
      assert.deepEqual(onStandings.active, ['standings']);
      assert.equal(onStandings.seq.includes('tix'), true);
      assert.equal(await page.locator('#stage .panel.active .tr1').count(), 6);

      // Same-seq refresh collides with 60s transition while standings is active.
      const f1 = makeFixture('2026-12-12T17:59:00-04:00');
      await writeServeData(rootDir, f1.board, f1.insights, null);
      const load1 = waitForLoadResponses(page);
      await page.clock.runFor(600);
      await load1;
      const afterStandingsRefresh = await measureStage(page);
      assert.deepEqual(afterStandingsRefresh.visible, ['standings']);
      assert.deepEqual(afterStandingsRefresh.active, ['standings']);
      assert.deepEqual(afterStandingsRefresh.out, []);
      assert.equal(afterStandingsRefresh.wipe, '');
      assert.equal(await page.locator('#stage .panel.active .tr1').count(), 6);

      // Advance to 18:00:00 (pickup cutoff = puck drop 19:00 - 1h): tix drops from seq mid-transition!
      const f2 = makeFixture('2026-12-12T18:00:00-04:00');
      await writeServeData(rootDir, f2.board, f2.insights, null);
      const load2 = waitForLoadResponses(page);
      await page.clock.runFor(60_000);
      await load2;

      const afterCutoff = await measureStage(page);
      assert.deepEqual(afterCutoff.visible, ['hero']);
      assert.deepEqual(afterCutoff.active, ['hero']);
      assert.deepEqual(afterCutoff.out, []);
      assert.equal(afterCutoff.wipe, '');
      assert.equal(afterCutoff.seq.includes('tix'), false);

      // Verify stale timers do not disturb hero after 1800ms.
      await page.clock.runFor(1_800);
      const settledCutoff = await measureStage(page);
      assert.deepEqual(settledCutoff.visible, ['hero']);
      assert.equal(settledCutoff.wipe, '');
      assert.deepEqual(errors, []);
      await page.close();
    }
  } finally {
    if (browser) await browser.close();
    if (proc) proc.kill('SIGTERM');
    await fs.rm(rootDir, { recursive: true, force: true });
  }
});
