import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';
import { buildItems } from '../bakeoff/build_insights.mjs';
import { birthdateFields } from '../scripts/birth_year.mjs';
import { buildEdition, editionContentHash, validateEdition } from '../scripts/build_gazette.mjs';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

function makeFixtureBoard(overrides = {}) {
  const generated_at = '2026-12-10T18:00:00Z';
  const base = {
    generated_at,
    season: '2026-27',
    team: {
      id: 1,
      name: 'Amherst Ramblers',
      abbr: 'AMH',
      nickname: 'Ramblers',
      city: 'Amherst',
      division: 'Eastlink South',
      logo_url: 'https://assets.leaguestat.com/mhl/logos/1.jpg',
    },
    next_game: {
      id: 5200,
      start_iso: '2026-12-10T19:00:00-04:00',
      home: true,
      venue: 'Amherst Stadium',
      status: '7:00 PM',
      tickets_url: 'https://example.com/tickets',
      flo_url: 'https://example.com/flo',
      opponent: {
        id: 2,
        name: 'Truro Bearcats',
        abbr: 'TRU',
        nickname: 'Bearcats',
        division: 'Eastlink South',
        logo_url: 'https://assets.leaguestat.com/mhl/logos/2.jpg',
        record: { overall: '16-8-1-0', last10: '7-3-0-0', streak: '2-0-0-0' },
        pp: { power_plays: 80, power_play_goals: 18, percentage: 22.5 },
        pk: { times_short_handed: 75, power_play_goals_against: 15, percentage: 80.0 },
        leading_scorers: [
          { id: 901, name: 'Antoine Fontaine', number: 17, g: 14, a: 20, pts: 34, headshot_url: null },
        ],
        goalies: [
          { id: 902, name: 'Alex Montoya', number: 29, gp: 12, w: 8, l: 4, otl: 0, sv_pct: 0.912, gaa: 2.65, so: 1 },
        ],
        goalie_starts_last5: [
          { date: '2026-12-06', game_id: 5190, id: 902, name: 'Alex Montoya', sa: 30, ga: 2 },
          { date: '2026-12-04', game_id: 5185, id: 902, name: 'Alex Montoya', sa: 28, ga: 1 },
        ],
      },
      h2h_this_season: [
        { id: 5050, date: '2026-09-20', home: true, score: { for: 1, against: 4 }, result: 'L', ot_so: null, attendance: 680 },
        { id: 5100, date: '2026-11-15', home: false, score: { for: 4, against: 2 }, result: 'W', ot_so: null, attendance: 910 },
      ],
      h2h_last_season: [],
      official_starters: { home: null, away: null },
    },
    upcoming: [
      { id: 5200, start_iso: '2026-12-10T19:00:00-04:00', home: true, venue: 'Amherst Stadium', opp: { id: 2, name: 'Truro Bearcats', abbr: 'TRU', logo_url: null } },
      { id: 5205, start_iso: '2026-12-12T19:00:00-04:00', home: false, venue: 'RECC', opp: { id: 3, name: 'Valley Wildcats', abbr: 'VAL', logo_url: null } },
    ],
    recent: [
      {
        id: 5180,
        date: '2026-12-06',
        start_iso: '2026-12-06T19:00:00-04:00',
        home: true,
        venue: 'Amherst Stadium',
        status: 'Final',
        final: true,
        result: 'W',
        ot_so: null,
        score: { for: 5, against: 2 },
        attendance: 742,
        opp: { id: 3, name: 'Valley Wildcats', abbr: 'VAL', logo_url: null },
        scorers: [
          { team: 'AMH', mine: true, period: '1st', time: '04:12', scorer: 'Alex Testa', scorer_id: 9001, assists: ['Zach Wheeler'], pp: true, sh: false, en: false, gwg: false },
          { team: 'AMH', mine: true, period: '2nd', time: '11:40', scorer: 'Pat Fixter', scorer_id: 9003, assists: [], pp: false, sh: false, en: false, gwg: true },
        ],
        goals: [
          { team: 'AMH', mine: true, period: '1st', time: '04:12', scorer: 'Alex Testa', scorer_id: 9001, assists: ['Zach Wheeler'], pp: true, sh: false, en: false, gwg: false },
          { team: 'AMH', mine: true, period: '2nd', time: '11:40', scorer: 'Pat Fixter', scorer_id: 9003, assists: [], pp: false, sh: false, en: false, gwg: true },
        ],
        three_stars: [
          { star: 1, name: 'Alex Testa', number: 19, team: 'AMH', id: 9001, line: '1G 2A' },
          { star: 2, name: 'Pat Fixter', number: 9, team: 'AMH', id: 9003, line: '1G 0A' },
          { star: 3, name: 'Robin Sampleton', number: 29, team: 'AMH', id: 9004, line: '29 saves' },
        ],
        shots: { for: 38, against: 31 },
        pp: { for: '2/4', against: '0/3' },
        pim: { for: 8, against: 12 },
        starting_goalie: {
          for: { id: 9004, name: 'Robin Sampleton', sa: 31, ga: 2, sv: 29, toi: '60:00' },
          against: { id: 910, name: 'Sam Porter', sa: 38, ga: 5, sv: 33, toi: '60:00' },
        },
      },
    ],
    season_results: [],
    standings: {
      divisions: [
        {
          name: 'Eastlink South',
          rows: [
            { rank: 1, team: 'Truro Bearcats', abbr: 'TRU', team_id: 2, logo_url: null, is_ramblers: false, gp: 25, w: 16, l: 8, otl: 1, sol: 0, pts: 33, diff: 18, streak: '2-0-0-0', last10: '7-3-0-0', pp_pct: 22.5, pk_pct: 80.0, pp: '18/80' },
            { rank: 2, team: 'Amherst Ramblers', abbr: 'AMH', team_id: 1, logo_url: null, is_ramblers: true, gp: 25, w: 15, l: 8, otl: 1, sol: 1, pts: 32, diff: 14, streak: '3-0-0-0', last10: '6-3-1-0', pp_pct: 26.4, pk_pct: 79.1, pp: '24/91' },
            { rank: 3, team: 'Valley Wildcats', abbr: 'VAL', team_id: 3, logo_url: null, is_ramblers: false, gp: 25, w: 13, l: 10, otl: 2, sol: 0, pts: 28, diff: 2, streak: '0-2-0-0', last10: '5-4-1-0', pp_pct: 19.0, pk_pct: 78.0, pp: '15/79' },
            { rank: 4, team: 'Pictou County Crushers', abbr: 'PCC', team_id: 4, logo_url: null, is_ramblers: false, gp: 25, w: 12, l: 11, otl: 1, sol: 1, pts: 26, diff: -3, streak: '1-0-0-0', last10: '5-5-0-0', pp_pct: 18.6, pk_pct: 77.5, pp: '18/97' },
            { rank: 5, team: 'Yarmouth Mariners', abbr: 'YAR', team_id: 5, logo_url: null, is_ramblers: false, gp: 25, w: 10, l: 13, otl: 1, sol: 1, pts: 22, diff: -11, streak: '0-1-0-0', last10: '4-5-1-0', pp_pct: 16.0, pk_pct: 75.0, pp: '12/75' },
          ],
        },
      ],
      playoff_format: 'Top 4 teams in each division qualify for playoffs.',
    },
    team_stats: {
      record: '15-8-1-1',
      gp: 25,
      pts: 32,
      division_rank: 2,
      home: '9-3-0-1',
      away: '6-5-1-0',
      gf_pg: 3.68,
      ga_pg: 3.12,
      pp_pct: 26.4,
      pk_pct: 79.1,
      league_ranks: { gf: 2, ga: 6, pp_pct: 1, pk_pct: 7, of_teams: 12 },
    },
    skaters: [
      {
        id: 9001,
        name: 'Alex Testa',
        number: 19,
        pos: 'C',
        age: 25,
        birthdate: 'Jan 5, 2001',
        hometown: 'Bedford, NS',
        rookie: false,
        headshot_url: 'https://assets.leaguestat.com/mhl/240x240/9001.jpg',
        gp: 25,
        g: 15,
        a: 18,
        pts: 33,
        ppg: 1.32,
        pp_goals: 6,
        last5: [
          { game_id: 5180, date: '2026-12-06', home: true, opp: 'VAL', g: 1, a: 2, pts: 3, pim: 0 },
          { game_id: 5175, date: '2026-12-04', home: false, opp: 'PCC', g: 1, a: 1, pts: 2, pim: 2 },
          { game_id: 5170, date: '2026-12-01', home: true, opp: 'YAR', g: 1, a: 0, pts: 1, pim: 0 },
        ],
        career: { gp: 112, g: 55, a: 68, pts: 123 },
      },
      {
        id: 9002,
        name: 'Sam Mockford',
        number: 13,
        pos: 'F',
        age: 25,
        birthdate: 'Feb 6, 2001',
        hometown: "St. John's, NL",
        rookie: false,
        headshot_url: null,
        gp: 25,
        g: 13,
        a: 10,
        pts: 23,
        ppg: 0.92,
        pp_goals: 3,
        last5: [],
        career: { gp: 97, g: 31, a: 33, pts: 64 },
      },
      {
        id: 9003,
        name: 'Pat Fixter',
        number: 9,
        pos: 'LW',
        age: 25,
        birthdate: 'Mar 7, 2001',
        hometown: 'Quispamsis, NB',
        rookie: true,
        headshot_url: null,
        gp: 25,
        g: 9,
        a: 9,
        pts: 18,
        ppg: 0.72,
        pp_goals: 1,
        last5: [],
        career: { gp: 25, g: 9, a: 9, pts: 18 },
      },
    ],
    goalies: [
      {
        id: 9004,
        name: 'Robin Sampleton',
        number: 29,
        hometown: 'Amherst, NS',
        headshot_url: null,
        gp: 16,
        gs: 15,
        w: 10,
        l: 4,
        otl: 1,
        sol: 0,
        sv_pct: 0.916,
        gaa: 2.71,
        so: 2,
        last_start_date: '2026-12-06',
        recent_games: [
          { game_id: 5180, date: '2026-12-06', home: true, opp: 'VAL', dec: 'W', ga: 2, sa: 31, sv: 29, started: true },
        ],
      },
    ],
    league_leaders: {
      points: [{ id: 9001, name: 'Alex Testa', team: 'AMH', pts: 33 }],
      goals: [{ id: 9001, name: 'Alex Testa', team: 'AMH', g: 15 }],
      assists: [],
      ramblers_ranks: {
        points: [{ id: 9001, rank: 4 }],
        goals: [{ id: 9001, rank: 12 }],
        assists: [],
      },
    },
    milestones_near: [
      { id: 9002, name: 'Sam Mockford', number: 13, stat: 'career MHL games', current: 97, milestone: 100, needs: 3, scope: 'MHL regular season' },
      { id: 9003, name: 'Pat Fixter', number: 9, stat: 'career MHL goals', current: 9, milestone: 10, needs: 1, scope: 'MHL regular season' },
    ],
    streaks: { goal_streaks: [], point_streaks: [], ramblers: [], team_streaks: [] },
    copyright: 'Official statistics provided by Maritime Hockey League. Powered by HockeyTech.com',
  };
  base.season_results = [...base.recent];
  return Object.assign(base, overrides);
}

test('buildEdition enforces goalie rule, notability gate, and milestone game units', () => {
  const board = makeFixtureBoard();
  const edition = buildEdition(board, null, { builtAt: '2026-12-10T18:05:00Z' });

  assert.equal(edition.schema_version, 1);
  assert.equal(edition.content_hash, editionContentHash(edition));
  assert.equal(edition.lead.mode, 'recap');
  assert.match(edition.lead.headline, /Ramblers roll past Valley, 5\u2060–\u20602/);
  assert.match(edition.next_game.h2h_summary, /1\u2060–\u20601 · Last met Nov 15: W 4\u2060–\u20602/);

  // Goalie rule: null official_starters -> Starter TBA, never projected
  assert.equal(edition.next_game.starters_official, null);
  assert.equal(edition.next_game.starters_label, 'Starter TBA');
  assert.match(edition.next_game.opponent_goalie_history.label, /history only/i);

  // Notability gate: 4th in MHL points kept (<=10), 12th in MHL goals dropped (>10)
  assert.equal(edition.leaders.spotlight.notable_rank_line, '4th in MHL points');
  // Team numbers: 2nd in GF and 1st in PP kept (<=3), 6th in GA and 7th in PK dropped (>3)
  const byLabel = new Map(edition.standings.team_numbers.map((x) => [x.label, x]));
  assert.equal(byLabel.get('Goals For / Game').badge, '2nd of 12');
  assert.equal(byLabel.get('Power Play').badge, '1st of 12');
  assert.equal(byLabel.get('Goals Against / Game').badge, null);
  assert.equal(byLabel.get('Penalty Kill').badge, null);

  // Milestone unit fix: career MHL games must say "games", never "points"
  const mockfordMilestone = edition.leaders.milestones.find((m) => m.id === 9002);
  assert.equal(mockfordMilestone.summary, '3 games from 100 career MHL games');
  const mockfordStory = buildItems(board).items.find((i) => i.id === 'milestone-9002');
  assert.match(mockfordStory.headline, /3 games shy of 100 career MHL games/);
  assert.equal(mockfordStory.stat.label, 'games to 100');
});

test('buildEdition shows official starters with source only when published, and rejects forecast phrases', () => {
  const board = makeFixtureBoard();
  board.next_game.official_starters = {
    home: { id: 9004, name: 'Robin Sampleton', number: 29, source: 'statviewfeed gameSummary' },
    away: { id: 902, name: 'Alex Montoya', number: 29, source: 'statviewfeed gameSummary' },
  };
  const edition = buildEdition(board, null, { builtAt: '2026-12-10T18:05:00Z' });
  assert.equal(edition.next_game.starters_official.home.name, 'Robin Sampleton');
  assert.equal(edition.next_game.starters_official.home.source, 'statviewfeed gameSummary');
  assert.match(edition.next_game.starters_label, /Official game-sheet starters: Alex Montoya \(away\) · Robin Sampleton \(home\)/);

  // Mutating copy to violate goalie rule or individual player negativity must fail validation
  const badGoalie = structuredClone(edition);
  badGoalie.lead.note = 'Robin Sampleton is expected to start tonight.';
  assert.ok(validateEdition(badGoalie, board).some((e) => /forecast/.test(e)));

  const badNeg = structuredClone(edition);
  badNeg.lead.deck = 'Alex Testa is in a scoring slump.';
  assert.ok(validateEdition(badNeg, board).some((e) => /negative wording/.test(e)));
});

test('buildEdition promotes next unplayed game when next_game is Unofficial Final and dedupes conflicting player streaks', () => {
  const board = makeFixtureBoard();
  board.next_game.status = 'Unofficial Final';
  board.upcoming = [
    { id: 5200, start_iso: '2026-12-10T19:00:00-04:00', home: true, status: 'Unofficial Final', venue: 'Amherst Stadium', opp: { id: 2, name: 'Truro Bearcats', abbr: 'TRU', logo_url: null } },
    { id: 5205, start_iso: '2026-12-12T19:00:00-04:00', home: false, status: '7:00 PM', venue: 'RECC', opp: { id: 3, name: 'Valley Wildcats', abbr: 'VAL', logo_url: null } },
  ];
  const syntheticInsights = {
    generated_at: board.generated_at,
    source_generated_at: board.generated_at,
    items: [
      {
        id: 'active-points-9001', kind: 'streak', priority: 2,
        headline: 'Testa has a point in 5 straight', detail: 'Active run through Dec 10.',
        stat: { value: '5', label: 'game point streak' }, player_id: 9001, team_id: 1,
        headshot_url: null, valid_until: null, confidence: 'fact', sources: ['board.json:skaters[id=9001].last5'],
      },
      {
        id: 'streak-points-9001', kind: 'streak', priority: 3,
        headline: 'Testa has had a point in 8 straight', detail: 'Nov 7 to now: 6 goals and 11 assists.',
        stat: { value: '8', label: 'game point streak' }, player_id: 9001, team_id: 1,
        headshot_url: null, valid_until: null, confidence: 'fact', sources: ['board.json:streaks'],
      },
    ],
  };
  const edition = buildEdition(board, syntheticInsights, { builtAt: '2026-12-11T02:05:00Z' });

  assert.ok(edition.pending_final);
  assert.match(edition.pending_final.notice, /Official box score pending.*Unofficial Final/);
  assert.equal(edition.next_game.id, 5205);
  assert.equal(edition.next_game.opponent.abbr, 'VAL');
  assert.equal(edition.next_game.starters_label, 'Starter TBA');
  assert.equal(edition.upcoming.some((g) => g.id === 5200), false);

  // Conflicting last5 active-points-9001 suppressed in favor of longer streak-points-9001
  assert.equal(edition.storylines.some((s) => s.id === 'active-points-9001'), false);
  assert.equal(edition.storylines.some((s) => s.id === 'streak-points-9001'), true);
});

test('the public edition leaves out birthdays and exact ages that the private board shows', () => {
  const board = makeFixtureBoard();
  board.skaters[2].birthdate = 'Dec 12, 2001'; // two days after the snapshot
  const privateInsights = buildItems(board);
  assert.ok(privateInsights.items.some((i) => i.id === 'birthdays'));
  assert.match(privateInsights.items.find((i) => i.id === 'rookie-9003').headline, /^25-year-old rookie Fixter/);

  const edition = buildEdition(board, null, { builtAt: '2026-12-10T18:05:00Z' });
  assert.equal(edition.storylines.find((s) => s.id === 'rookie-9003').headline, 'Rookie Fixter has 18 points');
  assert.deepEqual(birthdateFields(edition), []);
  assert.deepEqual(birthdateFields(buildEdition(board, privateInsights, { builtAt: '2026-12-10T18:05:00Z' })), []);
});

test('build_gazette CLI writes atomically and stays idempotent across different snapshot timestamps', () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'gazette-test-'));
  try {
    const boardPath = path.join(tmp, 'board.json');
    const outPath = path.join(tmp, 'edition.json');
    const b1 = makeFixtureBoard({ generated_at: '2026-12-10T18:00:00Z' });
    fs.writeFileSync(boardPath, JSON.stringify(b1));

    execFileSync(process.execPath, [path.join(ROOT, 'scripts', 'build_gazette.mjs'), '--board', boardPath, '--out', outPath]);
    const first = fs.readFileSync(outPath, 'utf8');
    const firstBuiltAt = JSON.parse(first).built_at;

    // Different generated_at timestamp, identical game/standings/storylines -> must not rewrite
    const b2 = makeFixtureBoard({ generated_at: '2026-12-10T18:30:00Z' });
    fs.writeFileSync(boardPath, JSON.stringify(b2));
    execFileSync(process.execPath, [path.join(ROOT, 'scripts', 'build_gazette.mjs'), '--board', boardPath, '--out', outPath]);
    const second = fs.readFileSync(outPath, 'utf8');
    assert.equal(second, first);
    assert.equal(JSON.parse(second).built_at, firstBuiltAt);
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test('committed gazette/data/edition.json is valid and free of junk tokens', () => {
  const edPath = path.join(ROOT, 'gazette', 'data', 'edition.json');
  const raw = fs.readFileSync(edPath, 'utf8');
  const ed = JSON.parse(raw);
  assert.equal(ed.schema_version, 1);
  assert.equal(ed.content_hash, editionContentHash(ed));
  assert.ok(ed.storylines.length > 0);
  assert.doesNotMatch(raw, /\bNaN\b|\[object Object\]/);
});

function startStaticServer(rootDir) {
  const types = {
    '.html': 'text/html; charset=utf-8',
    '.css': 'text/css; charset=utf-8',
    '.js': 'text/javascript; charset=utf-8',
    '.json': 'application/json; charset=utf-8',
    '.svg': 'image/svg+xml',
    '.png': 'image/png',
    '.jpg': 'image/jpeg',
  };
  const server = http.createServer((req, res) => {
    const reqPath = new URL(req.url, 'http://127.0.0.1').pathname;
    const rel = reqPath.endsWith('/') ? `${reqPath}index.html` : reqPath;
    const filePath = path.resolve(rootDir, `.${rel}`);
    if (!filePath.startsWith(rootDir) || !fs.existsSync(filePath) || fs.statSync(filePath).isDirectory()) {
      res.writeHead(404);
      res.end('Not found');
      return;
    }
    const ext = path.extname(filePath).toLowerCase();
    res.writeHead(200, { 'Content-Type': types[ext] || 'application/octet-stream' });
    fs.createReadStream(filePath).pipe(res);
  });
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      resolve({ server, url: `http://127.0.0.1:${port}` });
    });
  });
}

test('Gazette web page renders cleanly on desktop & mobile, filters topics, and expires stale stories', async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'gazette-web-'));
  const fixtureBoard = makeFixtureBoard();
  const fixtureEdition = buildEdition(fixtureBoard, null, { builtAt: '2026-12-10T18:05:00Z' });
  fixtureEdition.storylines.unshift({
    id: 'expiring-story',
    kind: 'matchup',
    category: 'matchup',
    priority: 1,
    headline: 'Tonight only matchup note',
    detail: 'Valid only before puck drop.',
    stat: { value: '1', label: 'tonight' },
    player_id: null,
    team_id: 1,
    headshot_url: null,
    valid_until: '2026-12-10T23:00:00Z',
    confidence: 'fact',
    sources: ['board.json:next_game'],
  });
  const fixturePath = path.join(tmp, 'fixture-edition.json');
  fs.writeFileSync(fixturePath, JSON.stringify(fixtureEdition));

  const { server, url } = await startStaticServer(ROOT);
  const chromePath = process.env.BOARD_BROWSER || ['/usr/bin/google-chrome', '/usr/bin/google-chrome-stable', '/opt/google/chrome/chrome'].find((p) => fs.existsSync(p));
  const browser = await chromium.launch({ executablePath: chromePath || undefined });
  try {
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    // Serve fixture JSON cleanly and stub external images/fonts so test is 100% offline-deterministic.
    await context.route('**/fixture-edition.json', (route) =>
      route.fulfill({ status: 200, contentType: 'application/json', body: fs.readFileSync(fixturePath, 'utf8') })
    );
    await context.route(/^https:\/\//, (route) => route.abort());

    const page = await context.newPage();
    const pageErrors = [];
    page.on('pageerror', (err) => pageErrors.push(err.message));

    // 1. Desktop render before valid_until expiry (game day)
    await page.goto(`${url}/gazette/?data=/fixture-edition.json&now=2026-12-10T18:30:00Z`, { waitUntil: 'networkidle' });
    await page.waitForSelector('#story-grid .story-card');

    assert.equal(pageErrors.length, 0);
    assert.match(await page.textContent('#lead-headline'), /Ramblers roll past Valley, 5\u2060–\u20602/);
    assert.equal(await page.textContent('#next-starters-line'), 'Starter TBA');
    assert.equal(await page.isVisible('#next-pill'), true);
    assert.match(await page.textContent('#story-grid'), /Tonight only matchup note/);
    assert.match(await page.textContent('#foot-copyright'), /Maritime Hockey League/);

    const desktopOverflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
    assert.ok(desktopOverflow <= 0, `Desktop viewport should not overflow horizontally (got ${desktopOverflow}px)`);

    // 2. Topic filtering works and updates aria-pressed
    const totalCards = await page.locator('#story-grid .story-card').count();
    await page.click('#story-filters button[data-filter="streaks"]');
    assert.equal(await page.getAttribute('#story-filters button[data-filter="streaks"]', 'aria-pressed'), 'true');
    assert.equal(await page.getAttribute('#story-filters button[data-filter="all"]', 'aria-pressed'), 'false');
    const streakCards = await page.locator('#story-grid .story-card').count();
    assert.ok(streakCards > 0 && streakCards < totalCards);

    // 3. Expired storylines drop after valid_until
    await page.goto(`${url}/gazette/?data=/fixture-edition.json&now=2026-12-11T12:00:00Z`, { waitUntil: 'networkidle' });
    await page.waitForSelector('#story-grid .story-card');
    assert.doesNotMatch(await page.textContent('#story-grid'), /Tonight only matchup note/);
    assert.equal(await page.isVisible('#next-pill'), false);

    // 4. Mobile viewport (390x844) has zero horizontal overflow
    await page.setViewportSize({ width: 390, height: 844 });
    const mobileOverflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
    assert.ok(mobileOverflow <= 0, `Mobile viewport should not overflow horizontally (got ${mobileOverflow}px)`);

    // 5. Unsafe schemes in tickets/flo URLs are rejected and cross-origin ?data= is ignored
    const unsafeEdition = structuredClone(fixtureEdition);
    unsafeEdition.next_game.tickets_url = 'javascript:alert(1)';
    unsafeEdition.next_game.flo_url = 'data:text/html,<h1>x</h1>';
    unsafeEdition.pending_final = { notice: 'Official box score pending for tonight.' };
    await context.route('**/unsafe-edition.json', (route) =>
      route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(unsafeEdition) })
    );
    await page.goto(`${url}/gazette/?data=/unsafe-edition.json&now=2026-12-10T18:30:00Z`, { waitUntil: 'networkidle' });
    assert.equal(await page.isVisible('#next-tickets'), false);
    assert.equal(await page.isVisible('#next-flo'), false);
    assert.equal(await page.getAttribute('#next-tickets', 'href'), null);
    assert.equal(await page.isVisible('#status-banner'), true);
    assert.match(await page.textContent('#status-banner'), /Official box score pending/);

    let crossOriginHit = false;
    await context.route('https://evil.example/**', (route) => {
      crossOriginHit = true;
      return route.abort();
    });
    await page.goto(`${url}/gazette/?data=https://evil.example/pwn.json`, { waitUntil: 'networkidle' });
    assert.equal(crossOriginHit, false, 'Cross-origin ?data= URL must never be fetched');

    // 6. Missing data file shows editorial fallback banner without pageerror
    await page.goto(`${url}/gazette/?data=/gazette/data/does-not-exist.json`, { waitUntil: 'networkidle' });
    assert.equal(await page.isVisible('#status-banner'), true);
    assert.equal(pageErrors.length, 0);
  } finally {
    await browser.close();
    server.close();
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});
