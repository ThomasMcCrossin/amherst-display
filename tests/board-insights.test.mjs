import assert from 'node:assert/strict';
import test from 'node:test';
import { buildItems, selfTest, validate } from '../bakeoff/build_insights.mjs';

const generated_at = '2027-01-01T20:00:00.000Z';

function makeMidSeasonFixture() {
  const skaters = [
    { id: 101, name: 'Coen Miller', number: 16, pos: 'LW', age: 20, birthdate: 'Feb 27, 2006', hometown: 'Bedford, NS', rookie: false, gp: 12, g: 8, a: 7, pts: 15, career: { gp: 90, g: 40, a: 45, pts: 85 }, last5: [{ game_id: 12, date: '2026-12-30', home: true, opp: 'YAR', g: 2, a: 1, pts: 3 }] },
    { id: 102, name: 'Brock Lyons', number: 9, pos: 'C', age: 17, birthdate: 'Jun 12, 2009', hometown: 'Quispamsis, NB', rookie: true, gp: 12, g: 7, a: 5, pts: 12, career: { gp: 12, g: 7, a: 5, pts: 12 }, last5: [{ game_id: 11, date: '2026-12-28', home: true, opp: 'VAL', g: 3, a: 1, pts: 4 }] },
    { id: 103, name: 'Zach Wheeler', number: 11, pos: 'RW', age: 19, birthdate: 'Apr  3, 2007', hometown: 'Truro, NS', rookie: false, gp: 12, g: 5, a: 5, pts: 10, career: { gp: 40, g: 15, a: 20, pts: 35 }, last5: [] },
    { id: 104, name: 'Elliot Wright', number: 14, pos: 'C', age: 19, birthdate: 'Aug  8, 2007', hometown: 'Halifax, NS', rookie: false, gp: 12, g: 4, a: 4, pts: 8, career: { gp: 30, g: 10, a: 12, pts: 22 }, last5: [] },
    { id: 105, name: 'Ty Peddigrew', number: 7, pos: 'D', age: 18, birthdate: 'May 10, 2008', hometown: 'St. John\'s, NL', rookie: false, gp: 12, g: 3, a: 3, pts: 6, career: { gp: 40, g: 8, a: 15, pts: 23 }, last5: [] },
    { id: 106, name: 'Elliott Duval', number: 19, pos: 'F', age: 18, birthdate: 'Jul 20, 2008', hometown: 'Moncton, NB', rookie: true, gp: 12, g: 2, a: 2, pts: 4, career: { gp: 12, g: 2, a: 2, pts: 4 }, last5: [] },
    { id: 107, name: 'Jax Ginnish', number: 21, pos: 'F', age: 18, birthdate: 'Sep  1, 2008', hometown: 'Miramichi, NB', rookie: true, gp: 12, g: 2, a: 2, pts: 4, career: { gp: 12, g: 2, a: 2, pts: 4 }, last5: [] },
    { id: 108, name: 'Owen Dyke', number: 5, pos: 'D', age: 18, birthdate: 'Oct 14, 2008', hometown: 'Gander, NL', rookie: true, gp: 12, g: 2, a: 2, pts: 4, career: { gp: 12, g: 2, a: 2, pts: 4 }, last5: [] },
    { id: 109, name: 'Patrick Baxter', number: 22, pos: 'F', age: 19, birthdate: 'Nov  2, 2007', hometown: 'Amherst, NS', rookie: false, gp: 12, g: 2, a: 1, pts: 3, career: { gp: 30, g: 5, a: 8, pts: 13 }, last5: [] },
    { id: 110, name: 'Darien Reynolds', number: 18, pos: 'F', age: 19, birthdate: 'Dec 11, 2007', hometown: 'Sydney, NS', rookie: false, gp: 12, g: 2, a: 1, pts: 3, career: { gp: 50, g: 10, a: 15, pts: 25 }, last5: [] },
    { id: 111, name: 'Ethan Fraser', number: 23, pos: 'F', age: 18, birthdate: 'Mar 15, 2008', hometown: 'Amherst, NS', rookie: false, gp: 12, g: 2, a: 1, pts: 3, career: { gp: 25, g: 4, a: 6, pts: 10 }, last5: [] },
    { id: 112, name: 'Jonathan Lau', number: 99, pos: 'D', age: 18, birthdate: 'Sep  9, 2008', hometown: 'Montréal, QC', rookie: true, gp: 12, g: 2, a: 1, pts: 3, career: { gp: 20, g: 2, a: 5, pts: 7 }, last5: [] },
    { id: 113, name: 'Nathan Weber', number: 12, pos: 'F', age: 18, birthdate: 'Feb  3, 2008', hometown: 'Charlottetown, PE', rookie: false, gp: 12, g: 2, a: 0, pts: 2, career: { gp: 20, g: 3, a: 2, pts: 5 }, last5: [] },
    { id: 114, name: 'Cohen McNeil', number: 24, pos: 'F', age: 17, birthdate: 'Jan 28, 2009', hometown: 'Summerside, PE', rookie: true, gp: 12, g: 2, a: 0, pts: 2, career: { gp: 12, g: 2, a: 0, pts: 2 }, last5: [] },
    { id: 115, name: 'Christian White', number: 4, pos: 'D', age: 20, birthdate: 'Mar  1, 2006', hometown: 'Ottawa, ON', rookie: false, gp: 12, g: 1, a: 3, pts: 4, career: { gp: 80, g: 6, a: 18, pts: 24 }, last5: [] },
    { id: 116, name: 'Gabriel Boivin', number: 17, pos: 'F', age: 18, birthdate: 'May 19, 2008', hometown: 'Lévis, QC', rookie: true, gp: 12, g: 1, a: 0, pts: 1, career: { gp: 12, g: 1, a: 0, pts: 1 }, last5: [] },
    { id: 117, name: 'Nathaniel Noah', number: 8, pos: 'D', age: 18, birthdate: 'Apr 22, 2008', hometown: 'St-Augustin-de-Desmaures,', rookie: true, gp: 12, g: 1, a: 0, pts: 1, career: { gp: 12, g: 1, a: 0, pts: 1 }, last5: [] },
  ];

  const goalies = [
    { id: 201, name: 'Brandon Lavoie', number: 29, gp: 10, gs: 10, w: 6, l: 3, otl: 0, sol: 1, sv_pct: 0.907, gaa: 3.1, so: 0, saves: 320, shots_against: 353, birthdate: 'Mar  3, 2006' },
  ];

  const makeGoal = (mine, period, time, scorer_id, scorer, assists = []) => ({
    team: mine ? 'AMH' : 'OPP', mine, period, time, scorer, scorer_id, assists, pp: false, sh: false, en: false, gwg: false,
  });

  const season_results = Array.from({ length: 12 }, (_, idx) => {
    const i = idx + 1;
    const day = String(18 + idx).padStart(2, '0');
    const date = `2026-12-${day}`;
    const isHighGoals = i === 4;
    const isHighShots = i === 7;
    const isHatTrick = i === 11; // Dec 28
    const isYarWin = i === 10; // Dec 27
    const isYarSol = i === 8; // Dec 25

    let opp = { id: 20, abbr: 'VAL' };
    let score = { for: 3, against: 2 };
    let shots = { for: 30, against: 28 };
    let result = 'W';
    let ot_so = null;
    let goals = [
      makeGoal(true, '2nd', '1:20', 101, 'Coen Miller'),
      makeGoal(true, '3rd', '2:15', 103, 'Zach Wheeler'),
      makeGoal(false, '1st', '9:00', 901, 'Opp Skater'),
      makeGoal(false, '2nd', '10:00', 901, 'Opp Skater'),
      makeGoal(true, '3rd', '14:00', 104, 'Elliot Wright'),
    ];
    let three_stars = [
      { star: 1, id: i <= 9 ? 201 : 101, name: i <= 9 ? 'Brandon Lavoie' : 'Coen Miller', team: 'AMH' },
      { star: 2, id: i <= 4 ? 101 : 102, name: i <= 4 ? 'Coen Miller' : 'Brock Lyons', team: 'AMH' },
      { star: 3, id: 901, name: 'Opp Skater', team: 'VAL' },
    ];

    if (isHighGoals) {
      score = { for: 9, against: 6 };
      goals = [
        ...Array.from({ length: 3 }, () => makeGoal(true, '1st', '6:00', 101, 'Coen Miller')),
        ...Array.from({ length: 3 }, () => makeGoal(true, '2nd', '6:00', 104, 'Elliot Wright')),
        ...Array.from({ length: 3 }, () => makeGoal(true, '3rd', '6:00', 103, 'Zach Wheeler')),
        ...Array.from({ length: 6 }, () => makeGoal(false, '1st', '12:00', 901, 'Opp Skater')),
      ];
    }
    if (isHighShots) {
      opp = { id: 11, abbr: 'TRU' };
      shots = { for: 57, against: 32 };
      score = { for: 4, against: 3 };
      goals = [
        makeGoal(true, '2nd', '0:45', 108, 'Owen Dyke'),
        makeGoal(true, '2nd', '11:00', 101, 'Coen Miller'),
        makeGoal(true, '3rd', '3:10', 102, 'Brock Lyons'),
        makeGoal(true, '3rd', '15:00', 103, 'Zach Wheeler'),
        makeGoal(false, '1st', '5:00', 901, 'Opp Skater'),
        makeGoal(false, '2nd', '14:00', 901, 'Opp Skater'),
        makeGoal(false, '3rd', '16:00', 901, 'Opp Skater'),
      ];
    }
    if (isHatTrick) {
      score = { for: 4, against: 2 };
      goals = [
        makeGoal(true, '1st', '7:00', 102, 'Brock Lyons'),
        makeGoal(true, '2nd', '4:10', 102, 'Brock Lyons'),
        makeGoal(true, '3rd', '12:00', 102, 'Brock Lyons'),
        makeGoal(true, '3rd', '17:00', 101, 'Coen Miller', ['Brock Lyons']),
        makeGoal(false, '1st', '15:00', 901, 'Opp Skater'),
        makeGoal(false, '2nd', '15:00', 901, 'Opp Skater'),
      ];
    }
    if (isYarWin) {
      opp = { id: 9, abbr: 'YAR' };
      score = { for: 7, against: 6 };
      result = 'W';
      ot_so = 'OT';
      goals = [
        ...Array.from({ length: 2 }, () => makeGoal(true, '1st', '7:00', 101, 'Coen Miller')),
        ...Array.from({ length: 2 }, () => makeGoal(true, '2nd', '3:00', 103, 'Zach Wheeler')),
        ...Array.from({ length: 2 }, () => makeGoal(true, '3rd', '1:30', 104, 'Elliot Wright')),
        makeGoal(true, '1OT', '1:15', 101, 'Coen Miller'),
        ...Array.from({ length: 6 }, () => makeGoal(false, '2nd', '12:00', 902, 'Yar Skater')),
      ];
    }
    if (isYarSol) {
      opp = { id: 9, abbr: 'YAR' };
      score = { for: 5, against: 6 };
      result = 'SOL';
      ot_so = 'SO';
      goals = [
        ...Array.from({ length: 5 }, () => makeGoal(true, '2nd', '8:00', 105, 'Ty Peddigrew')),
        ...Array.from({ length: 5 }, () => makeGoal(false, '3rd', '8:00', 902, 'Yar Skater')),
      ];
    }

    return {
      id: 5000 + i,
      date,
      start_iso: `${date}T19:00:00-04:00`,
      home: i % 2 === 0,
      opp,
      score,
      shots,
      result,
      ot_so,
      attendance: isYarWin ? 535 : 650,
      pp: { for: '1/4', against: '1/4' },
      goals,
      scorers: goals.filter(g => g.mine),
      three_stars,
    };
  }).reverse();

  return {
    generated_at,
    team: { id: 1, abbr: 'AMH', division: 'Eastlink South' },
    team_stats: {},
    standings: {
      divisions: [{
        name: 'Eastlink South',
        rows: [
          { rank: 1, team_id: 20, abbr: 'VAL', is_ramblers: false, gp: 12, w: 9, l: 3, otl: 0, sol: 0, pts: 18, pp_pct: 22.5, pk_pct: 81.0, pp: '9/40' },
          { rank: 2, team_id: 1, abbr: 'AMH', is_ramblers: true, gp: 12, w: 8, l: 3, otl: 0, sol: 1, pts: 17, gf: 48, ga: 38, pp_pct: 20.0, pk_pct: 85.0, pp: '8/40' },
          { rank: 3, team_id: 9, abbr: 'YAR', is_ramblers: false, gp: 12, w: 4, l: 7, otl: 1, sol: 0, pts: 9, pp_pct: 19.0, pk_pct: 77.0, pp: '7/37' },
        ],
      }],
    },
    next_game: {
      id: 6001,
      start_iso: '2027-01-02T19:00:00-04:00',
      home: true,
      venue: 'Amherst Stadium',
      opponent: {
        id: 9,
        abbr: 'YAR',
        leading_scorers: [{ id: 902, name: 'Reed Chafe', number: 12, g: 8, a: 14, pts: 22 }],
        goalies: [{ id: 3551, name: 'Chandler Bell', sv_pct: 0.898 }],
        goalie_starts_last5: [],
      },
      h2h_this_season: [
        { id: 5064, date: '2026-10-18', home: false, score: { for: 0, against: 4 }, result: 'L', ot_so: null, attendance: 941 },
        { id: 5104, date: '2026-11-11', home: true, score: { for: 5, against: 6 }, result: 'SOL', ot_so: 'SO', attendance: 725 },
        { id: 5146, date: '2026-12-04', home: false, score: { for: 1, against: 3 }, result: 'L', ot_so: null, attendance: 855 },
        { id: 5171, date: '2026-12-18', home: true, score: { for: 7, against: 6 }, result: 'W', ot_so: 'OT', attendance: 535 },
      ],
      h2h_last_season: [
        { date: '2025-10-05', home: false, score: { for: 4, against: 5 }, result: 'L', ot_so: null, attendance: 980 },
        { date: '2025-10-13', home: true, score: { for: 3, against: 1 }, result: 'W', ot_so: null, attendance: 649 },
      ],
      official_starters: null,
    },
    upcoming: [],
    recent: season_results.slice(0, 8),
    season_results,
    skaters,
    goalies,
    streaks: { point_streaks: [], ramblers: [] },
    milestones_near: [],
    league_leaders: {
      points: [],
      goalies: {
        min_gp: 3,
        sv_pct: [
          { id: 3231, name: 'Niko Boudreau', sv_pct: 0.921, gp: 10 },
          { id: 3000, name: 'Samuel Quimper', sv_pct: 0.920, gp: 10 },
          { id: 3618, name: 'Sean Hogan', sv_pct: 0.919, gp: 10 },
          { id: 2773, name: 'George Gallant', sv_pct: 0.907, gp: 10 },
          { id: 201, name: 'Brandon Lavoie', sv_pct: 0.907, gp: 10 },
        ],
      },
    },
  };
}

test('selfTest passes', () => {
  assert.doesNotThrow(() => selfTest());
});

test('validate rejects bad goalie predictions and case-insensitive negativity', () => {
  const board = makeMidSeasonFixture();
  const badItems = [
    {
      id: 'bad-goalie', kind: 'goalie', priority: 2, confidence: 'fact', sources: ['test'],
      headline: 'Lavoie expected to start Friday',
      detail: 'He has played well recently.',
    },
    {
      id: 'bad-neg-upper', kind: 'player', priority: 2, confidence: 'fact', sources: ['test'],
      headline: 'MILLER is in a slump',
      detail: 'Zero points over the last two nights.',
    },
    {
      id: 'bad-neg-lower', kind: 'player', priority: 2, confidence: 'fact', sources: ['test'],
      headline: 'Update on miller',
      detail: 'The forward has been cold lately.',
    },
    {
      id: 'ok-substring', kind: 'team', priority: 3, confidence: 'fact', sources: ['test'],
      headline: 'Cold night at the whiteboard for the millers',
      detail: 'Holding back the dykes on a bad bounce.',
    },
  ];
  const errs = validate(badItems, board);
  assert.ok(errs.some(e => e.includes('bad-goalie') && e.includes('forecast')));
  assert.ok(errs.some(e => e.includes('bad-neg-upper') && e.includes('negative wording')));
  assert.ok(errs.some(e => e.includes('bad-neg-lower') && e.includes('negative wording')));
  assert.ok(!errs.some(e => e.includes('ok-substring')), `unexpected substring false positive: ${errs.join('; ')}`);
});

test('h2h-this-season formats 1-2-0-1 and avoids raw SOL jargon', () => {
  const board = makeMidSeasonFixture();
  const { items } = buildItems(board);
  const h2h = items.find(i => i.id === 'h2h-this-season');
  assert.ok(h2h);
  assert.equal(h2h.headline, 'Season series vs Yarmouth: 1-2-0-1');
  assert.equal(h2h.stat.value, '1-2-0-1');
  assert.doesNotMatch(h2h.headline, /\b1-3\b/);
  assert.doesNotMatch(h2h.detail, /\bSOL\b/);
  assert.match(h2h.detail, /5-6 SO loss Nov 11/);
  assert.match(h2h.detail, /7-6 OT win Dec 18/);

  // Overflow path should also use h2hSummary with full W-L-OTL-SOL record and readable verb.
  const longBoard = structuredClone(board);
  longBoard.next_game.h2h_this_season = [
    ...board.next_game.h2h_this_season,
    { id: 5201, date: '2026-12-20', home: false, score: { for: 2, against: 3 }, result: 'OTL', ot_so: 'OT' },
    { id: 5202, date: '2026-12-22', home: true, score: { for: 4, against: 2 }, result: 'W', ot_so: null },
    { id: 5203, date: '2026-12-24', home: false, score: { for: 1, against: 2 }, result: 'SOL', ot_so: 'SO' },
    { id: 5204, date: '2026-12-29', home: true, score: { for: 3, against: 4 }, result: 'SOL', ot_so: 'SO' },
  ];
  const longH2h = buildItems(longBoard).items.find(i => i.id === 'h2h-this-season');
  assert.equal(longH2h.headline, 'Season series vs Yarmouth: 2-2-1-3');
  assert.equal(longH2h.stat.value, '2-2-1-3');
  assert.equal(longH2h.detail, 'Won 2 of 8: 2-0-0-2 at home, 0-2-1-1 on the road. Last met Dec 29: lost in SO 3-4 at home.');
  assert.doesNotMatch(longH2h.detail, /\bSOL\b/);
});

test('h2h-last-season and rematch-* use consistent W-L-OTL-SOL records', () => {
  const board = makeMidSeasonFixture();
  // Short h2h_last_season with an OT loss and a win (both one-goal).
  board.next_game.h2h_last_season = [
    { date: '2025-10-05', home: false, score: { for: 4, against: 5 }, result: 'OTL', ot_so: 'OT', attendance: 980 },
    { date: '2025-10-13', home: true, score: { for: 3, against: 2 }, result: 'W', ot_so: null, attendance: 649 },
  ];
  const shortLast = buildItems(board).items.find(i => i.id === 'h2h-last-season');
  assert.ok(shortLast);
  assert.equal(shortLast.headline, 'Last year vs Yarmouth: 1-0-1-0');
  assert.equal(shortLast.stat.value, '1-0-1-0');
  assert.doesNotMatch(shortLast.headline, /\b1-1\b/);
  assert.match(shortLast.detail, /Lost in OT 4-5 on the road Oct 5/);
  assert.doesNotMatch(shortLast.detail, /Lost in null/);

  // Long h2h_last_season overflowing to h2hSummary with OTL and SOL (4-2-1-1).
  const longLastBoard = structuredClone(board);
  longLastBoard.next_game.h2h_last_season = [
    { date: '2025-10-05', home: false, score: { for: 4, against: 5 }, result: 'L', ot_so: null, attendance: 980 },
    { date: '2025-10-13', home: true, score: { for: 3, against: 1 }, result: 'W', ot_so: null, attendance: 649 },
    { date: '2025-11-02', home: true, score: { for: 2, against: 3 }, result: 'OTL', ot_so: 'OT', attendance: 710 },
    { date: '2025-11-20', home: false, score: { for: 5, against: 2 }, result: 'W', ot_so: null, attendance: 890 },
    { date: '2025-12-10', home: true, score: { for: 4, against: 2 }, result: 'W', ot_so: null, attendance: 750 },
    { date: '2026-01-12', home: false, score: { for: 1, against: 4 }, result: 'L', ot_so: null, attendance: 900 },
    { date: '2026-02-05', home: true, score: { for: 3, against: 2 }, result: 'W', ot_so: 'OT', attendance: 800 },
    { date: '2026-03-01', home: false, score: { for: 2, against: 3 }, result: 'SOL', ot_so: 'SO', attendance: 1000 },
  ];
  const longLast = buildItems(longLastBoard).items.find(i => i.id === 'h2h-last-season');
  assert.ok(longLast);
  assert.equal(longLast.headline, 'Last year vs Yarmouth: 4-2-1-1');
  assert.equal(longLast.stat.value, '4-2-1-1');
  assert.doesNotMatch(longLast.headline, /\b4-4\b/);
  assert.equal(longLast.detail, 'Won 4 of 8: 3-0-1-0 at home, 1-2-0-1 on the road. Last met Mar 1: lost in SO 2-3 on the road.');

  // rematch-tru with 1 W, 1 L, 1 OTL, 1 SOL -> 1-1-1-1 (never 1-3).
  const rematchBoard = structuredClone(board);
  rematchBoard.upcoming = [
    { start_iso: '2027-01-02T19:00:00-04:00', home: true, opp: { id: 9, abbr: 'YAR' } },
    { start_iso: '2027-01-08T19:00:00-04:00', home: false, opp: { id: 11, abbr: 'TRU' } },
    { start_iso: '2027-01-10T19:00:00-04:00', home: true, opp: { id: 20, abbr: 'VAL' } },
  ];
  const truGames = [
    { result: 'W', ot_so: null, score: { for: 4, against: 2 } },
    { result: 'L', ot_so: null, score: { for: 1, against: 3 } },
    { result: 'OTL', ot_so: 'OT', score: { for: 2, against: 3 } },
    { result: 'SOL', ot_so: 'SO', score: { for: 3, against: 4 } },
  ];
  let truIdx = 0;
  for (const g of rematchBoard.season_results) {
    if (g.opp.abbr === 'VAL' && truIdx < truGames.length) {
      g.opp = { id: 11, abbr: 'TRU' };
      Object.assign(g, truGames[truIdx++]);
    } else if (g.opp.abbr === 'TRU') {
      g.opp = { id: 20, abbr: 'VAL' };
    }
  }
  const rematchTru = buildItems(rematchBoard).items.find(i => i.id === 'rematch-tru');
  assert.ok(rematchTru);
  assert.equal(rematchTru.stat.value, '1-1-1-1');
  assert.match(rematchTru.detail, /Ramblers are 1-1-1-1 against Truro this season/);
  assert.doesNotMatch(rematchTru.detail, /\b1-3\b/);
});

test('goalie-svpct-rank is tie-aware and uses top-5 goalie scope', () => {
  const board = makeMidSeasonFixture();
  const item = buildItems(board).items.find(i => i.id === 'goalie-svpct-rank');
  assert.ok(item);
  assert.equal(item.kind, 'goalie');
  assert.equal(item.headline, 'Lavoie is tied for 4th in the MHL in save percentage');
  assert.doesNotMatch(item.headline, /ranks 5th/);

  // 6th place must be dropped under the explicit goalie top-5 gate.
  const sixth = structuredClone(board);
  sixth.goalies[0].sv_pct = 0.899;
  sixth.league_leaders.goalies.sv_pct = [
    ...board.league_leaders.goalies.sv_pct.slice(0, 4),
    { id: 3999, name: 'Fifth Goalie', sv_pct: 0.905, gp: 10 },
    { id: 201, name: 'Brandon Lavoie', sv_pct: 0.899, gp: 10 },
  ];
  assert.equal(buildItems(sixth).items.some(i => i.id === 'goalie-svpct-rank'), false);
});

test('ten-scorers truncates on whole entries with exact +N more and avoids leading comma', () => {
  const board = makeMidSeasonFixture();
  const item = buildItems(board).items.find(i => i.id === 'ten-scorers');
  assert.ok(item);
  assert.ok(item.detail.length <= 140);
  assert.match(item.detail, /\.\s*$/);
  // Every comma-separated segment must be either "<Surname> <N>", "and <word> with one each", or "+<N> more".
  const body = item.detail.slice(0, -1);
  for (const part of body.split(/,\s*/)) {
    assert.match(part, /^([A-Z][A-Za-z'-]+ \d+|\+\d+ more|and [a-z]+ with one each)$/, `unexpected truncated token: "${part}"`);
  }

  // Force actual truncation with extra long-named scorers and verify exact +N more count.
  const truncBoard = structuredClone(board);
  const extraScorers = [
    'Alex Montgomery-Clarke', 'Ben Henderson-Wells', 'Chris MacPherson-Reid',
    'Dan Carmichael-Boyd', 'Eric Desjardins-Roy', 'Frank Boudreau-LeBlanc',
  ];
  extraScorers.forEach((name, idx) => {
    truncBoard.skaters.push({
      id: 300 + idx, name, number: 50 + idx, pos: 'F', age: 19, birthdate: 'Jan  1, 2008',
      hometown: 'Amherst, NS', rookie: false, gp: 12, g: 2, a: 1, pts: 3, career: { gp: 20, g: 2, a: 1, pts: 3 }, last5: [],
    });
  });
  const totalScorers = truncBoard.skaters.filter(s => s.pos !== 'G' && s.g > 0).length;
  const truncItem = buildItems(truncBoard).items.find(i => i.id === 'ten-scorers');
  assert.ok(truncItem);
  assert.ok(truncItem.detail.length <= 140);
  const moreMatch = /,\s*\+(\d+) more\.$/.exec(truncItem.detail);
  assert.ok(moreMatch, `expected truncation with +N more, got: ${truncItem.detail}`);
  const parts = truncItem.detail.slice(0, -1).split(/,\s*/);
  const kept = parts.slice(0, -1);
  for (const part of kept) {
    assert.match(part, /^[A-Z][A-Za-z'-]+ \d+$/, `unexpected truncated token: "${part}"`);
  }
  assert.equal(kept.length + Number(moreMatch[1]), totalScorers);

  // When every scorer has exactly 1 goal (no >1 goal scorers), avoid leading comma.
  const allOnesBoard = structuredClone(board);
  allOnesBoard.skaters = allOnesBoard.skaters.slice(0, 8).map(s => ({ ...s, g: 1, pts: s.a + 1 }));
  const allOnesItem = buildItems(allOnesBoard).items.find(i => i.id === 'ten-scorers');
  assert.ok(allOnesItem);
  assert.equal(allOnesItem.detail, 'Eight players with one goal each.');
});

test('official-starter item cites official_starters source string', () => {
  const board = makeMidSeasonFixture();
  board.next_game.official_starters = {
    home: { id: 201, name: 'Brandon Lavoie', number: 29, source: 'statviewfeed gameSummary #6001' },
    away: null,
  };
  const { items } = buildItems(board);
  const starter = items.find(i => i.id === 'starter-official-home');
  assert.ok(starter);
  assert.equal(starter.kind, 'goalie');
  assert.match(starter.detail, /Source: statviewfeed gameSummary #6001\./);
  assert.deepEqual(validate(items, board), []);
});

test('mid-season insights #16, #19, #67, #69, #73 emit cleanly and respect rules', () => {
  const board = makeMidSeasonFixture();
  const { items } = buildItems(board);
  assert.deepEqual(validate(items, board), []);

  // #16 hat-trick watch (recent hat trick on Dec 28)
  const ht = items.find(i => i.id === 'hat-trick-watch');
  assert.ok(ht);
  assert.equal(ht.kind, 'player');
  assert.ok(ht.valid_until);
  assert.match(ht.headline, /Lyons/);

  // #19 three-star leaders (goalie Lavoie is #1 -> MUST be kind 'goalie')
  const stars = items.find(i => i.id === 'three-star-leaders');
  assert.ok(stars);
  assert.equal(stars.kind, 'goalie');
  assert.match(stars.headline, /Lavoie/);

  // #73 after-intermission scoring (first 5:00 of 2nd and 3rd)
  const inter = items.find(i => i.id === 'after-intermission-goals');
  assert.ok(inter);
  assert.equal(inter.kind, 'gameday');
  assert.equal(inter.headline, 'After intermission: 21 goals in the first 5 minutes');
  assert.equal(inter.stat.value, '21');
  assert.match(inter.detail, /^11 early in the 2nd, 10 in the 3rd \(21 of 49 reg\. goals\)\./);

  // #69 single-game season highs (different games clarify separately; same game says both)
  const highs = items.find(i => i.id === 'season-highs');
  assert.ok(highs);
  assert.equal(highs.kind, 'team');
  assert.equal(highs.headline, 'Season highs: 9 goals, 57 shots');
  assert.doesNotMatch(highs.headline, /in a game/);

  const sameGameBoard = structuredClone(board);
  sameGameBoard.season_results.find(g => g.score.for === 9).shots.for = 58;
  const sameHighs = buildItems(sameGameBoard).items.find(i => i.id === 'season-highs');
  assert.equal(sameHighs.headline, 'Season highs: 9 goals and 58 shots in a game');

  // #67 last time we beat next opponent (expires at next_game.start_iso)
  const lastWin = items.find(i => i.id === 'last-win-opp');
  assert.ok(lastWin);
  assert.equal(lastWin.kind, 'history');
  assert.equal(lastWin.valid_until, board.next_game.start_iso);
  assert.match(lastWin.headline, /Last win over Yarmouth:/);
  assert.match(lastWin.headline, /7-6 OT/);

  // #16 partial season suppresses hat-trick-watch
  const partialBoard = structuredClone(board);
  partialBoard.standings.divisions[0].rows.find(r => r.is_ramblers).gp = 13;
  assert.equal(buildItems(partialBoard).items.some(i => i.id === 'hat-trick-watch'), false);

  // #16 fallback to 3+ point watch when there are no hat tricks
  const noHt = structuredClone(board);
  for (const g of noHt.season_results) {
    g.goals = g.goals.map((x, idx) => (x.mine ? { ...x, scorer_id: 101 + (idx % 10), scorer: noHt.skaters[idx % 10].name } : x));
    g.scorers = g.goals.filter(x => x.mine);
  }
  const mpItems = buildItems(noHt).items;
  const mp = mpItems.find(i => i.id === 'multi-point-watch');
  assert.ok(mp);
  assert.equal(mp.valid_until, new Date(Date.parse('2026-12-30T23:59:59-04:00') + 7 * 864e5).toISOString());
  assert.match(mp.headline, /3 points|4 points/);
  assert.deepEqual(validate(mpItems, noHt), []);

  // #16 multi-point-watch is suppressed when the game is >7 days old relative to generated_at
  const staleMp = structuredClone(noHt);
  for (const s of staleMp.skaters) {
    s.last5 = (s.last5 ?? []).map(x => ({ ...x, date: '2026-12-20' }));
  }
  assert.equal(buildItems(staleMp).items.some(i => i.id === 'multi-point-watch'), false);
});

test('three-star-leaders handles 3-way+ ties without truncation and detects departed goalies', () => {
  const board = makeMidSeasonFixture();
  board.season_results.forEach((g, idx) => {
    g.three_stars = [
      { star: 1, id: 101, name: 'Coen Miller', team: 'AMH' },
      { star: 2, id: idx < 6 ? 102 : 103, name: idx < 6 ? 'Brock Lyons' : 'Zach Wheeler', team: 'AMH' },
      { star: 3, id: idx < 3 ? 104 : 901, name: idx < 3 ? 'Elliot Wright' : 'Opp Skater', team: idx < 3 ? 'AMH' : 'VAL' },
    ];
  });
  const stars = buildItems(board).items.find(i => i.id === 'three-star-leaders');
  assert.ok(stars);
  assert.equal(stars.kind, 'player');
  assert.match(stars.headline, /Miller leads/);

  // Goalie as runner-up (named in detail) must still force kind: 'goalie'.
  board.season_results.forEach((g, idx) => {
    g.three_stars = [
      { star: 1, id: 101, name: 'Coen Miller', team: 'AMH' },
      { star: 2, id: idx < 6 ? 201 : 102, name: idx < 6 ? 'Brandon Lavoie' : 'Brock Lyons', team: 'AMH' },
      { star: 3, id: 901, name: 'Opp Skater', team: 'VAL' },
    ];
  });
  const goalieRunnerUp = buildItems(board).items.find(i => i.id === 'three-star-leaders');
  assert.ok(goalieRunnerUp);
  assert.equal(goalieRunnerUp.kind, 'goalie');
  assert.match(goalieRunnerUp.detail, /Lavoie/);

  // 3-way tie at top: headline names count of tied players and detail lists all 3 cleanly.
  const threeWay = structuredClone(board);
  threeWay.season_results.forEach((g, idx) => {
    const first = idx < 4 ? { id: 101, name: 'Coen Miller' } : idx < 8 ? { id: 102, name: 'Brock Lyons' } : { id: 103, name: 'Zach Wheeler' };
    g.three_stars = [
      { star: 1, ...first, team: 'AMH', line: '1G 1A' },
      { star: 2, id: idx < 2 ? 104 : 901, name: idx < 2 ? 'Elliot Wright' : 'Opp Skater', team: idx < 2 ? 'AMH' : 'VAL' },
    ];
  });
  const threeWayItem = buildItems(threeWay).items.find(i => i.id === 'three-star-leaders');
  assert.ok(threeWayItem);
  assert.equal(threeWayItem.kind, 'player');
  assert.equal(threeWayItem.headline, '3 Ramblers share lead with 4 three-star nods');
  assert.match(threeWayItem.detail, /Lyons \(4\/0\/0\), Miller \(4\/0\/0\), Wheeler \(4\/0\/0\) across 12 games\. Next: Wright 2\./);

  // Large tie with long surnames: must not truncate mid-word and must end cleanly with +N more.
  const bigTie = structuredClone(board);
  const longNames = [
    'Alex Montgomery-Clarke', 'Ben Henderson-Wells', 'Chris MacPherson-Reid',
    'Dan Carmichael-Boyd', 'Eric Desjardins-Roy', 'Frank Boudreau-LeBlanc',
    'Greg Richardson-Hall', 'Hank Fitzsimmons-Gray',
  ];
  bigTie.season_results.forEach((g, idx) => {
    const a = (idx * 2) % 8;
    const b = (idx * 2 + 1) % 8;
    g.three_stars = [
      { star: 1, id: 700 + a, name: longNames[a], team: 'AMH', line: '1G 1A' },
      { star: 2, id: 700 + b, name: longNames[b], team: 'AMH', line: '1G 1A' },
    ];
  });
  const bigTieItem = buildItems(bigTie).items.find(i => i.id === 'three-star-leaders');
  assert.ok(bigTieItem);
  assert.equal(bigTieItem.headline, '8 Ramblers share lead with 3 three-star nods');
  assert.ok(bigTieItem.detail.length <= 140);
  const tieMore = /,\s*\+(\d+) more\.$/.exec(bigTieItem.detail);
  assert.ok(tieMore, `expected clean +N more ending, got: ${bigTieItem.detail}`);
  const listed = bigTieItem.detail.replace(/^Across 12 games:\s*/, '').replace(/,\s*\+\d+ more\.$/, '').split(/,\s*/);
  for (const entry of listed) {
    assert.match(entry, /^[A-Z][A-Za-z'-]+ \(\d+\/\d+\/\d+\)$/, `unexpected truncated entry: "${entry}"`);
  }
  assert.equal(listed.length + Number(tieMore[1]), 8);

  // Departed goalie not in board.goalies whose star line says "38 saves" must force kind: 'goalie'.
  const departed = structuredClone(board);
  departed.season_results.forEach((g, idx) => {
    g.three_stars = [
      { star: 1, id: idx < 7 ? 9999 : 101, name: idx < 7 ? 'Ghost Keeper' : 'Coen Miller', team: 'AMH', line: idx < 7 ? '38 saves' : '1G 0A' },
      { star: 2, id: idx < 3 ? 102 : 901, name: idx < 3 ? 'Brock Lyons' : 'Opp Skater', team: idx < 3 ? 'AMH' : 'VAL' },
    ];
  });
  const departedItem = buildItems(departed).items.find(i => i.id === 'three-star-leaders');
  assert.ok(departedItem);
  assert.equal(departedItem.kind, 'goalie');
  assert.match(departedItem.headline, /Keeper leads/);
});

test('handles 2-0 one-goal H2H, swc-series OTL/SOL, uniform splits, accented negativity, and departed runner-up goalie', () => {
  const board = makeMidSeasonFixture();
  board.skaters.push(
    { ...board.skaters[0], id: 199, name: 'Luc Côté' },
    { ...board.skaters[0], id: 198, name: 'Marc Émond' },
  );
  // Accented surnames must still trip the negativity filter (Unicode letter boundaries).
  const accErrs = validate([
    { id: 'acc-1', kind: 'player', priority: 3, headline: 'Côté is in a slump', detail: 'Rough stretch.', confidence: 'fact', sources: ['test'] },
    { id: 'acc-2', kind: 'player', priority: 3, headline: 'Émond is in a slump', detail: 'Rough stretch.', confidence: 'fact', sources: ['test'] },
  ], board);
  assert.equal(accErrs.length, 2);

  // 2-0 one-goal series last season must NOT say "two win, zero loss".
  const twoZero = makeMidSeasonFixture();
  twoZero.next_game.h2h_last_season = [
    { date: '2026-01-10', home: true, score: { for: 3, against: 2 }, result: 'W', ot_so: null, attendance: 700 },
    { date: '2026-02-10', home: false, score: { for: 2, against: 1 }, result: 'W', ot_so: null, attendance: 600 },
  ];
  const tzItem = buildItems(twoZero).items.find(i => i.id === 'h2h-last-season');
  assert.ok(tzItem);
  assert.equal(tzItem.headline, 'Last year vs Yarmouth: 2-0');

  // Uniform home/road split formatting when series has OTL/SOL (overflow summary).
  const splitBoard = makeMidSeasonFixture();
  splitBoard.next_game.h2h_last_season = [
    { date: '2025-10-01', home: true, score: { for: 4, against: 2 }, result: 'W', ot_so: null, attendance: 700 },
    { date: '2025-10-15', home: true, score: { for: 3, against: 2 }, result: 'W', ot_so: null, attendance: 700 },
    { date: '2025-11-01', home: true, score: { for: 5, against: 1 }, result: 'W', ot_so: null, attendance: 700 },
    { date: '2025-11-15', home: true, score: { for: 2, against: 1 }, result: 'W', ot_so: null, attendance: 700 },
    { date: '2025-12-01', home: false, score: { for: 3, against: 2 }, result: 'W', ot_so: null, attendance: 600 },
    { date: '2025-12-15', home: false, score: { for: 4, against: 3 }, result: 'W', ot_so: null, attendance: 600 },
    { date: '2026-01-15', home: false, score: { for: 1, against: 3 }, result: 'L', ot_so: null, attendance: 600 },
    { date: '2026-02-15', home: false, score: { for: 2, against: 3 }, result: 'OTL', ot_so: 'OT', attendance: 600 },
  ];
  const splitItem = buildItems(splitBoard).items.find(i => i.id === 'h2h-last-season');
  assert.ok(splitItem);
  assert.equal(splitItem.headline, 'Last year vs Yarmouth: 6-1-1-0');
  assert.match(splitItem.detail, /4-0-0-0 at home, 2-1-1-0 on the road/);

  // swc-series-last-year must also preserve OTL/SOL instead of collapsing to 6-2.
  const swcBoard = makeMidSeasonFixture();
  swcBoard.upcoming = [
    { id: 7001, start_iso: '2027-01-08T19:00:00-04:00', home: false, opp: { id: 3, name: 'Summerside Western Capitals', abbr: 'SWC' }, venue: 'Credit Union Place' },
    { id: 7002, start_iso: '2027-01-09T19:00:00-04:00', home: true, opp: { id: 3, name: 'Summerside Western Capitals', abbr: 'SWC' }, venue: 'Amherst Stadium' },
    { id: 7003, start_iso: '2027-01-15T19:00:00-04:00', home: true, opp: { id: 2, name: 'Valley Wildcats', abbr: 'VAL' }, venue: 'Amherst Stadium' },
  ];
  const rawPrev = [
    ...Array.from({ length: 6 }, (_, i) => ({ GameDateISO8601: `2025-11-0${i + 1}T19:00:00-04:00`, final: '1', home_team: '1', visiting_team: '3', home_goal_count: '4', visiting_goal_count: '2', overtime: '0', shootout: '0' })),
    { GameDateISO8601: '2025-12-01T19:00:00-04:00', final: '1', home_team: '1', visiting_team: '3', home_goal_count: '1', visiting_goal_count: '3', overtime: '0', shootout: '0' },
    { GameDateISO8601: '2025-12-10T19:00:00-04:00', final: '1', home_team: '1', visiting_team: '3', home_goal_count: '2', visiting_goal_count: '3', overtime: '1', shootout: '0' },
  ];
  const swcItem = buildItems(swcBoard, { raw: { schedule_prev: rawPrev } }).items.find(i => i.id === 'swc-series-last-year');
  assert.ok(swcItem);
  assert.equal(swcItem.headline, 'Ramblers went 6-1-1-0 against Summerside last season');
  assert.equal(swcItem.stat.value, '6-1-1-0');

  // Departed goalie as runner-up detected via pos field forces kind: 'goalie'.
  const depRunner = makeMidSeasonFixture();
  depRunner.season_results = Array.from({ length: 12 }, (_, idx) => ({
    id: 6200 + idx,
    date: `2026-12-${String(idx + 1).padStart(2, '0')}`,
    start_iso: `2026-12-${String(idx + 1).padStart(2, '0')}T19:00:00-04:00`,
    home: idx % 2 === 0,
    opp: { id: 2, name: 'Valley Wildcats', abbr: 'VAL' },
    venue: 'Amherst Stadium',
    status: 'Final',
    final: true,
    score: { for: 3, against: 2 },
    result: 'W',
    ot_so: null,
    attendance: 700,
    shots: { for: 30, against: 28 },
    pp: { for: '0/2', against: '0/2' },
    goals: [],
    scorers: [],
    three_stars: [
      { star: 1, id: 101, name: 'Coen Miller', team: 'AMH', line: '1G 1A' },
      { star: 2, id: idx < 6 ? 8888 : 102, name: idx < 6 ? 'Former Netminder' : 'Brock Lyons', team: 'AMH', pos: idx < 6 ? 'G' : 'F' },
    ],
  }));
  const depRunnerItem = buildItems(depRunner).items.find(i => i.id === 'three-star-leaders');
  assert.ok(depRunnerItem);
  assert.equal(depRunnerItem.kind, 'goalie');
  assert.match(depRunnerItem.detail, /Netminder/);
});
