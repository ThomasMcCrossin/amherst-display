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
  ];
  const errs = validate(badItems, board);
  assert.ok(errs.some(e => e.includes('bad-goalie') && e.includes('forecast')));
  assert.ok(errs.some(e => e.includes('bad-neg-upper') && e.includes('negative wording')));
  assert.ok(errs.some(e => e.includes('bad-neg-lower') && e.includes('negative wording')));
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
  assert.match(longH2h.detail, /1-0-0-2 at home|2-0-0-2 at home/);
  assert.match(longH2h.detail, /lost in SO 3-4 at home/);
  assert.doesNotMatch(longH2h.detail, /\bSOL\b/);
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

test('ten-scorers never truncates mid-name', () => {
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
  assert.match(inter.headline, /After intermission:/);

  // #69 single-game season highs
  const highs = items.find(i => i.id === 'season-highs');
  assert.ok(highs);
  assert.equal(highs.kind, 'team');
  assert.match(highs.headline, /9 goals and 57 shots/);

  // #67 last time we beat next opponent (expires at next_game.start_iso)
  const lastWin = items.find(i => i.id === 'last-win-opp');
  assert.ok(lastWin);
  assert.equal(lastWin.kind, 'history');
  assert.equal(lastWin.valid_until, board.next_game.start_iso);
  assert.match(lastWin.headline, /Last win over Yarmouth:/);
  assert.match(lastWin.headline, /7-6 OT/);

  // #16 fallback to 3+ point watch when there are no hat tricks
  const noHt = structuredClone(board);
  for (const g of noHt.season_results) {
    g.goals = g.goals.map((x, idx) => (x.mine ? { ...x, scorer_id: 101 + (idx % 10), scorer: noHt.skaters[idx % 10].name } : x));
    g.scorers = g.goals.filter(x => x.mine);
  }
  const mpItems = buildItems(noHt).items;
  const mp = mpItems.find(i => i.id === 'multi-point-watch');
  assert.ok(mp);
  assert.equal(mp.valid_until !== null, true);
  assert.match(mp.headline, /3 points|4 points/);
  assert.deepEqual(validate(mpItems, noHt), []);
});

test('three-star-leaders uses kind player when no goalie is named and goalie when runner-up is a goalie', () => {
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
});
