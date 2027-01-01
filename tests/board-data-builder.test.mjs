import assert from 'node:assert/strict';
import test from 'node:test';
import {
  CITY_PROV,
  applyScorebarFinal,
  calcHomeAwaySplits,
  calcShotsStats,
  fixHometown,
  gameView,
  inferShootoutFlag,
  pickOpponentGoals,
  sbIsFinal,
  sbIsOt,
  sbIsSo,
} from '../bakeoff/build_board_data.mjs';

test('fixHometown completes known truncated cities and preserves unknown trailing commas', () => {
  assert.equal(CITY_PROV['St-Augustin-de-Desmaures'], 'QC');
  assert.equal(fixHometown('St-Augustin-de-Desmaures,'), 'St-Augustin-de-Desmaures, QC');
  assert.equal(fixHometown('St-Augustin-de-Desmaures,  '), 'St-Augustin-de-Desmaures, QC');
  assert.equal(fixHometown('Unknownville,'), 'Unknownville,');
  assert.equal(fixHometown('Amherst, NS'), 'Amherst, NS');
  assert.equal(fixHometown('  '), null);
  assert.equal(fixHometown(','), null);
  assert.equal(fixHometown(null), null);
  assert.equal(fixHometown(undefined), null);
});

test('gameView handles shootout flag 1, 2, and 0 accurately', () => {
  const brief = id => ({ id: Number(id), abbr: String(id) === '1' ? 'AMH' : 'OPP' });
  const base = {
    game_id: '5002',
    date_played: '2026-09-16',
    GameDateISO8601: '2026-09-16T19:00:00-03:00',
    venue_name: 'Rink',
    game_status: 'Final SO',
    final: '1',
    status: '4',
    overtime: '1',
    attendance: '500',
  };

  // shootout='1' (home side won)
  const homeWin = gameView({ ...base, home_team: '1', visiting_team: '4', home_goal_count: '5', visiting_goal_count: '4', shootout: '1' }, { teamId: '1', teamBrief: brief });
  assert.equal(homeWin.result, 'W');
  assert.equal(homeWin.ot_so, 'SO');

  const awaySol = gameView({ ...base, home_team: '4', visiting_team: '1', home_goal_count: '2', visiting_goal_count: '1', shootout: '1' }, { teamId: '1', teamBrief: brief });
  assert.equal(awaySol.result, 'SOL');
  assert.equal(awaySol.ot_so, 'SO');

  // shootout='2' (visiting side won)
  const awayWin = gameView({ ...base, home_team: '4', visiting_team: '1', home_goal_count: '4', visiting_goal_count: '5', shootout: '2' }, { teamId: '1', teamBrief: brief });
  assert.equal(awayWin.result, 'W');
  assert.equal(awayWin.ot_so, 'SO');

  const homeSol = gameView({ ...base, home_team: '1', visiting_team: '4', home_goal_count: '5', visiting_goal_count: '6', shootout: '2' }, { teamId: '1', teamBrief: brief });
  assert.equal(homeSol.result, 'SOL');
  assert.equal(homeSol.ot_so, 'SO');

  // shootout='0' with overtime='1' => OT / OTL
  const otLoss = gameView({ ...base, game_status: 'Final OT', home_team: '1', visiting_team: '4', home_goal_count: '4', visiting_goal_count: '5', shootout: '0' }, { teamId: '1', teamBrief: brief });
  assert.equal(otLoss.result, 'OTL');
  assert.equal(otLoss.ot_so, 'OT');

  // shootout='0' with overtime='0' => regulation
  const regLoss = gameView({ ...base, game_status: 'Final', home_team: '1', visiting_team: '4', home_goal_count: '2', visiting_goal_count: '4', overtime: '0', shootout: '0' }, { teamId: '1', teamBrief: brief });
  assert.equal(regLoss.result, 'L');
  assert.equal(regLoss.ot_so, null);
});

test('inferShootoutFlag and applyScorebarFinal infer winner side without fabricating 1', () => {
  const sbSo = { GameStatus: '3', GameStatusString: 'Final SO', GameStatusStringLong: 'Unofficial Final SO' };
  const sbOt = { GameStatus: '3', GameStatusString: 'Final OT', GameStatusStringLong: 'Unofficial Final OT' };
  assert.equal(sbIsSo(sbSo), true);
  assert.equal(sbIsOt(sbSo), false);
  assert.equal(sbIsOt(sbOt), true);
  assert.equal(sbIsFinal(sbSo), true);

  assert.equal(inferShootoutFlag({ ...sbSo, HomeGoals: '5', VisitorGoals: '4' }, '0'), '1');
  assert.equal(inferShootoutFlag({ ...sbSo, HomeGoals: '4', VisitorGoals: '5' }, '0'), '2');
  assert.equal(inferShootoutFlag({ ...sbSo, HomeGoals: '4', VisitorGoals: '5' }, ''), '2');
  assert.equal(inferShootoutFlag({ ...sbSo, HomeGoals: '4', VisitorGoals: '4' }, '0'), '0');
  assert.equal(inferShootoutFlag({ ...sbSo, HomeGoals: null, VisitorGoals: null }, '0'), '0');
  assert.equal(inferShootoutFlag({ ...sbSo, HomeGoals: '5', VisitorGoals: '4' }, '2'), '2');
  assert.equal(inferShootoutFlag({ ...sbOt, HomeGoals: '5', VisitorGoals: '4' }, '0'), '0');

  const unfinal = {
    game_id: '5999',
    final: '0',
    status: '2',
    game_status: '3rd',
    home_goal_count: '4',
    visiting_goal_count: '4',
    overtime: '0',
    shootout: '0',
  };
  const promoted = applyScorebarFinal(unfinal, { ...sbSo, HomeGoals: '4', VisitorGoals: '5' });
  assert.equal(promoted.final, '1');
  assert.equal(promoted.shootout, '2');
  assert.equal(promoted.home_goal_count, '4');
  assert.equal(promoted.visiting_goal_count, '5');
  assert.equal(promoted._official_final, false);

  const promotedTied = applyScorebarFinal(unfinal, { ...sbSo, HomeGoals: '4', VisitorGoals: '4' });
  assert.equal(promotedTied.shootout, '0');
  assert.equal(promotedTied._scorebar_so, true);
  const tiedView = gameView({ ...promotedTied, home_team: '1', visiting_team: '2', date_played: '2027-01-01', GameDateISO8601: '2027-01-01T19:00:00-04:00', venue_name: 'Amherst Stadium' });
  assert.equal(tiedView.ot_so, 'SO');
  assert.equal(tiedView.result, null);
  const winView = gameView({ ...promoted, home_team: '1', visiting_team: '2', date_played: '2027-01-01', GameDateISO8601: '2027-01-01T19:00:00-04:00', venue_name: 'Amherst Stadium' });
  assert.equal(winView.ot_so, 'SO');
  assert.equal(winView.result, 'SOL');

  const official = applyScorebarFinal({ ...unfinal, final: '1', status: '4', game_status: 'Final' }, { GameStatus: '4', GameStatusString: 'Final' });
  assert.equal(official._official_final, true);

  const downgraded = applyScorebarFinal({ ...unfinal, final: '1', status: '4', game_status: 'Final' }, { GameStatus: '3', GameStatusString: 'Unofficial Final' });
  assert.equal(downgraded._official_final, false);
});

test('pickOpponentGoals prefers standings row over lagging preview and preserves zero', () => {
  assert.deepEqual(
    pickOpponentGoals({ gf: 34, ga: 29 }, { goalsFor: 33, goalsAgainst: 30 }),
    { gf: 34, ga: 29 },
  );
  assert.deepEqual(
    pickOpponentGoals({ gf: 0, ga: 0 }, { goalsFor: 10, goalsAgainst: 12 }),
    { gf: 0, ga: 0 },
  );
  assert.deepEqual(
    pickOpponentGoals({ gf: null, ga: undefined }, { goalsFor: 33, goalsAgainst: 30 }),
    { gf: 33, ga: 30 },
  );
  assert.deepEqual(
    pickOpponentGoals(null, { goalsFor: 22, goalsAgainst: 19 }),
    { gf: 22, ga: 19 },
  );
  assert.deepEqual(
    pickOpponentGoals(null, null),
    { gf: null, ga: null },
  );
});

test('calcShotsStats uses full season results and ignores missing shots cleanly', () => {
  // 10 games with shots (first 8 have 30/40, oldest 2 have 50/20) + 2 games missing shots
  const games = [
    ...Array.from({ length: 8 }, () => ({ shots: { for: 30, against: 40 } })),
    { shots: { for: 50, against: 20 } },
    { shots: { for: 50, against: 20 } },
    { shots: null },
    { shots: { for: 35, against: null } },
  ];
  assert.deepEqual(calcShotsStats(games), {
    shots_for_pg: 34,
    shots_against_pg: 36,
    shots_sample_games: 10,
  });

  assert.deepEqual(calcShotsStats([{ shots: null }, {}]), {
    shots_for_pg: null,
    shots_against_pg: null,
    shots_sample_games: 0,
  });
});

test('calcHomeAwaySplits prefers gameCenterPreview and falls back to season_results', () => {
  const results = [
    { final: true, home: true, result: 'W' },
    { final: true, home: true, result: 'L' },
    { final: true, home: true, result: 'OTL' },
    { final: true, home: true, result: 'SOL' },
    { final: true, home: false, result: 'W' },
    { final: true, home: false, result: 'W' },
    { final: true, home: false, result: 'L' },
    { final: false, home: true, result: null },
  ];

  // No next game (ramblersSide is null) -> computes from season_results
  assert.deepEqual(calcHomeAwaySplits(results, null), {
    home: '1-1-1-1',
    away: '2-1-0-0',
  });

  // ramblersSide present -> uses formattedRecord from preview
  assert.deepEqual(
    calcHomeAwaySplits(results, {
      teamRecord: {
        home: { formattedRecord: '6-5-1-1' },
        visiting: { formattedRecord: '6-9-1-1' },
      },
    }),
    { home: '6-5-1-1', away: '6-9-1-1' },
  );

  // Empty season and no preview
  assert.deepEqual(calcHomeAwaySplits([], null), {
    home: null,
    away: null,
  });
});
