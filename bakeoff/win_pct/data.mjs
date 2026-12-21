import assert from 'node:assert/strict';
import { acquireSchedule, config, statView } from '../../scripts/hockeytech.mjs';

export function formatPct(v) {
  if (v == null || !Number.isFinite(v)) return '—';
  const thousandths = Math.round(v * 1000);
  if (thousandths >= 1000) return '1.000';
  if (thousandths <= 0) return '.000';
  return '.' + String(thousandths).padStart(3, '0');
}

function goals(value, gameId) {
  assert.ok((typeof value === 'number' || typeof value === 'string') && /^\d+$/.test(String(value)) && Number.isSafeInteger(Number(value)), `Invalid final score for game ${gameId}`);
  return Number(value);
}

export function snapshot(games, season, source = 'HockeyTech') {
  for (const g of games) {
    assert.ok(Number.isSafeInteger(g.goalsFor) && g.goalsFor >= 0 && Number.isSafeInteger(g.goalsAgainst) && g.goalsAgainst >= 0 && g.goalsFor !== g.goalsAgainst,
      `Invalid or tied final score for game ${g.id}`);
    if (g.goalsFor > g.goalsAgainst) assert.equal(g.result, 'W', `Result disagrees with final score for game ${g.id}`);
    else assert.ok(['L', 'OTL', 'SOL'].includes(g.result), `Result disagrees with final score for game ${g.id}`);
  }

  let wins = 0, losses = 0, otl = 0, sol = 0, points = 0, prevWinPct = null;
  const enriched = games.map((g, i) => {
    if (g.result === 'W') wins++;
    else if (g.result === 'OTL') otl++;
    else if (g.result === 'SOL') sol++;
    else losses++;
    points = 2 * wins + otl + sol;
    const gameNumber = i + 1;
    const winPct = wins / gameNumber;
    const ptsPct = points / (2 * gameNumber);
    const winPctDelta = i === 0 ? null : winPct - prevWinPct;
    prevWinPct = winPct;
    return {
      ...g,
      gameNumber,
      wins,
      losses,
      otl,
      sol,
      points,
      winPct,
      ptsPct,
      recordFormatted: `${wins}-${losses}-${otl}-${sol}`,
      winPctDelta,
    };
  });

  const gp = enriched.length;
  const latest = enriched.at(-1) ?? null;
  let peak = null, low = null;
  for (const g of enriched) {
    if (!peak || g.winPct > peak.winPct) peak = g;
    if (!low || g.winPct < low.winPct) low = g;
  }
  const summarize = g => g ? {
    gameNumber: g.gameNumber,
    date: g.date,
    winPct: g.winPct,
    opponent: g.opponent,
    city: g.city,
    home: g.home,
  } : null;

  const l5 = enriched.slice(-Math.min(5, gp));
  let l5Wins = 0, l5Losses = 0, l5Otl = 0, l5Sol = 0;
  for (const g of l5) {
    if (g.result === 'W') l5Wins++;
    else if (g.result === 'OTL') l5Otl++;
    else if (g.result === 'SOL') l5Sol++;
    else l5Losses++;
  }
  const last5 = {
    gp: l5.length,
    w: l5Wins,
    l: l5Losses,
    otl: l5Otl,
    sol: l5Sol,
    formatted: `${l5Wins}-${l5Losses}-${l5Otl}-${l5Sol}`,
    winPct: l5.length ? l5Wins / l5.length : null,
    results: l5.map(g => g.result),
    priorWinPct: enriched.length > 5 ? enriched[enriched.length - 6].winPct : null,
  };

  const split = homeFlag => {
    const subset = enriched.filter(g => g.home === homeFlag);
    let w = 0, l = 0, otlCount = 0, solCount = 0;
    for (const g of subset) {
      if (g.result === 'W') w++;
      else if (g.result === 'OTL') otlCount++;
      else if (g.result === 'SOL') solCount++;
      else l++;
    }
    return {
      gp: subset.length,
      w,
      l,
      otl: otlCount,
      sol: solCount,
      formatted: `${w}-${l}-${otlCount}-${solCount}`,
      winPct: subset.length ? w / subset.length : null,
    };
  };

  let streak = null;
  if (gp > 0) {
    const type = latest.result;
    let count = 0;
    for (let i = enriched.length - 1; i >= 0 && enriched[i].result === type; i--) count++;
    streak = { type, count, label: `${type}${count}` };
  }

  return {
    season,
    source,
    games: enriched,
    gamesPlayed: gp,
    record: {
      w: wins,
      l: losses,
      otl,
      sol,
      pts: points,
      formatted: `${wins}-${losses}-${otl}-${sol}`,
    },
    currentWinPct: gp ? wins / gp : null,
    currentPtsPct: gp ? points / (2 * gp) : null,
    peak: summarize(peak),
    low: summarize(low),
    latest,
    last5,
    splits: { home: split(true), road: split(false) },
    streak,
  };
}

// Fresh schedule and sheets on each event, including configured playoff season IDs.
export async function official(gameId, schedule = acquireSchedule, sheet = (game_id, season) => statView('gameSummary', { game_id, season })) {
  const { rows } = await schedule();
  const event = rows.find(r => String(r.game_id) === String(gameId));
  assert.ok(event, `Unknown game ${gameId}`);
  const teamId = config.team_id;
  const isAmherst = row => [String(row.home_team), String(row.visiting_team)].includes(teamId);
  if (!isAmherst(event) || String(event.final) !== '1') return null;
  const finals = rows.filter(r => isAmherst(r) && String(r.final) === '1');
  finals.sort((a, b) => a.date_played.localeCompare(b.date_played) || Number(a.game_id) - Number(b.game_id));
  const games = [];
  for (const row of finals) {
    const box = await sheet(String(row.game_id), String(row.season_id));
    const d = box?.details;
    assert.ok(String(d?.id) === String(row.game_id) && String(d.seasonId) === String(row.season_id) && String(d.final) === '1' &&
      String(box.homeTeam?.info?.id) === String(row.home_team) && String(box.visitingTeam?.info?.id) === String(row.visiting_team),
    'Game sheet identity/final mismatch');
    const home = String(row.home_team) === teamId;
    const city = home ? row.visiting_team_city : row.home_team_city;
    const opponent = home ? row.visiting_team_code : row.home_team_code;
    assert.ok(/^\d{4}-\d\d-\d\d$/.test(row.date_played) && d.GameDateISO8601?.slice(0, 10) === row.date_played &&
      typeof city === 'string' && city.trim().length > 0 && /^[A-Z0-9]{2,5}$/.test(opponent), 'Invalid date or opponent');
    // stats.goals is the official final, including the shootout decision (not the skaters’ goalCount).
    const homeGoals = goals(box.homeTeam?.stats?.goals, row.game_id), awayGoals = goals(box.visitingTeam?.stats?.goals, row.game_id);
    assert.ok(homeGoals !== awayGoals && homeGoals === goals(row.home_goal_count, row.game_id) && awayGoals === goals(row.visiting_goal_count, row.game_id),
      `Tied or conflicting final score for game ${row.game_id}`);
    const schedSO = row.shootout !== '0' && row.shootout !== '' && row.shootout != null;
    const schedOT = String(row.overtime ?? '0') === '1';
    const status = String(d.status ?? '');
    const sheetSO = Boolean(box.shootoutDetails) || /\bSO\b/i.test(status);
    const sheetOT = (Array.isArray(box.periods) && box.periods.length > 3) || /\bOT\d*\b/i.test(status);
    if (status) {
      assert.ok(!(schedSO && !sheetSO), `Conflicting overtime/shootout marker for game ${row.game_id}`);
      assert.ok(!(schedOT && !schedSO && !sheetOT && !sheetSO), `Conflicting overtime/shootout marker for game ${row.game_id}`);
      assert.ok(!(!schedSO && !schedOT && (sheetSO || sheetOT)), `Conflicting overtime/shootout marker for game ${row.game_id}`);
    }
    const decision = (schedSO || sheetSO) ? 'SO' : (schedOT || sheetOT) ? 'OT' : 'REG';
    const goalsFor = home ? homeGoals : awayGoals, goalsAgainst = home ? awayGoals : homeGoals;
    const result = goalsFor > goalsAgainst ? 'W' : decision === 'SO' ? 'SOL' : decision === 'OT' ? 'OTL' : 'L';
    games.push({
      id: String(row.game_id),
      seasonId: String(row.season_id),
      date: row.date_played,
      home,
      city,
      opponent,
      homeGoals,
      awayGoals,
      goalsFor,
      goalsAgainst,
      result,
      decision,
    });
  }
  return snapshot(games, config.season_label, 'HockeyTech');
}
