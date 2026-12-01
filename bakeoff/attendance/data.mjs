import assert from 'node:assert/strict';
import { acquireSchedule, config, statView } from '../../scripts/hockeytech.mjs';

function count(value) {
  if (value == null || value === '' || value === 0 || value === '0') return null;
  assert.ok(/^\d+$/.test(String(value)) && Number.isSafeInteger(+value) && +value > 0, 'Invalid reported attendance');
  return +value;
}
function goals(value, gameId) {
  assert.ok((typeof value === 'number' || typeof value === 'string') && /^\d+$/.test(String(value)) && Number.isSafeInteger(Number(value)), `Invalid final score for game ${gameId}`);
  return Number(value);
}
const mean = values => values.length ? Math.round(values.reduce((a, b) => a + b, 0) / values.length) : null;

export function snapshot(games, season, source = 'HockeyTech') {
  const reported = games.filter(g => g.attendance !== null);
  const high = reported.reduce((best, g) => !best || g.attendance > best.attendance ? g : best, null);
  // A three-game window with even one unknown does not have a three-game average.
  const rolling = games.map((_, i) => {
    const window = games.slice(Math.max(0, i - 2), i + 1).map(g => g.attendance);
    return window.length === 3 && !window.includes(null) ? mean(window) : null;
  });
  return { season, source, games, reported: reported.length, high, latest: games.at(-1) ?? null,
    average: mean(reported.map(g => g.attendance)), rolling };
}

// Fresh schedule and sheets on each event, including configured playoff season IDs.
export async function official(gameId, schedule = acquireSchedule, sheet = (game_id, season) => statView('gameSummary', { game_id, season })) {
  const { rows } = await schedule();
  const event = rows.find(r => String(r.game_id) === gameId);
  assert.ok(event, `Unknown game ${gameId}`);
  if (String(event.home_team) !== config.team_id || String(event.final) !== '1') return null;
  const home = rows.filter(r => String(r.home_team) === config.team_id && String(r.final) === '1');
  home.sort((a, b) => a.date_played.localeCompare(b.date_played) || Number(a.game_id) - Number(b.game_id));
  const games = [];
  for (const row of home) {
    const box = await sheet(String(row.game_id), String(row.season_id));
    const d = box.details;
    assert.ok(String(d?.id) === String(row.game_id) && String(d.seasonId) === String(row.season_id) && String(d.final) === '1' &&
      String(box.homeTeam?.info?.id) === config.team_id && String(box.visitingTeam?.info?.id) === String(row.visiting_team), 'Game sheet identity/final mismatch');
    assert.ok(/^\d{4}-\d\d-\d\d$/.test(row.date_played) && d.GameDateISO8601?.slice(0, 10) === row.date_played &&
      typeof row.visiting_team_city === 'string' && row.visiting_team_city.trim() && /^[A-Z0-9]{2,5}$/.test(row.visiting_team_code), 'Invalid date or opponent');
    const report = count(d.attendance), listing = count(row.attendance);
    assert.ok(report === null || listing === null || report === listing, `Conflicting attendance for game ${row.game_id}`);
    // stats.goals is the official final, including the shootout decision (not the skaters’ goalCount).
    const homeGoals = goals(box.homeTeam.stats?.goals, row.game_id), awayGoals = goals(box.visitingTeam.stats?.goals, row.game_id);
    assert.ok(homeGoals !== awayGoals && homeGoals === goals(row.home_goal_count, row.game_id) && awayGoals === goals(row.visiting_goal_count, row.game_id),
      `Tied or conflicting final score for game ${row.game_id}`);
    games.push({ homeGoals, awayGoals, outcome: homeGoals > awayGoals ? 'W' : 'L', id: String(row.game_id), seasonId: String(row.season_id), date: row.date_played, city: row.visiting_team_city,
      opponent: row.visiting_team_code, attendance: report ?? listing, sheet: report, schedule: listing });
  }
  return snapshot(games, config.season_label);
}
