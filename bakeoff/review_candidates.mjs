#!/usr/bin/env node
// Preview only. This command writes a review report to stdout, never the live insights file.
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import { validate } from './build_insights.mjs';

const DAY = 864e5;
const BOARD_MAX_AGE = 30 * 60e3;
const SHORTLIST_SIZE = 6;
const boxes = games => games.map(g => `gameSummary_${g.id}`);
const lastName = name => name.split(' ').slice(1).join(' ') || name;
const dateFormat = new Intl.DateTimeFormat('en-CA', { month: 'short', day: 'numeric', timeZone: 'UTC' });
function localDate(day) {
  const date = new Date(day + 'T12:00:00Z');
  return Number.isFinite(date.getTime()) && date.toISOString().slice(0, 10) === day ? dateFormat.format(date) : null;
}
function gameStart(game) {
  const iso = game?.start_iso;
  const day = typeof iso === 'string' && localDate(iso.slice(0, 10));
  const time = day ? Date.parse(iso) : NaN;
  return Number.isFinite(time) ? { day, time } : null;
}
function expiresAfter(game, duration) {
  const start = gameStart(game);
  return start ? new Date(start.time + duration).toISOString() : null;
}
function validSaveLine(goalie) {
  return Number.isInteger(goalie?.id) && goalie.id > 0 && typeof goalie.name === 'string' &&
    Number.isInteger(goalie.sv) && Number.isInteger(goalie.sa) && goalie.sv >= 0 && goalie.sv <= goalie.sa;
}
const tally = (games, stat) => games.reduce((n, game) => n + stat(game), 0);

export function generateCandidates(board) {
  const candidates = [];
  const season = board.season_results;
  const latest = board.recent[0];
  if (!season?.length || !latest) return candidates;
  const gameEnd = g => expiresAfter(g, 3 * 3600e3);
  const recentEnd = expiresAfter(latest, 7 * DAY);
  const add = ({ topic, score, subject, evidence, verdict, ...item }) => {
    candidates.push({
      topic, score, subject, evidence, verdict,
      item: { priority: 2, confidence: 'derived', valid_until: null, sources: evidence, ...item },
    });
  };

  const lastFive = season.slice(0, 5);
  const gameScope = ['schedule', ...boxes(lastFive)];
  const near = board.next_game;
  const rows = board.standings.divisions.flatMap(d => d.rows);
  const club = rows.find(row => row.is_ramblers);
  const completedSeason = club?.gp === season.length;
  const opponents = season.filter(g => g.opp.id === near?.opponent.id);
  const other = near?.opponent?.abbr;
  const gameDate = localDate(latest.date);
  const recentWindow = gameDate && recentEnd;

  for (const player of board.skaters.filter(p => p.pos !== 'G')) {
    const name = lastName(player.name);
    const evidence = ['schedule', `player_${player.id}`];
    const games = (player.last5 ?? []).filter(r => lastFive.some(g => g.id === r.game_id));
    const last = games.find(g => g.game_id === latest.id);
    if (recentWindow && last?.pts >= 2) {
      add({
        id: `latest-skaters-${player.id}`, kind: 'player', topic: 'last-game-standout',
        player_id: player.id, subject: player.id, evidence: [...evidence, ...boxes([latest])],
        headline: `${name} had ${last.pts} points ${latest.home ? 'vs' : 'at'} ${latest.opp.abbr}`,
        detail: `${player.name} had ${last.g} goals and ${last.a} assists on ${gameDate}.`,
        stat: { value: String(last.pts), label: 'points last game' }, valid_until: recentEnd,
        score: 73 + 4 * last.pts, verdict: last.pts < 3 ? 'Two points falls short of the three-point game threshold.' : null,
      });
    }
    const points = tally(games, g => g.pts);
    if (recentWindow && games.length >= 3 && points >= 3) {
      const goals = tally(games, g => g.g);
      const assists = tally(games, g => g.a);
      add({
        id: `scoring-surge-${player.id}`, kind: 'player', topic: 'recent-scoring',
        player_id: player.id, subject: player.id, evidence,
        headline: `${name} put up ${points} points in Amherst’s last five games`,
        detail: `${player.name} had ${goals} goals and ${assists} assists in ${games.length} appearances through ${gameDate}.`,
        stat: { value: String(points), label: 'points in team’s last 5' }, valid_until: recentEnd,
        score: 70 + 3 * points, verdict: points < 7 ? 'Fewer than seven points in the five-game team window.' : null,
      });
    }
    for (const stat of ['goals', 'assists']) {
      const rank = board.league_leaders.ramblers_ranks?.[stat]?.find(r => r.id === player.id);
      if (!rank || !rank.value || rank.rank > 15) continue;
      add({
        id: `league-${stat}-${player.id}`, kind: 'player', topic: 'league-scoring',
        player_id: player.id, subject: player.id, evidence: ['league_skaters', 'statviewtype_skaters'],
        headline: rank.rank <= 10 ? `${name} is among the MHL’s top ${rank.rank <= 5 ? 5 : 10} in ${stat}` :
          `${name} ranks No. ${rank.rank} in MHL ${stat}`,
        detail: `${player.name} has ${rank.value} ${stat} this season.`,
        stat: { value: String(rank.value), label: `MHL ${stat}` },
        score: 91 - rank.rank, verdict: rank.rank > 10 ? 'Outside the MHL top ten for this stat.' : null,
      });
    }
    const stars = lastFive.flatMap(game => (game.three_stars ?? []).filter(s => s.id === player.id));
    if (recentWindow && stars.length >= 2) {
      const first = stars.filter(s => s.star === 1).length;
      add({
        id: `three-stars-${player.id}`, kind: 'player', topic: 'recent-stars',
        player_id: player.id, subject: player.id, evidence: gameScope, valid_until: recentEnd,
        headline: `${name} earned a star in ${stars.length} of the last five games`,
        detail: `${player.name} was ${first ? `first star in ${first} of those games` : `one of the three stars in ${stars.length} games`} through ${gameDate}.`,
        stat: { value: String(stars.length), label: 'three-star selections' },
        score: 76 + 5 * stars.length,
      });
    }
  }

  for (const game of lastFive) {
    const goalie = game.starting_goalie?.for;
    const valid_until = expiresAfter(game, 7 * DAY);
    const date = localDate(game.date);
    if (!validSaveLine(goalie) || goalie.sv < 32 || !valid_until || !date) continue;
    add({
      id: `save-night-${game.id}`, kind: 'goalie', topic: 'save-night',
      player_id: goalie.id, subject: goalie.id, evidence: ['schedule', ...boxes([game])],
      valid_until,
      headline: `${lastName(goalie.name)} made ${goalie.sv} saves against ${game.opp.abbr}`,
      detail: `${date} game sheet: ${goalie.sv} saves on ${goalie.sa} shots.`,
      stat: { value: String(goalie.sv), label: 'saves on the night' },
      score: 73 + Math.min(20, goalie.sv - 32) + (game.result === 'W' ? 7 : 0),
      verdict: goalie.sv < 38 ? 'Fewer than 38 saves in the game.' : null,
    });
  }

  const oneGoal = season.filter(g => Math.abs(g.score.for - g.score.against) === 1);
  if (oneGoal.length >= 4) {
    add({
      id: 'one-goal-finishes', kind: 'team', topic: 'close-games', evidence: ['schedule', 'teams_overall'],
      headline: `${oneGoal.length} Ramblers games decided by one goal`,
      detail: `${oneGoal.length} of ${season.length} games this season. Amherst won ${oneGoal.filter(g => g.result === 'W').length} of the one-goal games.`,
      stat: { value: `${oneGoal.length} / ${season.length}`, label: 'one-goal finishes' }, score: 82,
      verdict: !completedSeason ? 'Season schedule and standings disagree on game count.' :
        oneGoal.length * 2 < season.length ? 'Fewer than half of Amherst’s games were one-goal finishes.' : null,
    });
  }

  const home = season.filter(game => game.home && game.attendance > 0);
  const crowd = [...home].sort((a, b) => b.attendance - a.attendance)[0];
  if (home.length >= 3 && localDate(crowd.date)) {
    const avg = Math.round(tally(home, g => g.attendance) / home.length);
    add({
      id: 'home-crowd', kind: 'team', topic: 'local-crowd', evidence: ['schedule', 'teams_overall', ...boxes(home)],
      headline: `Amherst Stadium’s largest reported crowd was ${crowd.attendance}`,
      detail: `${crowd.attendance} against ${crowd.opp.abbr} on ${localDate(crowd.date)}. Average: ${avg} over ${home.length} reported home crowds.`,
      stat: { value: String(crowd.attendance), label: 'largest reported crowd' },
      score: 88, verdict: !completedSeason ? 'Season schedule and standings disagree on game count.' :
        crowd.attendance < 800 ? 'Peak attendance is below the 800-person threshold.' : null,
    });
  }

  const nextDate = gameStart(near)?.day;
  if (nextDate && opponents.length >= 2) {
    const close = opponents.filter(g => Math.abs(g.score.for - g.score.against) === 1);
    add({
      id: 'series-margins', kind: 'matchup', topic: 'next-matchup', evidence: ['schedule'], valid_until: gameEnd(near),
      headline: `One-goal finishes against ${other}: ${close.length}`,
      detail: `The clubs have met ${opponents.length} times. They play again ${nextDate}.`,
      stat: { value: `${close.length} / ${opponents.length}`, label: 'one-goal meetings' },
      score: 93, verdict: close.length < 2 || close.length * 2 < opponents.length ? 'Fewer than two close games or under half the season series.' : null,
    });
  }

  for (const upcoming of (board.upcoming ?? []).slice(0, 3).filter(g => g.home)) {
    const lastVisit = season.find(g => g.home && g.opp.id === upcoming.opp.id);
    const visitDate = localDate(lastVisit?.date);
    const returnDate = gameStart(upcoming)?.day;
    if (!visitDate || !returnDate || lastVisit.score.for < 5) continue;
    const opponent = upcoming.opp.abbr === 'VAL' ? 'Valley' : upcoming.opp.abbr;
    add({
      id: `last-visit-${upcoming.id}`, kind: 'matchup', topic: 'next-matchup',
      evidence: ['schedule', ...boxes([lastVisit])], valid_until: gameEnd(upcoming),
      headline: `Amherst scored ${lastVisit.score.for} last time ${opponent} visited`,
      detail: `${lastVisit.score.for}–${lastVisit.score.against} on ${visitDate}. The teams meet again at Amherst Stadium on ${returnDate}.`,
      stat: { value: String(lastVisit.score.for), label: 'goals in last home meeting' },
      score: 84 + lastVisit.score.for,
      verdict: lastVisit.score.for < 6 ? 'Under six goals in the previous home meeting.' : null,
    });
  }

  const teamDates = recentWindow && lastFive.length >= 5 ? `through ${gameDate}` : '';
  const pp = lastFive.map(game => game.pp?.for?.split('/').map(Number));
  if (teamDates && pp.every(line => line?.length === 2 && line.every(Number.isFinite))) {
    const goals = tally(pp, line => line[0]), chances = tally(pp, line => line[1]);
    if (chances >= 10) {
      add({
        id: 'power-play-form', kind: 'team', topic: 'special-teams', evidence: gameScope, valid_until: recentEnd,
        headline: `Amherst’s power play went ${goals}-for-${chances} in five games`,
        detail: `${Math.round(100 * goals / chances)}% on the power play over five games ${teamDates}.`,
        stat: { value: `${goals} / ${chances}`, label: 'power plays converted' },
        score: 88, verdict: goals / chances < 0.25 || goals < 4 ? 'Below four goals or 25% across five games.' : null,
      });
    }
  }

  for (const [key, label] of [['pp_pct', 'power play'], ['pk_pct', 'penalty kill']]) {
    if (!club || rows.length < 8 || rows.some(r => !Number.isFinite(r[key]))) continue;
    const rank = 1 + rows.filter(row => row[key] > club[key]).length;
    const tied = rows.filter(row => row[key] === club[key]).length > 1;
    add({
      id: `team-rank-${key}`, kind: 'team', topic: 'special-teams', evidence: ['teams_special', 'teams_overall'],
      headline: `The Ramblers’ ${label} is ${tied ? 'tied for' : 'No.'} ${rank} in the MHL`,
      detail: `${club[key]}% across ${club.gp} games this season.`,
      stat: { value: `${club[key]}%`, label }, score: 96 - 2 * rank,
      verdict: rank > 3 ? 'Outside the top three in the MHL.' : null,
    });
  }
  return candidates;
}

// The clock-dependent half of the factual gate. A candidate that passed when the agents started
// can fail here once the snapshot, its evidence or the story's own expiry goes stale mid-run, so
// callers that re-check a pool at a later clock treat this as freshness rather than as a defect.
// Missing or future-dated timestamps are not clock-dependent and stay with reviewCandidates.
export function freshnessProblem(board, candidate, now) {
  const asOf = Date.parse(board.generated_at);
  if (!(Number.isFinite(asOf) && asOf <= now && now - asOf < BOARD_MAX_AGE)) {
    return 'Board snapshot is missing, future-dated, or over 30 minutes old.';
  }
  const expiry = candidate.item.valid_until == null ? Infinity : Date.parse(candidate.item.valid_until);
  if (!(expiry > now)) return 'The story has expired.';
  for (const key of candidate.evidence ?? []) {
    const time = Date.parse(board.source_fetched_at?.[key] ?? null);
    const completedSheet = /^gameSummary_\d+$/.test(key) &&
      board.season_results?.some(game => key === `gameSummary_${game.id}`);
    if (Number.isFinite(time) && time <= asOf && !completedSheet && now - time >= BOARD_MAX_AGE) {
      return `Missing or stale HockeyTech timestamp for ${key}.`;
    }
  }
  return null;
}

export function reviewCandidates(board, candidates, now = Date.now(), { shortlist = true } = {}) {
  const asOf = Date.parse(board.generated_at);
  const usedTopics = new Map();
  const usedSubjects = new Map();
  const kept = [];
  const reviewed = [];
  for (const candidate of [...candidates].sort((a, b) => b.score - a.score || a.item.id.localeCompare(b.item.id))) {
    const { item, topic, subject, evidence } = candidate;
    const sources = evidence.map(key => ({ key, fetched_at: board.source_fetched_at?.[key] ?? null }));
    const sourceProblem = sources.find(({ fetched_at }) => {
      const time = Date.parse(fetched_at);
      return !Number.isFinite(time) || time > asOf;
    });
    const goalieSheet = board.season_results?.find(g => item.id === `save-night-${g.id}`);
    const recordedGoalie = goalieSheet?.starting_goalie?.for;
    const isGoalie = item.kind === 'goalie' || board.goalies.some(g => g.id === item.player_id);
    const goalieSupported = !isGoalie || (validSaveLine(recordedGoalie) && localDate(goalieSheet.date) &&
      item.valid_until === expiresAfter(goalieSheet, 7 * DAY) && recordedGoalie.id === item.player_id &&
      evidence.includes(`gameSummary_${goalieSheet.id}`) &&
      item.headline === `${lastName(recordedGoalie.name)} made ${recordedGoalie.sv} saves against ${goalieSheet.opp.abbr}` &&
      item.detail === `${localDate(goalieSheet.date)} game sheet: ${recordedGoalie.sv} saves on ${recordedGoalie.sa} shots.` &&
      item.stat?.value === String(recordedGoalie.sv));
    let reason = freshnessProblem(board, candidate, now) ??
      (!goalieSupported ? 'Goalie copy must match a completed HockeyTech game sheet.' :
        !sources.length ? 'No HockeyTech evidence attached.' :
          sourceProblem ? `Missing or stale HockeyTech timestamp for ${sourceProblem.key}.` :
            validate([item], board).join(' ') || candidate.verdict);
    if (shortlist && !reason && usedTopics.has(topic)) reason = `Same angle as higher-ranked ${usedTopics.get(topic)}.`;
    if (shortlist && !reason && subject && usedSubjects.has(subject)) reason = `Same player as higher-ranked ${usedSubjects.get(subject)}.`;
    if (shortlist && !reason && kept.length >= SHORTLIST_SIZE) reason = 'Below the six-story cutoff.';
    if (!reason) {
      kept.push(item);
      usedTopics.set(topic, item.id);
      if (subject) usedSubjects.set(subject, item.id);
    }
    reviewed.push({ ...candidate, sources, decision: reason ? 'rejected' : 'kept', reason: reason ?? 'Highest-ranked eligible story in its angle.' });
  }
  return { source_generated_at: board.generated_at, reviewed_at: new Date(now).toISOString(), kept, reviewed };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const snapshot = JSON.parse(fs.readFileSync(process.argv[2] ?? new URL('./data/board.json', import.meta.url), 'utf8'));
  const report = reviewCandidates(snapshot, generateCandidates(snapshot));
  console.log(JSON.stringify(report, null, 2));
}
