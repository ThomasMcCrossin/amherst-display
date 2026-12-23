#!/usr/bin/env node
/**
 * Build gazette/data/edition.json for The Ramblers Gazette fan web page (amherst-display#24).
 *
 * Usage:
 *   HOCKEYTECH_API_KEY=... node scripts/build_gazette.mjs [--refresh] [--force] [--check]
 *   node scripts/build_gazette.mjs --board <board.json> [--insights <insights.json>] [--raw-dir <dir>] [--out <file>] [--force] [--check]
 *
 * Reuses bakeoff/build_board_data.mjs and bakeoff/build_insights.mjs so the Gazette shares
 * one authoritative HockeyTech snapshot and enforces the goalie rule, notability gate,
 * and individual-player positivity guard.
 */
import crypto from 'node:crypto';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { buildItems, goalieViolations, loadRaw, validate } from '../bakeoff/build_insights.mjs';
import { revealsAge } from './birth_year.mjs';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, '..');
const DEFAULT_OUT = path.join(ROOT, 'gazette', 'data', 'edition.json');
const DEFAULT_BOARD_DIR = process.env.BOARD_DATA_DIR || path.join(ROOT, 'bakeoff', 'data');

const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
const NOTABLE_MAX = { player: 10, rookie: 5, team: 3, division: 2 };
const NEGATIVE = /\b(slump|drought|struggl\w*|cold|pointless|scoreless|without a (point|goal)|hasn't|haven't|winless|worst|poor|bad|bottom)\b/i;
const FORBIDDEN_COPY = /\b(copyright clearance|image licensing|photo licensing|public[- ]use approval|rights clearance|dmca)\b/i;

const TOWN = {
  AMH: 'Amherst',
  CAM: 'Campbellton',
  CHA: 'Chaleur',
  EDM: 'Edmundston',
  GFR: 'Grand Falls',
  MIR: 'Miramichi',
  PCC: 'Pictou County',
  SWC: 'Summerside',
  TRU: 'Truro',
  VAL: 'Valley',
  WKS: 'West Kent',
  YAR: 'Yarmouth',
};

const POS_LABEL = { C: 'Centre', LW: 'Left Wing', RW: 'Right Wing', F: 'Forward', D: 'Defence', G: 'Goalie' };

function isFiniteNum(v) {
  return typeof v === 'number' && Number.isFinite(v);
}

function ord(n) {
  const s = ['th', 'st', 'nd', 'rd'];
  const v = n % 100;
  return `${n}${s[(v - 20) % 10] || s[v] || s[0]}`;
}

function notable(scope, rank) {
  return isFiniteNum(rank) && rank >= 1 && rank <= NOTABLE_MAX[scope];
}

function surname(full) {
  const parts = String(full || '').trim().split(/\s+/);
  return parts.length > 1 ? parts.slice(1).join(' ') : (parts[0] || '');
}

function headshotUrl(id) {
  return id ? `https://assets.leaguestat.com/mhl/240x240/${id}.jpg` : null;
}

function mdOf(ymd) {
  if (!ymd || ymd.length < 10) return '';
  return `${MONTHS[+ymd.slice(5, 7) - 1]} ${+ymd.slice(8, 10)}`;
}

function townName(opp) {
  if (!opp) return 'the opposition';
  return TOWN[opp.abbr] || opp.name || 'the opposition';
}

function shortClub(opp) {
  if (!opp) return 'the opposition';
  if (opp.nickname) return opp.nickname;
  if (opp.name) {
    const t = TOWN[opp.abbr];
    if (t && opp.name.startsWith(t + ' ')) return opp.name.slice(t.length + 1);
    return opp.name;
  }
  return opp.abbr || 'the opposition';
}

const NB_DASH = '\u2060–\u2060';

function scoreStr(a, b) {
  return `${a}${NB_DASH}${b}`;
}

function formatRecord(rec) {
  return rec ? String(rec).replace(/-/g, NB_DASH) : null;
}

function milestoneUnit(stat, count) {
  const s = String(stat || '').toLowerCase();
  const base = s.includes('goal') ? 'goal' : s.includes('game') ? 'game' : 'point';
  return count === 1 ? base : `${base}s`;
}

function categoryOf(kind) {
  if (kind === 'streak' || kind === 'milestone') return 'streaks';
  if (kind === 'matchup' || kind === 'gameday' || kind === 'goalie') return 'matchup';
  if (kind === 'league' || kind === 'history') return 'league';
  return 'team';
}

function buildLastGame(board) {
  const r = (board.recent || [])[0];
  if (!r || !r.score) return null;
  const opp = r.opp || {};
  const gf = r.score.for;
  const ga = r.score.against;
  const otLabel = r.ot_so === 'SO' ? 'a shootout' : r.ot_so === 'OT' ? 'overtime' : '';
  const oppLabel = opp.name || townName(opp);

  let headline;
  if (r.result === 'W') {
    if (r.ot_so) headline = `Ramblers edge ${townName(opp)} ${scoreStr(gf, ga)} in ${otLabel}`;
    else if (gf - ga >= 3) headline = `Ramblers roll past ${townName(opp)}, ${scoreStr(gf, ga)}`;
    else headline = `Ramblers top ${townName(opp)}, ${scoreStr(gf, ga)}`;
  } else if (r.ot_so) {
    headline = `Ramblers earn a point in ${scoreStr(ga, gf)} ${r.ot_so} game vs ${townName(opp)}`;
  } else {
    headline = `Ramblers fall ${scoreStr(ga, gf)} to ${oppLabel}`;
  }

  const scorers = (r.scorers || []).map(g => ({
    period: g.period,
    time: g.time,
    scorer: g.scorer,
    scorer_id: g.scorer_id ?? null,
    assists: Array.isArray(g.assists) ? g.assists : [],
    pp: Boolean(g.pp),
    sh: Boolean(g.sh),
    en: Boolean(g.en),
    gwg: Boolean(g.gwg),
  }));

  const scorerNames = [...new Set(scorers.map(s => surname(s.scorer)).filter(Boolean))];
  let deck;
  if (scorers.length) {
    const where = r.home ? 'at Amherst Stadium' : `at ${r.venue || townName(opp)}`;
    const listStr = scorerNames.length <= 3
      ? scorerNames.join(', ')
      : `${scorerNames.slice(0, 3).join(', ')} and ${scorerNames.length - 3} more`;
    deck = `${r.home ? 'Home' : 'Road'} final on ${mdOf(r.date)} ${where}. Ramblers goals from ${listStr}.`;
  } else {
    deck = `${r.home ? 'At Amherst Stadium' : `On the road against ${oppLabel}`} on ${mdOf(r.date)}${otLabel ? ` (${otLabel})` : ''}.`;
  }

  const threeStars = (r.three_stars || []).slice(0, 3).map(s => ({
    star: s.star,
    name: s.name,
    number: s.number ?? null,
    team: s.team || null,
    id: s.id ?? null,
    line: s.line || null,
    headshot_url: headshotUrl(s.id),
  }));

  return {
    id: r.id,
    date: r.date,
    start_iso: r.start_iso || null,
    home: Boolean(r.home),
    venue: r.venue || null,
    result: r.result,
    ot_so: r.ot_so || null,
    score: { for: gf, against: ga },
    opponent: {
      id: opp.id ?? null,
      name: opp.name || townName(opp),
      abbr: opp.abbr || '',
      short_name: shortClub(opp),
      logo_url: opp.logo_url || null,
    },
    headline,
    deck,
    shots: r.shots && isFiniteNum(r.shots.for) && isFiniteNum(r.shots.against)
      ? { for: r.shots.for, against: r.shots.against }
      : null,
    pp: r.pp && (r.pp.for || r.pp.against) ? { for: r.pp.for || null, against: r.pp.against || null } : null,
    pim: r.pim && isFiniteNum(r.pim.for) && isFiniteNum(r.pim.against)
      ? { for: r.pim.for, against: r.pim.against }
      : null,
    attendance: isFiniteNum(r.attendance) && r.attendance > 0 ? r.attendance : null,
    goals: (r.goals || []).map(g => ({
      team: g.team,
      mine: Boolean(g.mine),
      period: g.period,
      time: g.time,
      scorer: g.scorer,
      assists: Array.isArray(g.assists) ? g.assists : [],
      pp: Boolean(g.pp),
      sh: Boolean(g.sh),
      en: Boolean(g.en),
      gwg: Boolean(g.gwg),
    })),
    scorers,
    three_stars: threeStars,
    starting_goalie: r.starting_goalie || null,
  };
}

function isFinalStatus(status) {
  return /\bfinal\b/i.test(String(status || ''));
}

function buildPendingFinal(board) {
  const g = board.next_game;
  if (!g || !isFinalStatus(g.status)) return null;
  const opp = g.opponent || {};
  const dateStr = g.start_iso ? g.start_iso.slice(0, 10) : '';
  return {
    id: g.id,
    date: dateStr,
    start_iso: g.start_iso || null,
    home: Boolean(g.home),
    venue: g.venue || null,
    status: g.status,
    opponent: {
      id: opp.id ?? null,
      name: opp.name || townName(opp),
      abbr: opp.abbr || '',
      short_name: shortClub(opp),
    },
    notice: `Official box score pending for ${dateStr ? mdOf(dateStr) : 'the latest game'} ${g.home ? 'vs' : 'at'} ${opp.name || townName(opp)} (${g.status}). The full game recap publishes once MHL finalizes the game sheet.`,
  };
}

function buildNextGameFromUpcoming(u) {
  const opp = u.opp || {};
  return {
    id: u.id,
    start_iso: u.start_iso,
    home: Boolean(u.home),
    venue: u.venue || null,
    status: u.status || null,
    tickets_url: null,
    flo_url: null,
    headline: u.home
      ? `${shortClub(opp)} visit Amherst`
      : `Ramblers head to ${townName(opp)}`,
    opponent: {
      id: opp.id ?? null,
      name: opp.name || townName(opp),
      abbr: opp.abbr || '',
      short_name: shortClub(opp),
      division: opp.division || null,
      logo_url: opp.logo_url || null,
      record: null,
      last10: null,
      streak: null,
      pp_pct: null,
      pk_pct: null,
      top_scorer: null,
    },
    h2h_summary: null,
    h2h_this_season: [],
    starters_official: null,
    starters_label: 'Starter TBA',
    opponent_goalie_history: null,
  };
}

function buildNextGame(board) {
  const g = board.next_game;
  if (!g) return null;
  if (isFinalStatus(g.status)) {
    const replacement = (board.upcoming || []).find(u => u.id !== g.id && !isFinalStatus(u.status));
    return replacement ? buildNextGameFromUpcoming(replacement) : null;
  }
  const opp = g.opponent || {};
  const topScorer = (opp.leading_scorers || [])[0] || null;
  const officialHome = g.official_starters?.home
    ? {
        id: g.official_starters.home.id,
        name: g.official_starters.home.name,
        number: g.official_starters.home.number ?? null,
        source: g.official_starters.home.source || 'MHL game sheet',
      }
    : null;
  const officialAway = g.official_starters?.away
    ? {
        id: g.official_starters.away.id,
        name: g.official_starters.away.name,
        number: g.official_starters.away.number ?? null,
        source: g.official_starters.away.source || 'MHL game sheet',
      }
    : null;
  const hasOfficial = Boolean(officialHome || officialAway);

  let startersLabel = 'Starter TBA';
  if (hasOfficial) {
    const parts = [];
    if (officialAway) parts.push(`${officialAway.name} (away)`);
    if (officialHome) parts.push(`${officialHome.name} (home)`);
    startersLabel = `Official game-sheet starters: ${parts.join(' · ')}`;
  }

  const h2hThis = (g.h2h_this_season || [])
    .map(x => ({
      date: x.date,
      home: Boolean(x.home),
      result: x.result,
      ot_so: x.ot_so || null,
      score: x.score ? { for: x.score.for, against: x.score.against } : null,
    }))
    .sort((a, b) => String(b.date || '').localeCompare(String(a.date || '')));

  let h2hSummary = null;
  if (h2hThis.length) {
    const wins = h2hThis.filter(x => x.result === 'W').length;
    const losses = h2hThis.length - wins;
    const last = h2hThis[0];
    const lastStr = last?.score
      ? `Last met ${mdOf(last.date)}: ${last.result} ${scoreStr(last.score.for, last.score.against)}`
      : '';
    h2hSummary = `${scoreStr(wins, losses)}${lastStr ? ` · ${lastStr}` : ''}`;
  }

  // Opponent recent starts — history only, never a prediction.
  let oppGoalieHistory = null;
  const starts = opp.goalie_starts_last5 || [];
  if (starts.length) {
    const counts = new Map();
    for (const s of starts) {
      if (!s.name) continue;
      counts.set(s.name, (counts.get(s.name) || 0) + 1);
    }
    const entries = [...counts.entries()]
      .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
      .map(([name, count]) => ({ name, starts: count }));
    if (entries.length) {
      oppGoalieHistory = {
        label: `Last ${starts.length} opponent starts (history only)`,
        entries,
      };
    }
  }

  return {
    id: g.id,
    start_iso: g.start_iso,
    home: Boolean(g.home),
    venue: g.venue || null,
    status: g.status || null,
    tickets_url: g.tickets_url || null,
    flo_url: g.flo_url || null,
    headline: g.home
      ? `${shortClub(opp)} visit Amherst`
      : `Ramblers head to ${townName(opp)}`,
    opponent: {
      id: opp.id ?? null,
      name: opp.name || townName(opp),
      abbr: opp.abbr || '',
      short_name: shortClub(opp),
      division: opp.division || null,
      logo_url: opp.logo_url || null,
      record: formatRecord(opp.record?.overall),
      last10: formatRecord(opp.record?.last10),
      streak: opp.record?.streak || null,
      pp_pct: isFiniteNum(opp.pp?.percentage) ? Number(opp.pp.percentage.toFixed(1)) : null,
      pk_pct: isFiniteNum(opp.pk?.percentage) ? Number(opp.pk.percentage.toFixed(1)) : null,
      top_scorer: topScorer
        ? {
            id: topScorer.id,
            name: topScorer.name,
            number: topScorer.number ?? null,
            g: topScorer.g,
            a: topScorer.a,
            pts: topScorer.pts,
            headshot_url: topScorer.headshot_url || headshotUrl(topScorer.id),
          }
        : null,
    },
    h2h_summary: h2hSummary,
    h2h_this_season: h2hThis,
    starters_official: hasOfficial ? { home: officialHome, away: officialAway } : null,
    starters_label: startersLabel,
    opponent_goalie_history: oppGoalieHistory,
  };
}

function buildLead(board, lastGame, nextGame) {
  const meAbbr = board.team?.abbr || 'AMH';
  if (lastGame) {
    // Pick hero: prefer Ramblers three-star, else first Ramblers scorer, else scoring leader, else club crest.
    const ramblersStar = lastGame.three_stars.find(s => s.team === meAbbr && s.id);
    const firstScorer = lastGame.scorers.find(s => s.scorer_id);
    const topSkater = (board.skaters || [])[0];
    let hero;
    if (ramblersStar) {
      const ordinalStar = ramblersStar.star === 1 ? 'First Star' : ramblersStar.star === 2 ? 'Second Star' : 'Third Star';
      hero = {
        kind: 'photo',
        image_url: ramblersStar.headshot_url,
        kicker: `${ordinalStar} · ${meAbbr}`,
        title: ramblersStar.name,
        subtitle: ramblersStar.line || `vs ${lastGame.opponent.short_name}`,
      };
    } else if (firstScorer) {
      const sk = (board.skaters || []).find(s => s.id === firstScorer.scorer_id);
      const goalCount = lastGame.scorers.filter(s => s.scorer_id === firstScorer.scorer_id).length;
      hero = {
        kind: 'photo',
        image_url: sk?.headshot_url || headshotUrl(firstScorer.scorer_id),
        kicker: `Ramblers Goal Scorer`,
        title: firstScorer.scorer,
        subtitle: `${goalCount} ${goalCount === 1 ? 'goal' : 'goals'} on ${mdOf(lastGame.date)}`,
      };
    } else if (topSkater) {
      hero = {
        kind: 'photo',
        image_url: topSkater.headshot_url || headshotUrl(topSkater.id),
        kicker: 'Ramblers Scoring Leader',
        title: topSkater.name,
        subtitle: `${topSkater.g}G · ${topSkater.a}A · ${topSkater.pts} PTS`,
      };
    } else {
      hero = {
        kind: 'logo',
        image_url: board.team?.logo_url || null,
        kicker: board.team?.division || 'Maritime Hockey League',
        title: board.team?.name || 'Amherst Ramblers',
        subtitle: formatRecord(board.team_stats?.record) || '',
      };
    }

    const stats = [];
    if (lastGame.shots) {
      stats.push({ value: scoreStr(lastGame.shots.for, lastGame.shots.against), label: `Shots (${meAbbr}–${lastGame.opponent.abbr || 'OPP'})` });
    }
    if (lastGame.pp?.for) {
      stats.push({ value: lastGame.pp.for, label: 'Ramblers Power Play' });
    }
    if (lastGame.starting_goalie?.for && isFiniteNum(lastGame.starting_goalie.for.sv)) {
      stats.push({
        value: String(lastGame.starting_goalie.for.sv),
        label: `Saves (${surname(lastGame.starting_goalie.for.name)})`,
      });
    } else if (lastGame.attendance) {
      stats.push({ value: lastGame.attendance.toLocaleString('en-CA'), label: 'Attendance' });
    }
    if (stats.length < 3 && board.team_stats?.record) {
      stats.push({ value: formatRecord(board.team_stats.record), label: 'Season Record' });
    }

    const gameNo = (board.season_results || []).length || (board.team_stats?.gp ?? null);
    return {
      mode: 'recap',
      kicker: gameNo ? `Game ${gameNo} Recap · ${mdOf(lastGame.date)}` : `Last Time Out · ${mdOf(lastGame.date)}`,
      headline: lastGame.headline,
      deck: lastGame.deck,
      stats: stats.slice(0, 3),
      hero,
      note: lastGame.attendance ? `Attendance: ${lastGame.attendance.toLocaleString('en-CA')}${lastGame.venue ? ` · ${lastGame.venue}` : ''}` : (lastGame.venue || null),
    };
  }

  if (nextGame) {
    return {
      mode: 'preseason',
      kicker: 'Up Next · Season Preview',
      headline: nextGame.headline,
      deck: `${nextGame.venue || 'Maritime Hockey League'} · ${nextGame.starters_label}`,
      stats: [
        nextGame.opponent.record ? { value: nextGame.opponent.record, label: `${nextGame.opponent.abbr || 'Opp'} Record` } : null,
        isFiniteNum(nextGame.opponent.pp_pct) ? { value: `${nextGame.opponent.pp_pct.toFixed(1)}%`, label: 'Opp Power Play' } : null,
        nextGame.opponent.top_scorer ? { value: String(nextGame.opponent.top_scorer.pts), label: `${surname(nextGame.opponent.top_scorer.name)} Points` } : null,
      ].filter(Boolean),
      hero: {
        kind: 'logo',
        image_url: board.team?.logo_url || null,
        kicker: board.team?.division || 'Maritime Hockey League',
        title: board.team?.name || 'Amherst Ramblers',
        subtitle: nextGame.opponent.name,
      },
      note: nextGame.starters_label,
    };
  }

  return {
    mode: 'offseason',
    kicker: `${board.season || ''} MHL Season`.trim(),
    headline: 'Amherst Ramblers Gazette',
    deck: 'Waiting on the next game on the MHL schedule.',
    stats: [],
    hero: {
      kind: 'logo',
      image_url: board.team?.logo_url || null,
      kicker: board.team?.division || 'Maritime Hockey League',
      title: board.team?.name || 'Amherst Ramblers',
      subtitle: formatRecord(board.team_stats?.record) || '',
    },
    note: null,
  };
}

function buildLeaders(board) {
  const skaters = (board.skaters || []).filter(s => s.pos !== 'G');
  const top = skaters[0] || null;
  const ranks = board.league_leaders?.ramblers_ranks || {};
  let spotlight = null;
  if (top) {
    const ptsRank = (ranks.points || []).find(x => x.id === top.id);
    const gRank = (ranks.goals || []).find(x => x.id === top.id);
    const notableBits = [];
    if (ptsRank && notable('player', ptsRank.rank)) notableBits.push(`${ord(ptsRank.rank)} in MHL points`);
    if (gRank && notable('player', gRank.rank)) notableBits.push(`${ord(gRank.rank)} in MHL goals`);
    spotlight = {
      id: top.id,
      name: top.name,
      number: top.number ?? null,
      pos: top.pos || null,
      pos_label: POS_LABEL[top.pos] || top.pos || null,
      hometown: top.hometown ? top.hometown.replace(/,\s*$/, '') : null,
      gp: top.gp,
      g: top.g,
      a: top.a,
      pts: top.pts,
      ppg: isFiniteNum(top.ppg) ? Number(top.ppg.toFixed(2)) : null,
      headshot_url: top.headshot_url || headshotUrl(top.id),
      notable_rank_line: notableBits.length ? notableBits.join(' · ') : null,
    };
  }

  const skaterRows = skaters.slice(0, 10).map(s => {
    const last5 = s.last5 || [];
    const l5Pts = last5.reduce((n, x) => n + (x.pts || 0), 0);
    const l5G = last5.reduce((n, x) => n + (x.g || 0), 0);
    return {
      id: s.id,
      name: s.name,
      number: s.number ?? null,
      pos: s.pos || '',
      rookie: Boolean(s.rookie),
      gp: s.gp,
      g: s.g,
      a: s.a,
      pts: s.pts,
      ppg: isFiniteNum(s.ppg) ? Number(s.ppg.toFixed(2)) : null,
      pp_goals: s.pp_goals ?? 0,
      last5_line: last5.length ? `${l5G}G, ${l5Pts}P in ${last5.length}` : null,
    };
  });

  const milestones = (board.milestones_near || [])
    .filter(m => isFiniteNum(m.needs) && m.needs > 0)
    .slice(0, 6)
    .map(m => ({
      id: m.id,
      name: m.name,
      number: m.number ?? null,
      current: m.current,
      milestone: m.milestone,
      needs: m.needs,
      stat: m.stat,
      summary: `${m.needs} ${milestoneUnit(m.stat, m.needs)} from ${m.milestone} ${m.stat}`,
    }));

  return { spotlight, skaters: skaterRows, milestones };
}

function buildCreaseWatch(board) {
  const goalies = (board.goalies || []).map(g => ({
    id: g.id,
    name: g.name,
    number: g.number ?? null,
    hometown: g.hometown ? g.hometown.replace(/,\s*$/, '') : null,
    headshot_url: g.headshot_url || headshotUrl(g.id),
    gp: g.gp ?? 0,
    gs: g.gs ?? 0,
    w: g.w ?? 0,
    l: g.l ?? 0,
    otl: (g.otl ?? 0) + (g.sol ?? 0),
    sv_pct: isFiniteNum(g.sv_pct) ? Number(g.sv_pct.toFixed(3)) : null,
    gaa: isFiniteNum(g.gaa) ? Number(g.gaa.toFixed(2)) : null,
    so: g.so ?? 0,
    last_start_date: g.last_start_date || null,
    recent_starts: (g.recent_games || [])
      .filter(rg => rg.started)
      .slice(0, 5)
      .map(rg => ({
        date: rg.date,
        opp: rg.opp || '',
        dec: rg.dec || '',
        sv: rg.sv ?? null,
        sa: rg.sa ?? null,
        ga: rg.ga ?? null,
      })),
  }));

  return {
    disclaimer: 'Season stats and recent starts — plain facts only, never a starter forecast.',
    goalies,
  };
}

function buildStandings(board) {
  const divisions = board.standings?.divisions || [];
  const div = divisions.find(d => (d.rows || []).some(r => r.is_ramblers)) || divisions[0];
  if (!div) return null;
  const rows = (div.rows || []).map(r => ({
    rank: r.rank,
    team: r.team,
    abbr: r.abbr,
    logo_url: r.logo_url || null,
    is_ramblers: Boolean(r.is_ramblers),
    gp: r.gp,
    w: r.w,
    l: r.l,
    ot: (r.otl || 0) + (r.sol || 0),
    pts: r.pts,
    diff: r.diff,
    streak: r.streak || '',
    last10: formatRecord(r.last10) || '',
  }));

  const me = rows.find(r => r.is_ramblers);
  const shortDiv = div.name.replace(/^Eastlink\s+/i, '');
  let headline = `${div.name} Standings`;
  if (me) {
    if (me.rank === 1) {
      headline = `Ramblers lead ${shortDiv} with ${me.pts} points`;
    } else {
      const ahead = rows[me.rank - 2];
      const gap = ahead ? ahead.pts - me.pts : null;
      const fourth = rows[3];
      if (me.rank > 4 && fourth) {
        const back = fourth.pts - me.pts;
        headline = `${ord(me.rank)} in ${shortDiv}, ${back} ${back === 1 ? 'point' : 'points'} out of a playoff spot`;
      } else if (ahead && gap !== null) {
        headline = `${ord(me.rank)} in ${shortDiv}, ${gap === 0 ? 'tied with' : `${gap} ${gap === 1 ? 'point' : 'points'} back of`} ${ahead.abbr}`;
      }
    }
  }

  const ts = board.team_stats || {};
  const lr = ts.league_ranks || {};
  const ofTeams = lr.of_teams || 12;
  const rankBadge = (r) => (notable('team', r) ? `${ord(r)} of ${ofTeams}` : null);

  const teamNumbers = [
    ts.record ? { value: formatRecord(ts.record), label: 'Overall Record', badge: notable('division', ts.division_rank) ? `${ord(ts.division_rank)} in ${shortDiv}` : null } : null,
    ts.home && ts.away ? { value: `${formatRecord(ts.home)}`, label: `Home · Road ${formatRecord(ts.away)}`, badge: null } : null,
    isFiniteNum(ts.gf_pg) ? { value: ts.gf_pg.toFixed(2), label: 'Goals For / Game', badge: rankBadge(lr.gf) } : null,
    isFiniteNum(ts.ga_pg) ? { value: ts.ga_pg.toFixed(2), label: 'Goals Against / Game', badge: rankBadge(lr.ga) } : null,
    isFiniteNum(ts.pp_pct) ? { value: `${ts.pp_pct.toFixed(1)}%`, label: 'Power Play', badge: rankBadge(lr.pp_pct) } : null,
    isFiniteNum(ts.pk_pct) ? { value: `${ts.pk_pct.toFixed(1)}%`, label: 'Penalty Kill', badge: rankBadge(lr.pk_pct) } : null,
  ].filter(Boolean);

  return {
    division_name: div.name,
    playoff_cutoff: 4,
    playoff_format: board.standings?.playoff_format || 'Top 4 teams in each division qualify for playoffs.',
    headline,
    rows,
    team_numbers: teamNumbers,
  };
}

function buildRecentForm(board) {
  return (board.recent || []).slice(0, 8).map(r => ({
    id: r.id,
    date: r.date,
    home: Boolean(r.home),
    result: r.result,
    ot_so: r.ot_so || null,
    score: r.score ? { for: r.score.for, against: r.score.against } : null,
    opponent: {
      name: r.opp?.name || townName(r.opp),
      abbr: r.opp?.abbr || '',
      short_name: shortClub(r.opp),
      logo_url: r.opp?.logo_url || null,
    },
    scorers_count: (r.scorers || []).length,
  }));
}

function buildUpcoming(board) {
  return (board.upcoming || [])
    .filter(g => !isFinalStatus(g.status))
    .slice(0, 7)
    .map(g => ({
      id: g.id,
      start_iso: g.start_iso,
      home: Boolean(g.home),
      venue: g.venue || null,
      opponent: {
        name: g.opp?.name || townName(g.opp),
        abbr: g.opp?.abbr || '',
        short_name: shortClub(g.opp),
        logo_url: g.opp?.logo_url || null,
      },
    }));
}

function dedupeStorylines(items) {
  // Suppress last5-capped active-{points,goals}-<id> when a longer full-season
  // streak-{points,goals}-<id> already exists for the same player.
  const seasonStreaks = new Set();
  for (const it of items) {
    const m = /^streak-(points|goals)-(\d+)$/.exec(String(it.id || ''));
    if (m) seasonStreaks.add(`${m[1]}-${m[2]}`);
  }
  return items.filter(it => {
    const m = /^active-(points|goals)-(\d+)$/.exec(String(it.id || ''));
    return !(m && seasonStreaks.has(`${m[1]}-${m[2]}`));
  });
}

export function editionContentHash(edition) {
  // Exclude build/snapshot timestamps so unchanged off-day refreshes stay idempotent.
  const { built_at, source_generated_at, content_hash, ...stable } = edition;
  void built_at;
  void source_generated_at;
  void content_hash;
  return crypto.createHash('sha256').update(JSON.stringify(stable)).digest('hex');
}

export function buildEdition(board, insights, opts = {}) {
  if (!board || typeof board !== 'object') throw new Error('board snapshot is required');
  // The edition is public: no birthdays or exact ages, including from a supplied private insights file.
  const rawItems = (insights?.items ?? buildItems(board, { raw: opts.raw ?? {}, publicCopy: true }).items)
    .filter(it => ![it.id, it.headline, it.detail].some(revealsAge));
  const sortedItems = dedupeStorylines([...rawItems])
    .sort((a, b) => (a.priority ?? 99) - (b.priority ?? 99) || String(a.id).localeCompare(String(b.id)))
    .map(it => ({
      ...it,
      category: categoryOf(it.kind),
    }));

  const lastGame = buildLastGame(board);
  const pendingFinal = buildPendingFinal(board);
  const nextGame = buildNextGame(board);
  const lead = buildLead(board, lastGame, nextGame);
  const editionNumber = (board.season_results || []).length || (board.team_stats?.gp ?? (board.recent || []).length);

  const edition = {
    schema_version: 1,
    built_at: opts.builtAt || new Date().toISOString(),
    source_generated_at: board.generated_at || null,
    edition: {
      number: editionNumber,
      season: board.season || '2026-27',
      dateline: 'Amherst, N.S.',
      published_for_game: lastGame
        ? {
            id: lastGame.id,
            date: lastGame.date,
            result: lastGame.result,
            ot_so: lastGame.ot_so,
            score_line: scoreStr(lastGame.score.for, lastGame.score.against),
            opponent: lastGame.opponent.name,
            opponent_abbr: lastGame.opponent.abbr,
            home: lastGame.home,
          }
        : null,
    },
    team: {
      id: board.team?.id ?? 1,
      name: board.team?.name || 'Amherst Ramblers',
      abbr: board.team?.abbr || 'AMH',
      nickname: board.team?.nickname || 'Ramblers',
      division: board.team?.division || 'Eastlink South',
      logo_url: board.team?.logo_url || null,
    },
    pending_final: pendingFinal,
    lead,
    last_game: lastGame,
    next_game: nextGame,
    storylines: sortedItems,
    leaders: buildLeaders(board),
    crease_watch: buildCreaseWatch(board),
    standings: buildStandings(board),
    recent_form: buildRecentForm(board),
    upcoming: buildUpcoming(board),
    copyright: board.copyright || 'Official statistics provided by Maritime Hockey League. Powered by HockeyTech.com',
  };

  edition.content_hash = editionContentHash(edition);
  const errors = validateEdition(edition, board);
  if (errors.length) {
    throw new Error(`Gazette validation failed:\n- ${errors.join('\n- ')}`);
  }
  return edition;
}

export function validateEdition(edition, board) {
  const errs = [];
  if (!edition || typeof edition !== 'object') return ['edition is missing'];

  // 1. Validate all storylines with the canonical insights engine validator.
  const storyErrs = validate(edition.storylines || [], board);
  errs.push(...storyErrs);

  // 2. Goalie-rule check across every generated Gazette text surface.
  const goalieNames = [
    ...(board.goalies || []).map(g => g.name),
    ...(board.next_game?.opponent?.goalies || []).map(g => g.name),
    ...(board.recent || []).flatMap(r => [r.starting_goalie?.for?.name, r.starting_goalie?.against?.name].filter(Boolean)),
  ].flatMap(n => [n, surname(n)]);

  const textItems = [
    { id: 'lead', headline: edition.lead?.headline || '', detail: `${edition.lead?.deck || ''} ${edition.lead?.note || ''}` },
    ...(edition.last_game ? [{ id: 'last_game', headline: edition.last_game.headline || '', detail: edition.last_game.deck || '' }] : []),
    ...(edition.next_game ? [{ id: 'next_game', headline: edition.next_game.headline || '', detail: `${edition.next_game.starters_label || ''} ${edition.next_game.opponent_goalie_history?.label || ''}` }] : []),
    { id: 'crease_watch', headline: 'Crease Watch', detail: edition.crease_watch?.disclaimer || '' },
    ...(edition.standings ? [{ id: 'standings', headline: edition.standings.headline || '', detail: edition.standings.playoff_format || '' }] : []),
  ];
  errs.push(...goalieViolations(textItems, goalieNames));

  // 3. Official starters discipline (only when next_game matches board.next_game).
  const boardNextIsSame = Boolean(edition.next_game && board.next_game && edition.next_game.id === board.next_game.id);
  const boardStarters = boardNextIsSame ? board.next_game?.official_starters : null;
  const hasBoardStarter = Boolean(boardStarters?.home || boardStarters?.away);
  if (edition.next_game) {
    if (!hasBoardStarter && edition.next_game.starters_official) {
      errs.push('next_game.starters_official populated without board official_starters');
    }
    if (!hasBoardStarter && edition.next_game.starters_label !== 'Starter TBA') {
      errs.push(`next_game.starters_label must be "Starter TBA" when no official starters exist (got "${edition.next_game.starters_label}")`);
    }
  }

  // 4. Junk, negativity on individual Ramblers (editorial fields; storylines covered by insights validate()),
  // and forbidden licensing/public-use nudges.
  const ramblerSurnames = [...(board.skaters || []), ...(board.goalies || [])]
    .map(p => surname(p.name))
    .filter(n => n.length > 3);

  for (const item of textItems) {
    const full = `${item.headline} ${item.detail}`;
    if (/undefined|\bnull\b|NaN|\[object/.test(full)) errs.push(`${item.id}: junk token in "${full}"`);
    if (ramblerSurnames.some(n => full.includes(n)) && NEGATIVE.test(full)) {
      errs.push(`${item.id}: negative wording about a Ramblers player in "${full}"`);
    }
    if (FORBIDDEN_COPY.test(full)) errs.push(`${item.id}: forbidden licensing/approval nudge in "${full}"`);
  }

  // 5. Notability gate on standings team-number badges & spotlight rank line.
  for (const tn of edition.standings?.team_numbers || []) {
    if (tn.badge) {
      const m = /^(\d+)(?:st|nd|rd|th)/.exec(tn.badge);
      if (m) {
        const rank = Number(m[1]);
        const cap = tn.label === 'Overall Record' ? NOTABLE_MAX.division : NOTABLE_MAX.team;
        if (rank > cap) errs.push(`standings badge violates notability gate: "${tn.badge}" on ${tn.label}`);
      }
    }
  }
  if (edition.leaders?.spotlight?.notable_rank_line) {
    for (const m of edition.leaders.spotlight.notable_rank_line.matchAll(/(\d+)(?:st|nd|rd|th)/g)) {
      if (Number(m[1]) > NOTABLE_MAX.player) {
        errs.push(`spotlight rank violates notability gate: "${edition.leaders.spotlight.notable_rank_line}"`);
      }
    }
  }

  return errs;
}

function parseArgs(argv) {
  const args = { board: null, insights: null, rawDir: null, out: DEFAULT_OUT, refresh: false, force: false, check: false };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--board') args.board = argv[++i];
    else if (a === '--insights') args.insights = argv[++i];
    else if (a === '--raw-dir') args.rawDir = argv[++i];
    else if (a === '--out') args.out = argv[++i];
    else if (a === '--refresh') args.refresh = true;
    else if (a === '--force') args.force = true;
    else if (a === '--check') args.check = true;
    else throw new Error(`Unknown argument: ${a}`);
  }
  return args;
}

function main() {
  const args = parseArgs(process.argv.slice(2));
  let boardPath = args.board;
  let rawDir = args.rawDir;

  if (!boardPath) {
    const dataDir = DEFAULT_BOARD_DIR;
    const builderArgs = [path.join(ROOT, 'bakeoff', 'build_board_data.mjs')];
    if (args.refresh) builderArgs.push('--refresh');
    execFileSync(process.execPath, builderArgs, {
      cwd: ROOT,
      env: { ...process.env, BOARD_DATA_DIR: dataDir },
      stdio: 'inherit',
    });
    boardPath = path.join(dataDir, 'board.json');
    if (!rawDir) rawDir = path.join(dataDir, 'raw');
  } else if (!rawDir) {
    const candidateRaw = path.join(path.dirname(path.resolve(boardPath)), 'raw');
    if (fs.existsSync(candidateRaw)) rawDir = candidateRaw;
  }

  const board = JSON.parse(fs.readFileSync(boardPath, 'utf8'));
  const raw = rawDir ? loadRaw(rawDir) : {};
  const insights = args.insights
    ? JSON.parse(fs.readFileSync(args.insights, 'utf8'))
    : { generated_at: new Date().toISOString(), source_generated_at: board.generated_at, items: buildItems(board, { raw, publicCopy: true }).items };

  const edition = buildEdition(board, insights, { raw });

  if (args.check) {
    console.log(`[gazette] check OK: edition #${edition.edition.number}, ${edition.storylines.length} storylines, hash=${edition.content_hash.slice(0, 12)}`);
    return;
  }

  const outPath = path.resolve(args.out);
  if (!args.force && fs.existsSync(outPath)) {
    try {
      const prior = JSON.parse(fs.readFileSync(outPath, 'utf8'));
      if (prior?.content_hash === edition.content_hash) {
        console.log(`[gazette] unchanged (edition #${edition.edition.number}, hash=${edition.content_hash.slice(0, 12)}); kept ${path.relative(ROOT, outPath)}`);
        return;
      }
    } catch {
      // Malformed prior file; rewrite cleanly.
    }
  }

  fs.mkdirSync(path.dirname(outPath), { recursive: true });
  const tmpPath = `${outPath}.${process.pid}.tmp`;
  fs.writeFileSync(tmpPath, JSON.stringify(edition, null, 2) + '\n');
  fs.renameSync(tmpPath, outPath);
  console.log(`[gazette] wrote ${path.relative(ROOT, outPath)} (edition #${edition.edition.number}, ${edition.storylines.length} storylines, hash=${edition.content_hash.slice(0, 12)})`);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main();
}
