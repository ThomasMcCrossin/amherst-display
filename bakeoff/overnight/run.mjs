import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import {
  closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, readdirSync, renameSync, rmSync, writeFileSync,
} from 'node:fs';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { approve, candidatePool, checkSnapshot, factBank, FreshnessFailure, InvalidAgentPayload, revision } from './cards.mjs';
import { invalidateAgent, runAgent } from './agent.mjs';

const here = fileURLToPath(new URL('..', import.meta.url));
const readJson = filename => JSON.parse(readFileSync(filename, 'utf8'));
const iso = now => new Date(now).toISOString();
const feedName = 'overnight-storylines.json';

function syncDirectory(directory) {
  const handle = openSync(directory, 'r');
  try { fsyncSync(handle); } finally { closeSync(handle); }
}

export function atomicWrite(filename, content) {
  const temporary = path.join(path.dirname(filename), `.${path.basename(filename)}-${randomUUID()}`);
  try {
    const handle = openSync(temporary, 'wx', 0o600);
    try {
      writeFileSync(handle, content);
      fsyncSync(handle);
    } finally {
      closeSync(handle);
    }
    renameSync(temporary, filename);
    syncDirectory(path.dirname(filename));
  } finally {
    rmSync(temporary, { force: true });
  }
}

const save = (filename, value) => atomicWrite(filename, JSON.stringify(value, null, 2) + '\n');
function readOptional(filename) {
  try { return readFileSync(filename); } catch (error) {
    if (error.code !== 'ENOENT') throw error;
    return null;
  }
}

const DAY = 86_400_000;
const RECENT_DAYS = 7;

// Recent official finals, newest first. season_results is already newest-first.
function recentFinals(board, now) {
  return (board.season_results ?? []).filter(game => {
    const started = Date.parse(game.start_iso);
    return game.final && Number.isSafeInteger(game.id) &&
      started <= now && now - started < RECENT_DAYS * DAY;
  });
}

function gameFor(board, id) {
  return [...(board?.season_results ?? []), ...(board?.recent ?? [])]
    .find(game => String(game.id) === String(id)) ?? null;
}

const publishedFile = (state, id) => path.join(state, String(id), 'published.json');
const archivedFile = (state, id) => path.join(state, String(id), 'archived.json');
const unavailableFile = (state, id) => path.join(state, String(id), 'archive-unavailable.json');

// A final is terminally handled once it is the served revision, an archived review, or a
// reviewed refusal that records why no safe archive exists.
export function gameSettled(state, id) {
  return [publishedFile, archivedFile, unavailableFile].some(file => existsSync(file(state, id)));
}

// Older finals are archived from the same fresh official snapshot, scoped to the games that had
// been played when the archived final was. The freshest final stays the live source, and this view
// keeps "last game" wording honest for the archived game instead of the newest one.
// The recent window is derived from the official season rows themselves (the board builds it as a
// prefix of those rows), so a truncated or stale recent list can never strand an archive by
// hiding a final the season rows still carry. Only the game window is scoped here: team and player
// season aggregates, league ranks and goalie season lines remain the present snapshot, so archived
// copy must never present one of those as if it were the value as of this older final.
function archiveRecent(board, played) {
  assert.ok(Array.isArray(board.recent) && board.recent.length > 0, 'Fresh snapshot has no recent games window');
  const official = new Map(board.season_results.map(game => [String(game.id), game]));
  for (const game of board.recent) {
    assert.deepEqual(game, official.get(String(game.id)),
      `Recent game ${game.id} disagrees with the official season rows`);
  }
  return played.slice(0, board.recent.length);
}

export function archiveView(board, id) {
  assert.notEqual(revision(board)?.[0], id, 'The freshest final publishes live, never to the archive');
  const target = board.season_results?.find(game => game.id === id);
  assert.ok(target?.final, `Game ${id} is not an official final in the fresh snapshot`);
  const start = Date.parse(target.start_iso);
  assert.ok(Number.isFinite(start), `Game ${id} has no usable start time`);
  const played = board.season_results.filter(game => Date.parse(game.start_iso) <= start);
  assert.equal(played[0]?.id, id, 'Archived final is not the newest game through its own date');
  const recent = archiveRecent(board, played);
  assert.equal(recent[0]?.id, id, 'Archived final is missing from recent games');
  return { ...board, season_results: played, recent };
}

// The archive view is a projection of one already-validated fresh snapshot, never a second
// source: every field except the scoped season/recent window must be the fresh snapshot itself.
export function checkArchiveView(board, view, id) {
  const expected = archiveView(board, id);
  assert.deepEqual(view.season_results, expected.season_results,
    'Archived snapshot is not the fresh official season prefix');
  assert.deepEqual(view.recent, expected.recent, 'Archived recent games are not the fresh official prefix');
  assert.equal(revision(view)?.[0], id, 'Archived snapshot does not start at the archived final');
}

export function selectGame(board, settled, now, forceGame) {
  const finals = (board.season_results ?? []).filter(game => game.final && Number.isSafeInteger(game.id));
  const observed = revision(board)?.[0] ?? finals[0]?.id ?? null;
  if (forceGame !== undefined) {
    assert.equal(observed, forceGame, 'Manual rehearsal must name the latest official final');
  } else {
    const hour = Number(new Intl.DateTimeFormat('en-CA', {
      timeZone: 'America/Halifax', hourCycle: 'h23', hour: 'numeric',
    }).format(new Date(now)));
    if (hour < 1 || hour >= 6) return { status: 'outside-overnight-window' };
  }
  if (!observed) return { status: 'no-final' };
  const recent = recentFinals(board, now);
  if (!recent.length || recent[0].id !== observed) return { status: 'no-recent-final', game_id: observed };
  // The freshest unpublished final always publishes live first: the served feed and the curated
  // storyline card both key on the latest final's revision. Only once that is terminal does an
  // older unpublished final inside the same seven-day window get a reviewed archive, newest
  // first, so a failure on one never strands the next.
  if (!settled(observed)) return { status: 'new-final', game_id: observed };
  // A forced rehearsal names one game: it never reaches into a different archive final.
  if (forceGame !== undefined) return { status: 'already-published', game_id: observed };
  const older = recent.slice(1).find(game => !settled(game.id));
  if (older) return { status: 'archive-final', game_id: older.id, latest_id: observed };
  return { status: 'already-published', game_id: observed };
}

function rollback(transaction, pending, liveFile = transaction.liveFile) {
  const accepted = path.join(transaction.game, 'published.json');
  if (!existsSync(accepted)) {
    const current = readOptional(liveFile);
    const candidate = readFileSync(path.join(transaction.run, 'feed.json'));
    // A crash between the journal and rename leaves the previous feed in place.
    if (current?.equals(candidate)) {
      if (transaction.had_previous) {
        atomicWrite(liveFile, readFileSync(path.join(transaction.run, 'previous.json')));
      } else {
        rmSync(liveFile);
        syncDirectory(path.dirname(liveFile));
      }
    }
  }
  rmSync(pending);
  syncDirectory(path.dirname(pending));
}

export async function publish({ game, run, liveFile, pending, feed, receipt, verify }) {
  const accepted = path.join(game, 'published.json');
  assert.ok(!existsSync(accepted), 'Cannot replace an accepted game');
  const previous = readOptional(liveFile);
  const transaction = { game, run, liveFile, had_previous: previous !== null };
  save(path.join(run, 'feed.json'), feed);
  if (previous !== null) atomicWrite(path.join(run, 'previous.json'), previous);
  save(pending, transaction);
  let committed = false;
  try {
    atomicWrite(liveFile, readFileSync(path.join(run, 'feed.json')));
    await verify(feed, run);
    save(accepted, receipt());
    committed = true;
  } finally {
    if (!committed) rmSync(accepted, { force: true });
    rollback(transaction, pending);
  }
}

function buildSnapshot(run) {
  const result = spawnSync('bash', ['-c', 'set -a; . "$1"; set +a; shift; exec "$@"', 'storyline-snapshot',
    path.join(process.env.HOME, '.local/state/watch-rams/amherst-highlights.env'), process.execPath,
    path.join(here, 'build_board_data.mjs'), '--refresh'], {
    env: { ...process.env, BOARD_DATA_DIR: run }, encoding: 'utf8', timeout: 240_000, killSignal: 'SIGKILL',
  });
  writeFileSync(path.join(run, 'snapshot-build.log'), (result.stdout ?? '') + (result.stderr ?? ''));
  assert.equal(result.status, 0, `HockeyTech refresh failed (see ${run}/snapshot-build.log)`);
}

function checkOfficialSheets(run, board) {
  for (const game of board.season_results) {
    const box = readJson(path.join(run, 'raw', `gameSummary_${game.id}.json`));
    const [home, away] = [box.homeTeam, box.visitingTeam];
    const [mine, opponent] = game.home ? [home, away] : [away, home];
    assert.ok(box.details.final === '1' && Number(box.details.id) === game.id &&
      Number(mine.info.id) === board.team.id && Number(opponent.info.id) === game.opp.id &&
      Number(mine.stats.goals) === game.score.for && Number(opponent.stats.goals) === game.score.against,
    `Official schedule and final sheet disagree for game ${game.id}`);
  }
}

function callAttendance(id) {
  // Bound the whole process group, including shell setup, Chrome and the review agent.
  return spawnSync('timeout', ['--kill-after=5s', '7m', 'bash', path.join(here, 'attendance/postgame.sh'), String(id)], {
    cwd: path.dirname(here), encoding: 'utf8',
  });
}

const attendanceState = () => process.env.ATTENDANCE_GRAPH_STATE ??
  path.join(process.env.HOME ?? '', '.local/state/watch-rams/attendance-graph');

// Attendance already accepted into the graph's live dataset, or undefined when the game
// (or whole dataset) is not published yet.
function acceptedAttendance(id) {
  try {
    const data = JSON.parse(readFileSync(path.join(attendanceState(), 'current', 'data.json'), 'utf8'));
    const game = (Array.isArray(data.games) ? data.games : []).find(row => String(row.id) === String(id));
    return game ? game.attendance : undefined;
  } catch {
    return undefined;
  }
}

const reportedCount = value => Number.isSafeInteger(value) && value > 0 ? value : null;

function settledAcknowledged(previous) {
  try {
    const acknowledged = JSON.parse(previous);
    return acknowledged?.status === 'ok' && acknowledged.output?.trim() !== 'ineligible';
  } catch {
    // A truncated receipt must not wedge every future tick; re-run the hook instead.
    return false;
  }
}

// The hook already refused this exact official crowd. Another review of unchanged input would
// only burn inference, so the row waits for a different count instead.
function refusedSameCrowd(previous, reported) {
  try {
    const prior = JSON.parse(previous);
    return prior?.status === 'ineligible' && prior.reported === reported;
  } catch {
    return false;
  }
}

export function runAttendance(state, id, now, replay = false, invoke = callAttendance, board = null) {
  if (process.env.BOARD_ATTENDANCE_HOOK !== '1') return 'disabled';
  const eventDir = path.join(state, 'home-finals');
  const event = path.join(eventDir, `${id}.json`);
  if (board) {
    const game = gameFor(board, id);
    if (!game || !game.final) return 'not-final';
    if (!game.home) return 'not-home';
    // A home final accepted before the event file existed still needs its record and crowd.
    if (!existsSync(event)) {
      mkdirSync(eventDir, { recursive: true, mode: 0o700 });
      save(event, { game_id: id, snapshot: null, source_generated_at: board.generated_at ?? null, backfilled: true });
    }
  }
  if (!existsSync(event)) return 'no-event';
  const statusFile = path.join(eventDir, `${id}-attendance.json`);
  const previous = readOptional(statusFile);
  if (!replay) {
    if (board) {
      const accepted = acceptedAttendance(id);
      const reported = reportedCount(Number(gameFor(board, id)?.attendance));
      // Publish a new home final even before its crowd arrives. Once its gap is accepted,
      // wait for a positive official count; transient hook failures are still retryable.
      if (reportedCount(accepted) !== null || (reported === null && accepted === null) ||
        (reported === null && settledAcknowledged(previous)) || refusedSameCrowd(previous, reported)) return 'settled';
    } else if (previous !== null && settledAcknowledged(previous)) return 'settled';
  }
  const result = invoke(id);
  const output = result.stdout?.trim() ?? '';
  const status = result.status !== 0 ? 'failed' : output === 'ineligible' ? 'ineligible' :
    (output === 'unchanged' || output.startsWith('accepted ')) ? 'ok' : 'failed';
  const reported = board ? reportedCount(Number(gameFor(board, id)?.attendance)) : null;
  save(statusFile, { status, reported, attempted_at: iso(now), exit_code: result.status,
    error: result.error?.message ?? null, output: (result.stdout ?? '') + (result.stderr ?? '') });
  if (status !== 'ok') console.error(`Attendance hook ${status} for ${id}; see ${statusFile}`);
  return status;
}

// One hook run rebuilds the whole home-crowd graph, so the rows are visited newest-first and every
// row that still needs the hook gets its turn: an ineligible or failed newest row never starves an
// older row's late crowd. Rows with nothing new settle without starting the hook. An explicit
// replay names one game; every other home final keeps the normal accepted-crowd guard.
export function reconcileAttendance(state, board, now, replayGame = null, invoke = callAttendance) {
  if (process.env.BOARD_ATTENDANCE_HOOK !== '1') return { status: 'disabled', results: [] };
  const homeFinals = recentFinals(board, now).filter(game => game.home);
  if (!homeFinals.length) return { status: 'no-home-final', results: [] };
  const results = [];
  for (const game of homeFinals) {
    const replay = replayGame != null && String(game.id) === String(replayGame);
    const status = runAttendance(state, game.id, now, replay, invoke, board);
    if (['ok', 'failed', 'ineligible'].includes(status)) results.push({ game_id: game.id, status });
  }
  return { status: results.length ? 'ran' : 'settled', results };
}

function callWinPct(id) {
  return spawnSync('timeout', ['--kill-after=5s', '7m', 'bash', path.join(here, 'win_pct/postgame.sh'), String(id)], {
    cwd: path.dirname(here), encoding: 'utf8',
  });
}

const winPctState = () => process.env.WIN_PCT_GRAPH_STATE ??
  path.join(process.env.HOME ?? '', '.local/state/watch-rams/win-pct-graph');

// The winning-percentage game already accepted into the graph's live dataset, or null when the
// game (or whole dataset) is not published yet.
function acceptedWinPctGame(id) {
  try {
    const data = JSON.parse(readFileSync(path.join(winPctState(), 'current', 'data.json'), 'utf8'));
    return (Array.isArray(data.games) ? data.games : []).find(row => String(row.id) === String(id)) ?? null;
  } catch {
    return null;
  }
}

// Official final scores and results are the graph's settled input: a later league scoring or
// overtime correction changes the signature and re-runs the hook automatically.
function gameSignature(game) {
  const goalsFor = game?.score?.for;
  const goalsAgainst = game?.score?.against;
  const result = game?.result;
  if (!Number.isSafeInteger(goalsFor) || !Number.isSafeInteger(goalsAgainst) || typeof result !== 'string') return null;
  return `${goalsFor}-${goalsAgainst}:${result}`;
}

function acceptedSignature(row) {
  const goalsFor = row?.goalsFor;
  const goalsAgainst = row?.goalsAgainst;
  const result = row?.result;
  if (!Number.isSafeInteger(goalsFor) || !Number.isSafeInteger(goalsAgainst) || typeof result !== 'string') return null;
  return `${goalsFor}-${goalsAgainst}:${result}`;
}

function refusedSameWinPct(previous, signature) {
  try {
    const prior = JSON.parse(previous);
    return prior?.status === 'ineligible' && prior.signature === signature;
  } catch {
    return false;
  }
}

export function runWinPct(state, id, now, replay = false, invoke = callWinPct, board = null) {
  if (process.env.BOARD_WIN_PCT_HOOK !== '1') return 'disabled';
  const eventDir = path.join(state, 'win-pct-finals');
  const event = path.join(eventDir, `${id}.json`);
  if (board) {
    const game = gameFor(board, id);
    if (!game || !game.final) return 'not-final';
    // A final accepted before the event file existed still needs its record and graph row.
    if (!existsSync(event)) {
      mkdirSync(eventDir, { recursive: true, mode: 0o700 });
      save(event, { game_id: id, home: Boolean(game.home), snapshot: null,
        source_generated_at: board.generated_at ?? null, backfilled: true });
    }
  }
  if (!existsSync(event)) return 'no-event';
  const statusFile = path.join(eventDir, `${id}-win-pct.json`);
  const previous = readOptional(statusFile);
  const signature = board ? gameSignature(gameFor(board, id)) : null;
  if (!replay) {
    if (board) {
      const accepted = acceptedWinPctGame(id);
      const acceptedSig = acceptedSignature(accepted);
      if ((acceptedSig !== null && signature !== null && acceptedSig === signature) ||
        (accepted !== null && signature === null && settledAcknowledged(previous)) ||
        refusedSameWinPct(previous, signature)) return 'settled';
    } else if (previous !== null && settledAcknowledged(previous)) return 'settled';
  }
  const result = invoke(id);
  const output = result.stdout?.trim() ?? '';
  const status = result.status !== 0 ? 'failed' : output === 'ineligible' ? 'ineligible' :
    (output === 'unchanged' || output.startsWith('accepted ')) ? 'ok' : 'failed';
  save(statusFile, { status, signature, attempted_at: iso(now), exit_code: result.status,
    error: result.error?.message ?? null, output: (result.stdout ?? '') + (result.stderr ?? '') });
  if (status !== 'ok') console.error(`Win-pct hook ${status} for ${id}; see ${statusFile}`);
  return status;
}

// Unlike attendance, both home and road official finals feed the winning-percentage graph. One
// hook run rebuilds the whole dataset, so every recent final that still needs it gets its turn;
// finals already accepted with the same score and result settle without starting the hook.
export function reconcileWinPct(state, board, now, replayGame = null, invoke = callWinPct) {
  if (process.env.BOARD_WIN_PCT_HOOK !== '1') return { status: 'disabled', results: [] };
  const finals = recentFinals(board, now);
  if (!finals.length) return { status: 'no-final', results: [] };
  const results = [];
  for (const game of finals) {
    const replay = replayGame != null && String(game.id) === String(replayGame);
    const status = runWinPct(state, game.id, now, replay, invoke, board);
    if (['ok', 'failed', 'ineligible'].includes(status)) results.push({ game_id: game.id, status });
  }
  return { status: results.length ? 'ran' : 'settled', results };
}

function renderPreview(run) {
  const result = spawnSync(process.execPath, [path.join(here, 'preview_candidates.mjs'),
    path.join(run, 'board.json'), path.join(run, 'review.json'), path.join(run, 'proof.html')], {
    encoding: 'utf8', timeout: 120_000, killSignal: 'SIGKILL',
  });
  writeFileSync(path.join(run, 'render.log'), (result.stdout ?? '') + (result.stderr ?? ''));
  assert.equal(result.status, 0, `1920×1080 render check failed (see ${run}/render.log)`);
}

async function connectKiosk() {
  const { openKiosk } = await import('./browser.mjs');
  return openKiosk(process.env.BOARD_PI_CDP || 'http://127.0.0.1:19223');
}

export async function runOvernight({
  state, deploy, forceGame, clock = Date.now, snapshot = buildSnapshot, agent = runAgent,
  render = renderPreview, connect = connectKiosk, log = console.log,
}) {
  const liveFile = path.join(deploy, 'data', feedName);
  const pending = path.join(state, 'publish-pending.json');
  mkdirSync(state, { recursive: true, mode: 0o700 });
  if (existsSync(pending)) {
    const transaction = readJson(pending);
    rollback(transaction, pending, transaction.liveFile ?? liveFile);
    save(path.join(transaction.run, 'recovery.json'), { recovered_at: iso(clock()),
      status: existsSync(path.join(transaction.game, 'published.json')) ? 'already-accepted' : 'interrupted-publication-restored' });
  }
  const liveBoard = () => readJson(path.join(deploy, 'data', 'board.json'));
  const picked = selectGame(liveBoard(), id => gameSettled(state, id), clock(), forceGame);
  if (picked.status !== 'new-final' && picked.status !== 'archive-final') {
    let attendance = 'skipped';
    let win_pct = 'skipped';
    if (picked.status === 'already-published') {
      // Storylines are settled, but a late HockeyTech crowd number still needs the graph.
      attendance = reconcileAttendance(state, liveBoard(), clock(), forceGame);
      win_pct = reconcileWinPct(state, liveBoard(), clock(), forceGame);
    }
    log(JSON.stringify({ ...picked, attendance, win_pct, agent_calls: 0 }));
    return picked;
  }
  if (picked.status === 'archive-final') {
    // An older final is archived only once the freshest one is terminal. Its crowd is
    // reconciled first so a late bar cannot be lost behind the archive work.
    log(JSON.stringify({ ...picked, attendance: reconcileAttendance(state, liveBoard(), clock(),
      forceGame), win_pct: reconcileWinPct(state, liveBoard(), clock(), forceGame) }));
  }
  const id = picked.game_id;
  // Both paths validate and reuse a run against the freshest final, the only live revision.
  const observed = picked.latest_id ?? id;
  const game = path.join(state, String(id));
  mkdirSync(game, { recursive: true, mode: 0o700 });
  const candidates = readdirSync(game).filter(name => name.startsWith('run-')).sort().reverse();
  let run;
  for (const candidate of candidates) {
    const directory = path.join(game, candidate);
    try {
      checkSnapshot(readJson(path.join(directory, 'board.json')), observed, clock());
      // A structurally terminal failed attempt needs a new snapshot and trace. Render and Pi
      // retries can reuse the same source, exact prompts and completed inference receipts.
      const failure = readOptional(path.join(directory, 'failure.json'));
      if (!failure || ['generation', 'review', 'render', 'kiosk', 'publish', 'archive'].includes(JSON.parse(failure).stage)) {
        run = directory;
        break;
      }
    } catch {
      // Incomplete, obsolete and invalid snapshots are never sent to the agent.
    }
  }
  let stage = 'snapshot';
  if (!run) {
    run = path.join(game, `run-${iso(clock()).replaceAll(':', '-')}-${randomUUID().slice(0, 8)}`);
    mkdirSync(run, { mode: 0o700 });
  }
  const progress = stageName => {
    stage = stageName;
    log(JSON.stringify({ game_id: id, stage, run }));
  };
  // A structurally invalid agent response is retryable: move only that stage's completed receipt
  // aside so the next tick buys a fresh answer, and leave a good peer receipt payable once.
  const checkedPayload = (stageName, build) => {
    try {
      return build();
    } catch (error) {
      if (error instanceof InvalidAgentPayload) {
        stage = stageName;
        invalidateAgent(run, stageName);
      }
      throw error;
    }
  };
  try {
    progress('snapshot');
    const snapshotFile = path.join(run, 'board.json');
    if (!existsSync(snapshotFile)) snapshot(run);
    const board = readJson(snapshotFile);
    const approvedAt = Date.parse(board.generated_at);
    const observedRevision = revision(board);
    checkSnapshot(board, observed, clock());
    checkOfficialSheets(run, board);
    assert.deepEqual(revision(liveBoard()), observedRevision, 'Served board and fresh snapshot have different game revisions');
    if (picked.status === 'archive-final') {
      // A projection that cannot be built from the fresh official snapshot is one game's
      // disposition, never a wedge that re-selects the same final every tick.
      const refuse = (error, refusalStage, receipts = {}) => {
        // A reviewed refusal is a record, not a publication: name the exact gate that blocked
        // the archive instead of writing a feed nobody accepted.
        const refusal = { status: 'unavailable', archived: false, live: false, game_id: id,
          latest_id: observed, stage: refusalStage, reason: error.message, refused_at: iso(clock()),
          source_generated_at: board.generated_at, run, generation: receipts.generation?.receipt ?? null,
          review: receipts.review?.receipt ?? null };
        save(path.join(run, 'archive-unavailable.json'), refusal);
        save(unavailableFile(state, id), refusal);
        log(JSON.stringify(refusal));
        return refusal;
      };
      let view, facts;
      try {
        view = archiveView(board, id);
        facts = factBank(view, approvedAt);
      } catch (error) {
        return refuse(error, 'archive-view');
      }
      progress('generation');
      const generation = agent(run, 'generation', { snapshot: view, facts });
      const pool = checkedPayload('generation', () => candidatePool(facts, generation.result));
      progress('review');
      const review = agent(run, 'review', { snapshot: view, game_id: id, candidates: pool });
      progress('facts');
      let report;
      try {
        report = checkedPayload('review', () => approve(view, id, review.result, clock(), {
          candidates: pool,
          snapshot: (scoped, scopedId) => checkArchiveView(board, scoped, scopedId),
        }));
      } catch (error) {
        // A malformed agent answer is retried with a fresh inference, and so is a snapshot or card
        // that went stale while the agents ran: neither is this game's disposition. Only a factual
        // gate that refuses the reviewed content writes a terminal archive refusal.
        if (error instanceof InvalidAgentPayload || error instanceof FreshnessFailure) throw error;
        return refuse(error, 'facts', { generation, review });
      }
      const feed = { archived: true, live: false, game_id: id, revision: revision(view),
        generated_at: report.reviewed_at, source_generated_at: board.generated_at,
        scope: { through_game_id: id, games: view.season_results.length }, items: report.kept };
      save(path.join(run, 'review.json'), { ...report, scope: 'archived',
        agents: { generation: generation.receipt, review: review.receipt } });
      progress('archive');
      // The served feed keeps the freshest accepted revision; an archived game is never
      // written there, and a newer final that arrives mid-run wins the next tick instead.
      assert.deepEqual(revision(liveBoard()), observedRevision, 'Served game changed before archiving');
      const artifact = path.join(game, 'archive');
      mkdirSync(artifact, { recursive: true, mode: 0o700 });
      save(path.join(artifact, 'feed.json'), feed);
      const receipt = { status: 'archived', archived: true, live: false, game_id: id, latest_id: observed,
        archived_at: iso(clock()), source_generated_at: board.generated_at, scope: feed.scope,
        kept: report.kept.map(card => card.id), candidates: report.reviewed.length,
        feed: path.join(artifact, 'feed.json'), run,
        generation: generation.receipt, review: review.receipt };
      save(archivedFile(state, id), receipt);
      log(JSON.stringify(receipt));
      return receipt;
    }
    if (board.recent[0].home) {
      const eventDir = path.join(state, 'home-finals');
      mkdirSync(eventDir, { recursive: true, mode: 0o700 });
      const event = path.join(eventDir, `${id}.json`);
      if (!existsSync(event)) save(event, { game_id: id, snapshot: snapshotFile, source_generated_at: board.generated_at });
      runAttendance(state, id, clock(), false, callAttendance, board);
    }
    // Both home and road official finals feed the winning-percentage graph.
    const winPctEventDir = path.join(state, 'win-pct-finals');
    mkdirSync(winPctEventDir, { recursive: true, mode: 0o700 });
    const winPctEvent = path.join(winPctEventDir, `${id}.json`);
    if (!existsSync(winPctEvent)) {
      save(winPctEvent, { game_id: id, home: Boolean(board.recent[0].home), snapshot: snapshotFile, source_generated_at: board.generated_at });
    }
    runWinPct(state, id, clock(), false, callWinPct, board);
    // Prove the Pi is on Game TV before buying inference: a tuned-away kiosk defers the tick, so
    // hours on another channel never pay for a generation and review nobody can see.
    progress('kiosk');
    await (await connect()).close();
    const facts = factBank(board, approvedAt);
    progress('generation');
    const generation = agent(run, 'generation', { snapshot: board, facts });
    const pool = checkedPayload('generation', () => candidatePool(facts, generation.result));
    progress('review');
    const review = agent(run, 'review', { snapshot: board, game_id: id, candidates: pool });
    progress('facts');
    const report = checkedPayload('review', () => approve(board, id, review.result, clock(), { candidates: pool }));
    const feed = { game_id: id, revision: observedRevision, generated_at: report.reviewed_at,
      source_generated_at: board.generated_at, items: report.kept };
    save(path.join(run, 'review.json'), { ...report, agents: { generation: generation.receipt, review: review.receipt } });
    progress('render');
    render(run);
    progress('kiosk');
    const kiosk = await connect();
    try {
      progress('publish');
      assert.deepEqual(revision(liveBoard()), observedRevision, 'Served game changed before publish');
      checkSnapshot(board, id, clock());
      assert.ok(feed.items.every(card => Date.parse(card.valid_until) > clock()), 'A card expired before publish');
      await publish({ game, run, liveFile, pending, feed, verify: async (...args) => {
        await kiosk.verify(...args);
        assert.deepEqual(revision(liveBoard()), observedRevision, 'Served game changed during kiosk verification');
        assert.ok(feed.items.every(card => Date.parse(card.valid_until) > clock()), 'A card expired during kiosk verification');
      }, receipt: () => ({
        status: 'published', game_id: id, accepted_at: iso(clock()), source_generated_at: board.generated_at,
        kept: report.kept.map(card => card.id), candidates: report.reviewed.length, run,
        generation: generation.receipt, review: review.receipt,
      }) });
    } finally {
      await kiosk.close();
    }
    const accepted = readJson(path.join(game, 'published.json'));
    log(JSON.stringify(accepted));
    return accepted;
  } catch (error) {
    // A transient agent, render, kiosk or publish failure is never a publication. Record it as
    // retryable so the next timer tick picks the same unpublished final up again.
    const failure = { status: 'failed', retryable: true, failed_at: iso(clock()), stage, reason: error.message };
    const history = path.join(run, 'failures');
    mkdirSync(history, { recursive: true, mode: 0o700 });
    save(path.join(history, `${failure.failed_at.replaceAll(':', '-')}-${stage}.json`), failure);
    save(path.join(run, 'failure.json'), failure);
    throw error;
  }
}

// EX_TEMPFAIL is the unit's SuccessExitStatus: a Pi on another channel defers the tick (the
// retryable failure is still recorded), while every other failure stays a failed run.
// browser.mjs is matched by name so this module never loads Playwright for it.
export const exitCode = error => (error?.name === 'KioskTunedAway' ? 75 : 1);

function parseArgs(args) {
  if (!args.length) return {};
  if (args.length === 3 && args[0] === '--force' && args[1] === '--game-id' && /^\d+$/.test(args[2])) {
    const forceGame = Number(args[2]);
    if (Number.isSafeInteger(forceGame) && forceGame > 0) return { forceGame };
  }
  throw new Error('Usage: overnight-storylines.sh [--force --game-id ID]');
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    process.umask(0o077);
    const root = process.env.HOME;
    await runOvernight({ ...parseArgs(process.argv.slice(2)),
      state: process.env.BOARD_OVERNIGHT_STATE || path.join(root, '.local/state/watch-rams/overnight-storylines'),
      deploy: process.env.GAME_BOARD_DIR || path.join(root, '.local/share/watch-rams/game-board'),
    });
  } catch (error) {
    console.error(error.message);
    process.exitCode = exitCode(error);
  }
}
