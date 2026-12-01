import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import {
  closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, readdirSync, renameSync, rmSync, writeFileSync,
} from 'node:fs';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { approve, candidatePool, checkSnapshot, factBank, revision } from './cards.mjs';
import { runAgent } from './agent.mjs';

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

export function selectGame(board, published, now, forceGame) {
  const observed = revision(board)?.[0];
  if (forceGame !== undefined) {
    assert.equal(observed, forceGame, 'Manual rehearsal must name the latest official final');
  } else {
    const hour = Number(new Intl.DateTimeFormat('en-CA', {
      timeZone: 'America/Halifax', hourCycle: 'h23', hour: 'numeric',
    }).format(new Date(now)));
    if (hour < 1 || hour >= 6) return { status: 'outside-overnight-window' };
  }
  if (!observed) return { status: 'no-final' };
  if (published(observed)) return { status: 'already-published', game_id: observed };
  const started = Date.parse(board.season_results[0].start_iso);
  if (!(started <= now && now - started < 7 * 86_400_000)) return { status: 'no-recent-final', game_id: observed };
  return { status: 'new-final', game_id: observed };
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

export function runAttendance(state, id, now, replay = false, invoke = callAttendance) {
  if (process.env.BOARD_ATTENDANCE_HOOK !== '1') return;
  const eventDir = path.join(state, 'home-finals');
  if (!existsSync(path.join(eventDir, `${id}.json`))) return;
  const statusFile = path.join(eventDir, `${id}-attendance.json`);
  const previous = readOptional(statusFile);
  if (!replay && previous) {
    const acknowledged = JSON.parse(previous);
    if (acknowledged?.status === 'ok' && acknowledged.output?.trim() !== 'ineligible') return;
  }
  const result = invoke(id);
  const output = result.stdout?.trim() ?? '';
  const status = result.status !== 0 ? 'failed' : output === 'ineligible' ? 'ineligible' :
    (output === 'unchanged' || output.startsWith('accepted ')) ? 'ok' : 'failed';
  save(statusFile, { status, attempted_at: iso(now), exit_code: result.status,
    error: result.error?.message ?? null, output: (result.stdout ?? '') + (result.stderr ?? '') });
  if (status !== 'ok') console.error(`Attendance hook ${status} for ${id}; see ${statusFile}`);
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
  const picked = selectGame(liveBoard(), id => existsSync(path.join(state, String(id), 'published.json')), clock(), forceGame);
  if (picked.status !== 'new-final') {
    if (picked.status === 'already-published') runAttendance(state, picked.game_id, clock(), forceGame !== undefined);
    log(JSON.stringify({ ...picked, agent_calls: 0 }));
    return picked;
  }
  const id = picked.game_id;
  const game = path.join(state, String(id));
  mkdirSync(game, { recursive: true, mode: 0o700 });
  const candidates = readdirSync(game).filter(name => name.startsWith('run-')).sort().reverse();
  let run;
  for (const candidate of candidates) {
    const directory = path.join(game, candidate);
    try {
      checkSnapshot(readJson(path.join(directory, 'board.json')), id, clock());
      // A structurally terminal failed attempt needs a new snapshot and trace. Render and Pi
      // retries can reuse the same source, exact prompts and completed inference receipts.
      const failure = readOptional(path.join(directory, 'failure.json'));
      if (!failure || ['generation', 'review', 'render', 'kiosk', 'publish'].includes(JSON.parse(failure).stage)) {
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
  try {
    progress('snapshot');
    const snapshotFile = path.join(run, 'board.json');
    if (!existsSync(snapshotFile)) snapshot(run);
    const board = readJson(snapshotFile);
    const approvedAt = Date.parse(board.generated_at);
    const observedRevision = revision(board);
    checkSnapshot(board, id, clock());
    checkOfficialSheets(run, board);
    assert.deepEqual(revision(liveBoard()), observedRevision, 'Served board and fresh snapshot have different game revisions');
    if (board.recent[0].home) {
      const eventDir = path.join(state, 'home-finals');
      mkdirSync(eventDir, { recursive: true, mode: 0o700 });
      const event = path.join(eventDir, `${id}.json`);
      if (!existsSync(event)) save(event, { game_id: id, snapshot: snapshotFile, source_generated_at: board.generated_at });
      runAttendance(state, id, clock());
    }
    const facts = factBank(board, approvedAt);
    progress('generation');
    const generation = agent(run, 'generation', { snapshot: board, facts });
    const pool = candidatePool(facts, generation.result);
    progress('review');
    const review = agent(run, 'review', { snapshot: board, game_id: id, candidates: pool });
    progress('facts');
    const report = approve(board, id, generation.result, review.result, clock());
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
    const failure = { failed_at: iso(clock()), stage, reason: error.message };
    const history = path.join(run, 'failures');
    mkdirSync(history, { recursive: true, mode: 0o700 });
    save(path.join(history, `${failure.failed_at.replaceAll(':', '-')}-${stage}.json`), failure);
    save(path.join(run, 'failure.json'), failure);
    throw error;
  }
}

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
    process.exitCode = 1;
  }
}
