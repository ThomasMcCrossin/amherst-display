// Runtime checkout isolation tests for ops/runtime/install_runtime.sh and
// ops/runtime/checkout_guard.sh (curlys-brain-kb#903 Packet 12, amherst-display#46).
// Runs entirely in disposable temp directories with local bare git repos;
// never touches ~/amherst-display, ~/.local/share/amherst-display, or systemd.

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, '..');
const INSTALL_SCRIPT = path.join(ROOT, 'ops', 'runtime', 'install_runtime.sh');
const GUARD_SCRIPT = path.join(ROOT, 'ops', 'runtime', 'checkout_guard.sh');

const EXPECTED_UNITS = [
  'game-board-http.service',
  'game-board-refresh.service',
  'game-board-refresh.timer',
  'game-board-overnight.service',
  'game-board-overnight.timer',
  'amherst-live-observations.service',
];

function run(cmd, args, opts = {}) {
  const res = spawnSync(cmd, args, { encoding: 'utf8', ...opts });
  return { status: res.status, stdout: res.stdout || '', stderr: res.stderr || '' };
}

function mustRun(cmd, args, opts = {}) {
  const res = run(cmd, args, opts);
  assert.equal(res.status, 0, `${cmd} ${args.join(' ')} failed (${res.status}):\nSTDOUT:\n${res.stdout}\nSTDERR:\n${res.stderr}`);
  return res;
}

function makeSandbox(t) {
  const base = fs.mkdtempSync(path.join(os.tmpdir(), 'amherst-runtime-iso-'));
  t.after(() => fs.rmSync(base, { recursive: true, force: true }));

  const origin = path.join(base, 'origin.git');
  const seed = path.join(base, 'seed');
  const control = path.join(base, 'control');
  const worktrees = path.join(base, 'worktrees');
  const orcaWorkspaces = path.join(base, 'orca-workspaces');
  const runtime = path.join(base, 'share', 'amherst-display', 'runtime');

  mustRun('git', ['init', '--bare', '--initial-branch=main', origin]);
  mustRun('git', ['init', '--initial-branch=main', seed]);
  mustRun('git', ['-C', seed, 'config', 'user.name', 'Test User']);
  mustRun('git', ['-C', seed, 'config', 'user.email', 'test@example.com']);

  fs.mkdirSync(path.join(seed, 'ops', 'runtime'), { recursive: true });
  fs.mkdirSync(path.join(seed, 'bakeoff', 'data'), { recursive: true });
  fs.copyFileSync(INSTALL_SCRIPT, path.join(seed, 'ops', 'runtime', 'install_runtime.sh'));
  fs.copyFileSync(GUARD_SCRIPT, path.join(seed, 'ops', 'runtime', 'checkout_guard.sh'));
  fs.chmodSync(path.join(seed, 'ops', 'runtime', 'install_runtime.sh'), 0o755);
  fs.chmodSync(path.join(seed, 'ops', 'runtime', 'checkout_guard.sh'), 0o755);
  fs.writeFileSync(path.join(seed, '.gitignore'), 'node_modules/\nbakeoff/data/board.json\nbakeoff/data/insights.json\nbakeoff/data/raw/\n');
  fs.writeFileSync(path.join(seed, 'README.md'), 'release 1\n');

  mustRun('git', ['-C', seed, 'add', '.']);
  mustRun('git', ['-C', seed, 'commit', '-m', 'release 1']);
  const oid1 = mustRun('git', ['-C', seed, 'rev-parse', 'HEAD']).stdout.trim();
  mustRun('git', ['-C', seed, 'remote', 'add', 'origin', origin]);
  mustRun('git', ['-C', seed, 'push', '-u', 'origin', 'main']);

  fs.writeFileSync(path.join(seed, 'README.md'), 'release 2\n');
  mustRun('git', ['-C', seed, 'commit', '-am', 'release 2']);
  const oid2 = mustRun('git', ['-C', seed, 'rev-parse', 'HEAD']).stdout.trim();
  mustRun('git', ['-C', seed, 'push', 'origin', 'main']);

  const env = {
    ...process.env,
    AMHERST_DISPLAY_ORIGIN: origin,
    AMHERST_DISPLAY_RUNTIME: runtime,
    AMHERST_DISPLAY_CONTROL_ROOT: control,
    AMHERST_DISPLAY_WORKTREES_ROOT: worktrees,
    AMHERST_DISPLAY_ORCA_WORKSPACES_ROOT: orcaWorkspaces,
    AMHERST_DISPLAY_PREIMAGE_DIR: path.join(base, 'preimages'),
  };

  return { base, origin, seed, control, worktrees, orcaWorkspaces, runtime, oid1, oid2, env };
}

function cleanDefaultEnv() {
  const env = { ...process.env };
  for (const key of Object.keys(env)) {
    if (key.startsWith('AMHERST_DISPLAY_')) delete env[key];
  }
  return env;
}

test('dry-run and --unit-dir render all 6 regular isolated systemd units with zero control-checkout references', (t) => {
  const sb = makeSandbox(t);
  const dry = mustRun('bash', [INSTALL_SCRIPT, '--dry-run'], { env: cleanDefaultEnv() });
  for (const unit of EXPECTED_UNITS) {
    assert.ok(dry.stdout.includes(`# === ${unit} ===`), `dry-run missing ${unit}`);
  }
  assert.ok(!dry.stdout.includes('~/amherst-display'), 'rendered units must not reference ~/amherst-display');
  assert.ok(!dry.stdout.includes('%h/amherst-display'), 'rendered units must not reference %h/amherst-display');
  assert.ok(!dry.stdout.includes('/home/canteenhub/amherst-display'), 'rendered units must not reference /home/canteenhub/amherst-display');
  assert.ok(dry.stdout.includes('%h/.local/share/amherst-display/runtime/ops/runtime/checkout_guard.sh'));

  const unitDir = path.join(sb.base, 'units');
  mustRun('bash', [INSTALL_SCRIPT, '--unit-dir', unitDir], { env: cleanDefaultEnv() });
  for (const unit of EXPECTED_UNITS) {
    const file = path.join(unitDir, unit);
    const stat = fs.lstatSync(file);
    assert.ok(stat.isFile() && !stat.isSymbolicLink(), `${unit} must be a regular file, not a symlink`);
    const text = fs.readFileSync(file, 'utf8');
    assert.ok(!text.includes('~/amherst-display') && !text.includes('%h/amherst-display') && !text.includes('/home/canteenhub/amherst-display'));
    if (unit.endsWith('.service')) {
      assert.ok(text.includes(`ExecStartPre=%h/.local/share/amherst-display/runtime/ops/runtime/checkout_guard.sh ${unit}`), `${unit} missing checkout_guard ExecStartPre`);
    }
  }
});

test('deploy creates standalone pinned clone, allows gitignored runtime data, fast-forwards, and rolls back cleanly', (t) => {
  const sb = makeSandbox(t);

  // Deploy release 1 using a short uppercase SHA prefix to verify canonicalization.
  mustRun('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid1.slice(0, 10).toUpperCase(), '--skip-npm'], { env: sb.env });
  assert.equal(fs.readFileSync(path.join(sb.runtime, '.git', 'amherst-display-release'), 'utf8').trim(), sb.oid1);
  assert.equal(mustRun('git', ['-C', sb.runtime, 'rev-parse', 'HEAD']).stdout.trim(), sb.oid1);

  // Gitignored game-board-refresh artifacts must NOT trip checkout_guard.
  fs.mkdirSync(path.join(sb.runtime, 'bakeoff', 'data', 'raw'), { recursive: true });
  fs.writeFileSync(path.join(sb.runtime, 'bakeoff', 'data', 'board.json'), '{"ok":true}\n');
  fs.writeFileSync(path.join(sb.runtime, 'bakeoff', 'data', 'insights.json'), '{"items":[]}\n');
  mustRun('bash', [path.join(sb.runtime, 'ops', 'runtime', 'checkout_guard.sh'), 'game-board-refresh.service'], { env: sb.env });

  // Fast-forward to release 2.
  mustRun('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid2, '--skip-npm'], { env: sb.env });
  assert.equal(fs.readFileSync(path.join(sb.runtime, '.git', 'amherst-display-release'), 'utf8').trim(), sb.oid2);
  assert.equal(fs.readFileSync(path.join(sb.runtime, 'README.md'), 'utf8').trim(), 'release 2');

  // Roll back to release 1.
  mustRun('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid1, '--skip-npm'], { env: sb.env });
  assert.equal(fs.readFileSync(path.join(sb.runtime, '.git', 'amherst-display-release'), 'utf8').trim(), sb.oid1);
  assert.equal(fs.readFileSync(path.join(sb.runtime, 'README.md'), 'utf8').trim(), 'release 1');
});

test('deploy and checkout_guard refuse control checkout, worktrees, dirty trees, linked worktrees, and unapproved/mismatched pins', (t) => {
  const sb = makeSandbox(t);

  // Refuse deploying into control checkout, worktrees, or orca workspaces.
  for (const [label, badPath, expectedDetail] of [
    ['control', sb.control, 'control_checkout'],
    ['control-nested', path.join(sb.control, 'sub'), 'control_checkout'],
    ['worktree', path.join(sb.worktrees, 'amherst-display', 'wt'), 'task_worktree'],
    ['orca', path.join(sb.orcaWorkspaces, 'amherst-display', 'stable-chrome-46'), 'orca_workspace'],
  ]) {
    const res = run('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid1, '--skip-npm'], {
      env: { ...sb.env, AMHERST_DISPLAY_RUNTIME: badPath },
    });
    assert.notEqual(res.status, 0, `${label} should be refused`);
    assert.match(res.stderr, new RegExp(`detail=${expectedDetail}`), `${label} detail`);
  }

  // Refuse linked git worktree.
  const linked = path.join(sb.base, 'linked-wt');
  mustRun('git', ['-C', sb.seed, 'worktree', 'add', linked, 'HEAD']);
  const linkedRes = run('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid2, '--skip-npm'], {
    env: { ...sb.env, AMHERST_DISPLAY_RUNTIME: linked },
  });
  assert.notEqual(linkedRes.status, 0);
  assert.match(linkedRes.stderr, /detail=linked_worktree/);

  // Deploy cleanly, then test guard failures on dirty tree and pin mismatch.
  mustRun('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid2, '--skip-npm'], { env: sb.env });

  // Unapproved commit not in origin/main is refused.
  const unapproved = run('bash', [INSTALL_SCRIPT, '--deploy', '--release', 'deadbeefdeadbeefdeadbeefdeadbeefdeadbeef', '--skip-npm'], { env: sb.env });
  assert.notEqual(unapproved.status, 0);
  assert.match(unapproved.stderr, /detail=unapproved_oid/);

  // Dirty tracked file trips checkout_guard AND deploy.
  fs.writeFileSync(path.join(sb.runtime, 'README.md'), 'dirty edit\n');
  const dirtyGuard = run('bash', [path.join(sb.runtime, 'ops', 'runtime', 'checkout_guard.sh'), 'game-board-http.service'], { env: sb.env });
  assert.notEqual(dirtyGuard.status, 0);
  assert.match(dirtyGuard.stderr, /detail=dirty_tree/);
  const dirtyDeploy = run('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid2, '--skip-npm'], { env: sb.env });
  assert.notEqual(dirtyDeploy.status, 0);
  assert.match(dirtyDeploy.stderr, /detail=dirty_tree/);

  // Clean file, tamper release pin -> pin_mismatch.
  mustRun('git', ['-C', sb.runtime, 'checkout', '--', 'README.md']);
  fs.writeFileSync(path.join(sb.runtime, '.git', 'amherst-display-release'), `${sb.oid1}\n`);
  const mismatch = run('bash', [path.join(sb.runtime, 'ops', 'runtime', 'checkout_guard.sh'), 'amherst-live-observations.service'], { env: sb.env });
  assert.notEqual(mismatch.status, 0);
  assert.match(mismatch.stderr, /detail=pin_mismatch/);
});

test('failed dependency install rolls back HEAD and preserves prior release pin so guarded units stay healthy', (t) => {
  const sb = makeSandbox(t);
  mustRun('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid1, '--skip-npm'], { env: sb.env });

  const failed = run('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid2], {
    env: { ...sb.env, AMHERST_DISPLAY_NPM_CMD: 'false' },
  });
  assert.notEqual(failed.status, 0, 'failed npm command must fail deploy');
  assert.match(failed.stderr, /rolled back runtime HEAD/);
  assert.match(failed.stderr, /WARNING: dependency tree could not be restored/);
  assert.equal(mustRun('git', ['-C', sb.runtime, 'rev-parse', 'HEAD']).stdout.trim(), sb.oid1);
  assert.equal(fs.readFileSync(path.join(sb.runtime, '.git', 'amherst-display-release'), 'utf8').trim(), sb.oid1);
  mustRun('bash', [path.join(sb.runtime, 'ops', 'runtime', 'checkout_guard.sh'), 'game-board-http.service'], { env: sb.env });

  // Same-HEAD re-deploy with failing npm also emits the recovery WARNING.
  const sameHeadFail = run('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid1], {
    env: { ...sb.env, AMHERST_DISPLAY_NPM_CMD: 'false' },
  });
  assert.notEqual(sameHeadFail.status, 0);
  assert.match(sameHeadFail.stderr, /WARNING: dependency tree may be incomplete/);
  assert.equal(fs.readFileSync(path.join(sb.runtime, '.git', 'amherst-display-release'), 'utf8').trim(), sb.oid1);
});

test('first-ever deploy rollback removes any newly written release pin if verification fails', (t) => {
  const sb = makeSandbox(t);
  // Create a non-ignored file during npm step so deploy-verify fails dirty_tree after writing the pin.
  const dirtyNpm = run('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid2], {
    env: { ...sb.env, AMHERST_DISPLAY_NPM_CMD: 'touch untracked-artifact.txt' },
  });
  assert.notEqual(dirtyNpm.status, 0);
  assert.match(dirtyNpm.stderr, /detail=dirty_tree/);
  assert.equal(fs.existsSync(path.join(sb.runtime, '.git', 'amherst-display-release')), false, 'no stale release pin left on failed first deploy');
});

test('ops/systemd/game-board-overnight.{service,timer} reference files match install_runtime.sh output byte-for-byte', (t) => {
  const sb = makeSandbox(t);
  const unitDir = path.join(sb.base, 'rendered-units');
  mustRun('bash', [INSTALL_SCRIPT, '--unit-dir', unitDir], { env: cleanDefaultEnv() });
  for (const unit of ['game-board-overnight.service', 'game-board-overnight.timer']) {
    const rendered = fs.readFileSync(path.join(unitDir, unit), 'utf8');
    const checkedIn = fs.readFileSync(path.join(ROOT, 'ops', 'systemd', unit), 'utf8');
    assert.equal(checkedIn, rendered, `ops/systemd/${unit} drifted from install_runtime.sh`);
  }
});

test('install-units fails closed without overwriting live units when preimage backup cannot be written', (t) => {
  const sb = makeSandbox(t);
  mustRun('bash', [INSTALL_SCRIPT, '--deploy', '--release', sb.oid1, '--skip-npm'], { env: sb.env });

  const xdgConfig = path.join(sb.base, 'xdg-config');
  const systemdDir = path.join(xdgConfig, 'systemd', 'user');
  fs.mkdirSync(systemdDir, { recursive: true });
  const sentinel = '# pre-existing live unit\n';
  fs.writeFileSync(path.join(systemdDir, 'game-board-http.service'), sentinel);

  // Read-only preimage_dir passes mkdir -p but fails cp -L; live units must stay intact.
  const roPreimageDir = path.join(sb.base, 'ro-preimages');
  fs.mkdirSync(roPreimageDir, { mode: 0o555 });
  try {
    const res = run('bash', [INSTALL_SCRIPT, '--install-units'], {
      env: {
        ...sb.env,
        XDG_CONFIG_HOME: xdgConfig,
        AMHERST_DISPLAY_PREIMAGE_DIR: roPreimageDir,
      },
    });
    assert.notEqual(res.status, 0, 'unwritable preimage_dir must fail closed');
    assert.match(res.stderr, /preimage backup failed/);
    assert.equal(
      fs.readFileSync(path.join(systemdDir, 'game-board-http.service'), 'utf8'),
      sentinel,
      'existing live unit must remain intact when preimage backup fails',
    );
  } finally {
    fs.chmodSync(roPreimageDir, 0o755);
  }
});
