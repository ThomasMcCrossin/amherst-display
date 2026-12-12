// Stable system Chrome for browser utilities (issue #46).
// Resolution against real fixture executables, plus a real launch of the installed
// stable Chrome against the trusted local fixture page - no live site.

import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import {
  STABLE_CHROME_CANDIDATES,
  launchLocalBrowser,
  launchStableChrome,
  resolveLocalBrowser,
  resolveStableChrome,
  sanitizeHeadlessEnv,
} from '../scripts/browser.mjs';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const FIXTURE = path.join(HERE, 'fixtures', 'browser', 'test-page.html');

function tempFixture() {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'stable-chrome-'));
  return {
    root,
    file(relative, mode = 0o755) {
      const file = path.join(root, relative);
      fs.mkdirSync(path.dirname(file), { recursive: true });
      fs.writeFileSync(file, '#!/bin/sh\nexit 0\n', { mode });
      return file;
    },
    cleanup() {
      fs.rmSync(root, { recursive: true, force: true });
    },
  };
}

test('resolves the first usable candidate from the filesystem, in order', () => {
  const fixture = tempFixture();
  try {
    const missing = path.join(fixture.root, 'missing', 'chrome');
    const notExecutable = fixture.file('not-executable/chrome', 0o644);
    const first = fixture.file('opt/google/chrome/chrome');
    const second = fixture.file('usr/bin/google-chrome-stable');

    assert.equal(resolveStableChrome({ candidates: [missing, notExecutable, first, second] }), first);
    // Preference order is the caller's candidate order, so the next usable one wins.
    assert.equal(resolveStableChrome({ candidates: [missing, notExecutable, second] }), second);
  } finally {
    fixture.cleanup();
  }
});

test("refuses a candidate that resolves into Playwright's bundled browser cache", () => {
  const fixture = tempFixture();
  try {
    const bundled = fixture.file('.cache/ms-playwright/chromium-1248/chrome-linux/chrome');
    const alias = path.join(fixture.root, 'usr', 'bin', 'google-chrome');
    fs.mkdirSync(path.dirname(alias), { recursive: true });
    fs.symlinkSync(bundled, alias);

    for (const candidate of [bundled, alias]) {
      assert.throws(
        () => resolveStableChrome({ candidates: [candidate] }),
        (error) => /No stable system Chrome found/.test(error.message)
          && /bundled browser/.test(error.message)
          && error.message.includes(candidate),
      );
    }
  } finally {
    fixture.cleanup();
  }
});

test('ignores BOARD_BROWSER so only trusted installed paths resolve', () => {
  const fixture = tempFixture();
  const previous = process.env.BOARD_BROWSER;
  try {
    const custom = fixture.file('custom/chrome');
    process.env.BOARD_BROWSER = custom;
    const resolved = resolveStableChrome();
    assert.notEqual(resolved, custom);
    assert.ok(STABLE_CHROME_CANDIDATES.includes(resolved), `unexpected executable: ${resolved}`);
  } finally {
    if (previous === undefined) delete process.env.BOARD_BROWSER;
    else process.env.BOARD_BROWSER = previous;
    fixture.cleanup();
  }
});

test('rejects a caller-supplied executable or channel', async () => {
  await assert.rejects(launchStableChrome({ headless: true, executablePath: '/bin/true' }), /executablePath cannot be set/);
  await assert.rejects(launchStableChrome({ headless: true, channel: 'chrome' }), /channel cannot be set/);
});

test('launches installed stable Chrome at the exact version Google Chrome --version reports', async () => {
  const executablePath = resolveStableChrome();
  const installedVersion = execFileSync(executablePath, ['--version'], { encoding: 'utf8' })
    .match(/^Google Chrome (\d+\.\d+\.\d+\.\d+)\s*$/)?.[1];
  assert.ok(installedVersion, `${executablePath} --version did not report a full Google Chrome stable build`);

  const reported = [];
  const browser = await launchStableChrome({ headless: true, args: ['--no-sandbox'] }, { log: (line) => reported.push(line) });
  try {
    assert.equal(browser.version(), installedVersion, `launched Chrome/${browser.version()} is not the installed stable Chrome ${installedVersion}`);
    assert.deepEqual(reported, [`[browser] launched Chrome/${installedVersion} via ${executablePath}`]);
    console.log(reported[0]);

    const page = await browser.newPage();
    await page.goto(pathToFileURL(FIXTURE).href, { waitUntil: 'domcontentloaded' });
    assert.equal(await page.textContent('#probe'), 'stable-chrome-test-page');
    // Chrome's user agent reports a reduced build (x.y.0.0), so only the major matches.
    assert.match(await page.evaluate(() => navigator.userAgent), new RegExp(`HeadlessChrome/${installedVersion.split('.')[0]}\\.`));
  } finally {
    await browser.close();
  }
});

test('sanitizeHeadlessEnv preserves live render.mjs desktop-session isolation rules', () => {
  const sanitized = sanitizeHeadlessEnv({
    PATH: '/usr/bin',
    WAYLAND_DISPLAY: 'wayland-0',
    WAYLAND_SOCKET: '3',
    XAUTHORITY: '/run/user/1000/gdm/Xauthority',
    DISPLAY: ':0',
  });
  assert.equal(sanitized.WAYLAND_DISPLAY, undefined);
  assert.equal(sanitized.WAYLAND_SOCKET, undefined);
  assert.equal(sanitized.XAUTHORITY, undefined);
  assert.equal(sanitized.DISPLAY, undefined);
  assert.equal(sanitized.GDK_BACKEND, 'x11');
  assert.equal(sanitized.MOZ_ENABLE_WAYLAND, '0');

  assert.equal(sanitizeHeadlessEnv({ DISPLAY: ':1' }).DISPLAY, undefined);
  assert.equal(sanitizeHeadlessEnv({ DISPLAY: ':0.0' }).DISPLAY, undefined);
  assert.equal(sanitizeHeadlessEnv({ DISPLAY: ':1.0' }).DISPLAY, undefined);
  assert.equal(sanitizeHeadlessEnv({ DISPLAY: ':99' }).DISPLAY, ':99');
  assert.equal(sanitizeHeadlessEnv({ DISPLAY: ':99' }, { stripAllDisplay: true }).DISPLAY, undefined);
});

test('resolveLocalBrowser prefers OVERLAY_BROWSER/BOARD_BROWSER, then stable Chrome, then container Playwright fallback', () => {
  const fixture = tempFixture();
  try {
    const stable = fixture.file('opt/google/chrome/chrome');
    const customOverlay = fixture.file('custom/overlay-chrome');
    const customBoard = fixture.file('custom/board-chrome');
    const bundled = fixture.file('opt/playwright-browsers/chromium-1248/chrome-linux/chrome');
    const missing = path.join(fixture.root, 'missing/chrome');

    // Default: stable Chrome wins even when Playwright Chromium is also installed.
    assert.deepEqual(
      resolveLocalBrowser({
        env: {},
        candidates: [missing, stable],
        bundledExecutablePath: () => bundled,
      }),
      { executablePath: stable, reportedPath: stable, source: 'stable-chrome', browserLabel: 'Chrome' },
    );

    // Explicit OVERLAY_BROWSER takes precedence over BOARD_BROWSER and stable Chrome.
    assert.deepEqual(
      resolveLocalBrowser({
        env: { OVERLAY_BROWSER: customOverlay, BOARD_BROWSER: customBoard },
        candidates: [stable],
        bundledExecutablePath: () => bundled,
      }),
      { executablePath: customOverlay, reportedPath: customOverlay, source: 'env:OVERLAY_BROWSER', browserLabel: 'Chrome' },
    );

    // BOARD_BROWSER works when OVERLAY_BROWSER is unset or blank.
    assert.deepEqual(
      resolveLocalBrowser({
        env: { OVERLAY_BROWSER: '   ', BOARD_BROWSER: customBoard },
        candidates: [stable],
        bundledExecutablePath: () => bundled,
      }),
      { executablePath: customBoard, reportedPath: customBoard, source: 'env:BOARD_BROWSER', browserLabel: 'Chrome' },
    );

    // Broken explicit env override fails loudly instead of falling back silently.
    assert.throws(
      () => resolveLocalBrowser({ env: { OVERLAY_BROWSER: missing }, candidates: [stable], bundledExecutablePath: () => bundled }),
      /OVERLAY_BROWSER points to a missing or non-executable browser/,
    );

    // Chrome-less container (e.g. ms-s1 watch-rams#170 Docker) falls back cleanly to Playwright Chromium.
    assert.deepEqual(
      resolveLocalBrowser({
        env: {},
        candidates: [missing],
        bundledExecutablePath: () => bundled,
      }),
      { executablePath: undefined, reportedPath: bundled, source: 'playwright-fallback', browserLabel: 'Chromium' },
    );

    // Explicit OVERLAY_BROWSER=playwright selects bundled Chromium when fallback is allowed.
    assert.deepEqual(
      resolveLocalBrowser({
        env: { OVERLAY_BROWSER: 'playwright' },
        candidates: [stable],
        bundledExecutablePath: () => bundled,
      }),
      { executablePath: undefined, reportedPath: bundled, source: 'env:OVERLAY_BROWSER:bundled', browserLabel: 'Chromium' },
    );

    // OVERLAY_REQUIRE_STABLE_CHROME=1 disables Playwright fallback.
    assert.throws(
      () => resolveLocalBrowser({
        env: { OVERLAY_REQUIRE_STABLE_CHROME: '1' },
        candidates: [missing],
        bundledExecutablePath: () => bundled,
      }),
      /Playwright bundled fallback is disabled/,
    );
    assert.throws(
      () => resolveLocalBrowser({
        env: { OVERLAY_BROWSER: 'bundled', OVERLAY_REQUIRE_STABLE_CHROME: '1' },
        candidates: [stable],
        bundledExecutablePath: () => bundled,
      }),
      /OVERLAY_BROWSER=bundled is refused/,
    );
  } finally {
    fixture.cleanup();
  }
});

test('launchLocalBrowser rejects direct executablePath/channel overrides and renders a 1920x1080 RGBA overlay PNG via installed stable Chrome', async () => {
  await assert.rejects(launchLocalBrowser({ executablePath: '/bin/true' }), /executablePath cannot be set/);
  await assert.rejects(launchLocalBrowser({ channel: 'chrome' }), /channel cannot be set/);

  const executablePath = resolveStableChrome();
  const installedVersion = execFileSync(executablePath, ['--version'], { encoding: 'utf8' })
    .match(/^Google Chrome (\d+\.\d+\.\d+\.\d+)\s*$/)?.[1];
  assert.ok(installedVersion);

  const root = path.resolve(HERE, '..');
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'overlay-render-chrome-'));
  try {
    const outPng = path.join(tmp, 'goal.png');
    const result = spawnSync(
      process.execPath,
      [
        path.join(root, 'overlays', 'render.mjs'),
        '--theme', 'baseline',
        '--spec', path.join(root, 'overlays', 'samples', 'goal.json'),
        '--output', outPng,
      ],
      {
        cwd: root,
        env: {
          ...process.env,
          OVERLAY_BROWSER: '',
          BOARD_BROWSER: '',
          OVERLAY_REQUIRE_STABLE_CHROME: '1',
        },
        encoding: 'utf8',
      },
    );
    assert.equal(result.status, 0, `overlays/render.mjs failed (${result.status}):\n${result.stderr}`);
    assert.equal(result.stdout, '', 'single-spec overlay render should keep stdout clean');
    assert.ok(
      result.stderr.includes(`[browser] launched Chrome/${installedVersion} via ${executablePath} (stable-chrome)`),
      `expected stable Chrome launch log in stderr, got:\n${result.stderr}`,
    );
    const png = fs.readFileSync(outPng);
    assert.equal(png.subarray(0, 8).toString('hex'), '89504e470d0a1a0a', 'valid PNG header');
    assert.equal(png.readUInt32BE(16), 1920, 'overlay PNG width');
    assert.equal(png.readUInt32BE(20), 1080, 'overlay PNG height');
    assert.equal(png.readUInt8(25), 6, 'overlay PNG color type must be RGBA (6) for transparency');
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});
