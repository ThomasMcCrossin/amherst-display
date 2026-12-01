// Stable system Chrome for browser utilities (issue #46).
// Resolution against real fixture executables, plus a real launch of the installed
// stable Chrome against the trusted local fixture page - no live site.

import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { STABLE_CHROME_CANDIDATES, launchStableChrome, resolveStableChrome } from '../scripts/browser.mjs';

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
