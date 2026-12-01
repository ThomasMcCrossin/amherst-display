/**
 * Launch the installed stable system Chrome for browser utilities.
 *
 * Two kinds of caller use this:
 *  - external-page utilities that render or scrape a live site
 *    (`scripts/boxscores.mjs`, `scripts/explore_mhl.mjs`,
 *    `scripts/test_game_summary.mjs`);
 *  - `scripts/snap_standings.mjs`, which renders a requested local metadata
 *    snapshot from the already acquired standings JSON rather than a scraped page.
 *
 * Playwright's bundled Chromium is deliberately not a fallback: it is a different
 * browser build than the installed stable Chrome, and a missing install must fail
 * loudly instead of silently switching browsers. Only the trusted installed Chrome
 * paths below are eligible; there is no environment or caller override, so a custom
 * cached build cannot be labeled stable. Local overlay/bakeoff renderers keep using
 * the Playwright Chromium install.
 *
 * Every launch prints the running browser's version and the path used to start
 * it before the caller navigates.
 */

import fs from 'node:fs';
import path from 'node:path';
import { chromium } from 'playwright';

export const STABLE_CHROME_CANDIDATES = [
  '/opt/google/chrome/chrome',
  '/usr/bin/google-chrome-stable',
  '/usr/bin/google-chrome',
];

// Playwright downloads its own browsers here; a trusted path that resolves inside
// this cache is the bundled browser, not the system Chrome.
const PLAYWRIGHT_BROWSER_CACHE = `${path.sep}.cache${path.sep}ms-playwright${path.sep}`;

// A caller may not choose a different browser executable or channel.
const CALLER_LAUNCH_OVERRIDES = ['executablePath', 'channel'];

function isExecutable(file) {
  try {
    if (!fs.statSync(file).isFile()) return false;
    fs.accessSync(file, fs.constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

/**
 * Resolve the installed stable system Chrome executable.
 *
 * @param {object} [options]
 * @param {string[]} [options.candidates] executable candidates in preference order
 *   (defaults to the trusted installed paths; tests pass fixture paths)
 * @returns {string} executable path
 */
export function resolveStableChrome({ candidates = STABLE_CHROME_CANDIDATES } = {}) {
  const checked = [];
  const bundled = [];

  for (const candidate of candidates) {
    checked.push(candidate);
    if (!isExecutable(candidate)) continue;
    let resolved;
    try {
      resolved = fs.realpathSync(candidate);
    } catch {
      continue;
    }
    if (resolved.includes(PLAYWRIGHT_BROWSER_CACHE)) {
      bundled.push(`${candidate} -> ${resolved}`);
      continue;
    }
    return candidate;
  }

  const found = checked.length ? `Checked: ${checked.join(', ')}. ` : '';
  const ignored = bundled.length ? `Ignored Playwright's bundled browser at: ${bundled.join(', ')}. ` : '';
  throw new Error(
    `No stable system Chrome found. ${found}${ignored}` +
    'Browser utilities require installed Google Chrome stable. ' +
    "They will not fall back to Playwright's bundled Chromium.",
  );
}

/**
 * Launch installed stable Chrome and report what actually launched.
 *
 * @param {import('playwright').LaunchOptions} [launchOptions] headless/args/viewport
 *   style options; may not name an executable or channel
 * @param {object} [options]
 * @param {(line: string) => void} [options.log] launch report sink
 * @returns {Promise<import('playwright').Browser>}
 */
export async function launchStableChrome(launchOptions = {}, { log = console.log } = {}) {
  const overrides = CALLER_LAUNCH_OVERRIDES.filter((key) => key in launchOptions);
  if (overrides.length) {
    throw new Error(`${overrides.join(' and ')} cannot be set: browser utilities always launch installed stable Google Chrome`);
  }
  const executablePath = resolveStableChrome();
  const browser = await chromium.launch({ ...launchOptions, executablePath });
  log(`[browser] launched Chrome/${browser.version()} via ${executablePath}`);
  return browser;
}
