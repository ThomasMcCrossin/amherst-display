/**
 * Launch the installed stable system Chrome for browser utilities and local
 * overlay/board renderers.
 *
 * Two entry points reflect the two trust boundaries (issue #46):
 *
 * 1. `launchStableChrome` / `resolveStableChrome` — strict external-page path:
 *    - external-page utilities that render or scrape a live site
 *      (`scripts/boxscores.mjs`, `scripts/explore_mhl.mjs`,
 *      `scripts/test_game_summary.mjs`);
 *    - `scripts/snap_standings.mjs`, which renders a requested local metadata
 *      snapshot from the already acquired standings JSON.
 *    Playwright's bundled Chromium is deliberately not a fallback and there is
 *    no environment or caller override, so a custom cached build cannot be
 *    labeled stable.
 *
 * 2. `launchLocalBrowser` / `resolveLocalBrowser` — trusted local HTML/SVG
 *    renderers (`overlays/render.mjs`, `overlays/final_card.mjs`,
 *    `scripts/render_overlay_asset.mjs`, `bakeoff/`):
 *    - Honors an explicit `OVERLAY_BROWSER` or `BOARD_BROWSER` executable
 *      override (or `OVERLAY_BROWSER=playwright|bundled` when fallback is
 *      allowed);
 *    - Otherwise defaults to the installed stable Google Chrome;
 *    - Falls back to Playwright's installed Chromium ONLY when no stable Chrome
 *      is installed (e.g., headless Docker containers such as the ms-s1 remote
 *      postgame runner with `PLAYWRIGHT_BROWSERS_PATH`), unless
 *      `OVERLAY_REQUIRE_STABLE_CHROME=1` is set;
 *    - Sanitizes Wayland/X11 desktop display variables and passes
 *      `--ozone-platform=headless` so local renders never touch a host desktop
 *      session (preserving the live `overlays/render.mjs` 2026-10-26 edit).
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
 * Strip desktop display variables so headless renders cannot poke a live
 * desktop/kiosk session on the host (e.g. cubuntucanteen staff/TV display).
 *
 * Preserves the live `overlays/render.mjs` desktop-session isolation behavior
 * by default (deletes `DISPLAY` for `:0`, `:1`, `:0.*`, `:1.*`), or
 * unconditionally when `stripAllDisplay` is true (matching
 * `overlays/final_card.mjs`).
 *
 * @param {NodeJS.ProcessEnv} [baseEnv]
 * @param {object} [options]
 * @param {boolean} [options.stripAllDisplay=false]
 * @returns {NodeJS.ProcessEnv}
 */
export function sanitizeHeadlessEnv(baseEnv = process.env, { stripAllDisplay = false } = {}) {
  const env = { ...baseEnv };
  for (const key of ['WAYLAND_DISPLAY', 'WAYLAND_SOCKET', 'XAUTHORITY']) {
    delete env[key];
  }
  if (
    stripAllDisplay
    || env.DISPLAY === ':0'
    || env.DISPLAY === ':1'
    || (env.DISPLAY || '').startsWith(':0.')
    || (env.DISPLAY || '').startsWith(':1.')
  ) {
    delete env.DISPLAY;
  }
  env.GDK_BACKEND = 'x11';
  env.MOZ_ENABLE_WAYLAND = '0';
  return env;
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
 * Resolve the browser executable for trusted local HTML/SVG renderers.
 *
 * Preference order:
 *   1. `OVERLAY_BROWSER` or `BOARD_BROWSER` env override (path or `playwright`/`bundled`)
 *   2. Installed stable Google Chrome (`STABLE_CHROME_CANDIDATES`)
 *   3. Playwright's installed Chromium (for containers without Google Chrome, e.g. ms-s1)
 *
 * @param {object} [options]
 * @param {NodeJS.ProcessEnv} [options.env]
 * @param {string[]} [options.candidates]
 * @param {boolean} [options.allowBundledFallback]
 * @param {() => string} [options.bundledExecutablePath]
 * @returns {{ executablePath: string | undefined, reportedPath: string, source: string, browserLabel: string }}
 */
export function resolveLocalBrowser({
  env = process.env,
  candidates = STABLE_CHROME_CANDIDATES,
  allowBundledFallback = true,
  bundledExecutablePath = () => chromium.executablePath(),
} = {}) {
  const requireStable = !allowBundledFallback || env.OVERLAY_REQUIRE_STABLE_CHROME === '1';

  const probeBundled = () => {
    try {
      const bundledPath = bundledExecutablePath();
      return bundledPath && isExecutable(bundledPath) ? bundledPath : null;
    } catch {
      return null;
    }
  };

  for (const envName of ['OVERLAY_BROWSER', 'BOARD_BROWSER']) {
    const raw = (env[envName] || '').trim();
    if (!raw) continue;
    if (/^(playwright|bundled)$/i.test(raw)) {
      if (requireStable) {
        throw new Error(
          `${envName}=${raw} is refused because stable Chrome is required (OVERLAY_REQUIRE_STABLE_CHROME=1 or fallback disabled).`,
        );
      }
      const bundledPath = probeBundled();
      if (!bundledPath) {
        throw new Error(
          `${envName}=${raw} requested Playwright's bundled Chromium, but no executable was found.`,
        );
      }
      return {
        executablePath: undefined,
        reportedPath: bundledPath,
        source: `env:${envName}:bundled`,
        browserLabel: 'Chromium',
      };
    }
    if (!isExecutable(raw)) {
      throw new Error(`${envName} points to a missing or non-executable browser: ${raw}`);
    }
    return {
      executablePath: raw,
      reportedPath: raw,
      source: `env:${envName}`,
      browserLabel: 'Chrome',
    };
  }

  let stableError;
  try {
    const executablePath = resolveStableChrome({ candidates });
    return {
      executablePath,
      reportedPath: executablePath,
      source: 'stable-chrome',
      browserLabel: 'Chrome',
    };
  } catch (err) {
    stableError = err;
  }

  if (!requireStable) {
    const bundledPath = probeBundled();
    if (bundledPath) {
      return {
        executablePath: undefined,
        reportedPath: bundledPath,
        source: 'playwright-fallback',
        browserLabel: 'Chromium',
      };
    }
  }

  const fallbackNote = requireStable
    ? 'Playwright bundled fallback is disabled.'
    : 'No executable Playwright Chromium fallback was found either.';
  throw new Error(`${stableError.message} ${fallbackNote}`);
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

/**
 * Launch the browser for trusted local HTML/SVG renderers.
 *
 * Defaults to installed stable Google Chrome on hosts where it is installed,
 * honors `OVERLAY_BROWSER` / `BOARD_BROWSER`, falls back to Playwright's
 * installed Chromium in Chrome-less containers (such as the ms-s1 postgame
 * Docker image), isolates the process from desktop display sessions, and logs
 * the actual launched browser build to stderr by default so stdout stays clean.
 *
 * @param {import('playwright').LaunchOptions} [launchOptions]
 * @param {object} [options]
 * @param {NodeJS.ProcessEnv} [options.env]
 * @param {(line: string) => void} [options.log]
 * @param {boolean} [options.isolateDisplay=true]
 * @param {boolean} [options.stripAllDisplay=false]
 * @param {boolean} [options.allowBundledFallback=true]
 * @param {string[]} [options.candidates]
 * @returns {Promise<import('playwright').Browser>}
 */
export async function launchLocalBrowser(
  launchOptions = {},
  {
    env = process.env,
    log = console.error,
    isolateDisplay = true,
    stripAllDisplay = false,
    allowBundledFallback = true,
    candidates = STABLE_CHROME_CANDIDATES,
  } = {},
) {
  const overrides = CALLER_LAUNCH_OVERRIDES.filter((key) => key in launchOptions);
  if (overrides.length) {
    throw new Error(`${overrides.join(' and ')} cannot be set: use OVERLAY_BROWSER or BOARD_BROWSER to override the local renderer browser`);
  }
  const resolved = resolveLocalBrowser({ env, candidates, allowBundledFallback });
  const callerArgs = Array.isArray(launchOptions.args) ? launchOptions.args : [];
  const args = isolateDisplay && !callerArgs.includes('--ozone-platform=headless')
    ? ['--ozone-platform=headless', ...callerArgs]
    : [...callerArgs];
  const launchEnv = isolateDisplay
    ? sanitizeHeadlessEnv(launchOptions.env ?? env, { stripAllDisplay })
    : (launchOptions.env ?? env);
  const options = {
    headless: true,
    ...launchOptions,
    args,
    env: launchEnv,
  };
  if (resolved.executablePath !== undefined) {
    options.executablePath = resolved.executablePath;
  }
  const browser = await chromium.launch(options);
  log(`[browser] launched ${resolved.browserLabel}/${browser.version()} via ${resolved.reportedPath} (${resolved.source})`);
  return browser;
}
