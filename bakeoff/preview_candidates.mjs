// Render the unchanged Hybrid Game TV page against the candidate report.
// Usage: node bakeoff/preview_candidates.mjs board.json report.json preview.html
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
import { captureStories, expectedPages } from './overnight/browser.mjs';
import { chromium } from 'playwright';

const [snapshotPath, reportPath, output] = process.argv.slice(2);
const snapshot = JSON.parse(await fs.readFile(snapshotPath, 'utf8'));
const report = JSON.parse(await fs.readFile(reportPath, 'utf8'));
assert.equal(snapshot.generated_at, report.source_generated_at, 'Report and board must come from the same snapshot');
assert.ok(report.kept.length, 'No accepted candidates to render');
const origin = 'http://hybrid-preview.test';
const root = '/designs/hybrid/';
const types = { 'index.html': 'text/html', 'app.js': 'text/javascript', 'style.css': 'text/css', 'qr-tickets.svg': 'image/svg+xml' };
const frames = [];
const browser = await chromium.launch({ executablePath: process.env.BOARD_BROWSER || undefined });
try {
  const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } });
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  page.on('console', entry => { if (entry.type() === 'error' && entry.location().url.startsWith(origin)) errors.push(entry.text()); });
  await page.clock.install({ time: new Date(report.reviewed_at) });
  await page.route(origin + '/**', async route => {
    const name = new URL(route.request().url()).pathname.split('/').at(-1);
    if (name === 'board.json') return route.fulfill({ json: snapshot });
    if (name === 'overnight-storylines.json') return route.fulfill({ json: report.game_id ? {
      game_id: report.game_id, revision: report.revision, generated_at: report.reviewed_at,
      source_generated_at: report.source_generated_at, items: report.kept,
    } : null });
    if (name === 'insights.json') return route.fulfill({
      json: { generated_at: report.reviewed_at, source_generated_at: report.source_generated_at, items: report.kept },
    });
    if (!types[name]) return route.abort();
    const body = await fs.readFile(new URL('./designs/hybrid/' + name, import.meta.url));
    return route.fulfill({ body, contentType: types[name] });
  });
  await page.goto(origin + root + 'index.html');
  await page.locator('.panel.active').waitFor();
  await page.evaluate(() => document.fonts.ready);
  // Hold the carousel between advances so a screenshot cannot land in its next transition.
  const browserTime = await page.evaluate(() => Date.now());
  await page.clock.pauseAt(browserTime + 1_000);
  const pages = expectedPages(report.kept);
  for (let index = 0; index < pages.length; index++) {
    const expected = report.game_id ? pages[index].map(card => card.headline) : Array.from(
      { length: Math.min(3, report.kept.length) },
      (_, slot) => report.kept[(3 * index + slot) % report.kept.length].headline,
    );
    const headings = page.locator('.panel.active[data-key="stories"] .ic .hl');
    for (let attempts = 0; attempts < 12; attempts++) {
      await page.clock.runFor(12000);
      if ((await headings.allTextContents()).join('|') !== expected.join('|')) continue;
      const cards = page.locator('.panel.active[data-key="stories"] .ic');
      assert.ok(await page.locator('.panel.active[data-key="stories"]').evaluate(panel => {
        const wipe = document.querySelector('#wipe');
        for (const element of [panel, wipe]) {
          for (const animation of element.getAnimations({ subtree: true })) animation.finish();
        }
        return [panel, panel.querySelector('.hd')].every(element => {
          const style = getComputedStyle(element);
          return style.visibility === 'visible' && style.opacity === '1';
        });
      }), 'Expected a fully visible storylines panel and heading');
      assert.deepEqual(await headings.allTextContents(), expected);
      assert.equal(await cards.count(), expected.length);
      const sample = await page.evaluate(captureStories);
      assert.deepEqual(sample?.problems, [], 'Clipping, overflow or blank copy on the actual Hybrid layout');
      if (report.game_id) {
        assert.equal(sample.revision, report.reviewed_at, 'Rendered feed revision does not match');
        assert.deepEqual(sample.cards, pages[index], 'Rendered copy differs from approved copy');
      }
      frames.push(await page.screenshot({
        path: path.join(path.dirname(output), `stories-${index + 1}.png`), type: 'png',
      }));
      break;
    }
    assert.equal(frames.length, index + 1, `Story page ${index + 1} never rendered the expected headlines`);
  }
  assert.deepEqual(errors, []);
} finally {
  await browser.close();
}

const esc = text => String(text).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const rows = report.reviewed.map(({ item, score, decision, reason, sources }) => `<tr>
  <td>${score}</td><td>${esc(decision)}</td><td><strong>${esc(item.headline)}</strong><p>${esc(item.detail)}</p></td>
  <td>${esc(reason)}<details><summary>HockeyTech timestamps</summary><ul>${sources.map(source =>
    `<li>${esc(source.key)} <time>${esc(source.fetched_at ?? 'Unavailable')}</time></li>`).join('')}</ul></details></td>
</tr>`).join('\n');
await fs.writeFile(output, `<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>Game TV storyline review</title>
<main><h1>Game TV storyline review</h1>
<p>${report.kept.length} kept from ${report.reviewed.length} candidates. MHL snapshot <time>${esc(report.source_generated_at)}</time>. Reviewed <time>${esc(report.reviewed_at)}</time>.</p>
<p>The Game TV board frames were captured at 1920 × 1080.</p>
${frames.map((frame, i) => `<figure><img width="960" style="max-inline-size:100%;block-size:auto" alt="Game TV storylines page ${i + 1}" src="data:image/png;base64,${frame.toString('base64')}"><figcaption>Storylines page ${i + 1}</figcaption></figure>`).join('\n')}
<h2>Ranked candidates</h2>
<table><thead><tr><th scope="col">Score</th><th scope="col">Decision</th><th scope="col">Story</th><th scope="col">Reason and sources</th></tr></thead>
<tbody>${rows}</tbody></table></main></html>`);
