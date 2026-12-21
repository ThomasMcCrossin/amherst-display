// Standalone proof page. Fixtures never enter the official event/publish command.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import * as fs from 'node:fs/promises';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { snapshot } from './data.mjs';
import { renderFrame } from './frame.mjs';

export function fixture(n) {
  const opponents = [
    ['Grand Falls', 'GFR'], ['Campbellton', 'CAM'], ['Pictou County', 'PCC'],
    ['Chaleur', 'CHA'], ['Summerside', 'SWC'], ['Truro', 'TRU'], ['Valley', 'VAL'],
    ['Yarmouth', 'YAR'], ['Miramichi', 'MIR'], ['Edmundston', 'EDM'], ['West Kent', 'WKS'],
  ];
  const outcomes = [
    { result: 'W', gf: 4, ga: 2, decision: 'REG' },
    { result: 'W', gf: 3, ga: 1, decision: 'REG' },
    { result: 'L', gf: 1, ga: 3, decision: 'REG' },
    { result: 'W', gf: 3, ga: 2, decision: 'OT' },
    { result: 'OTL', gf: 2, ga: 3, decision: 'OT' },
    { result: 'W', gf: 5, ga: 2, decision: 'REG' },
    { result: 'SOL', gf: 2, ga: 3, decision: 'SO' },
    { result: 'L', gf: 0, ga: 2, decision: 'REG' },
    { result: 'W', gf: 4, ga: 3, decision: 'SO' },
    { result: 'L', gf: 2, ga: 4, decision: 'REG' },
    { result: 'OTL', gf: 1, ga: 2, decision: 'OT' },
    { result: 'W', gf: 4, ga: 1, decision: 'REG' },
  ];
  const start = Date.UTC(2026, 8, 10);
  const games = Array.from({ length: n }, (_, i) => {
    const [city, opponent] = opponents[i % opponents.length];
    const { result, gf, ga, decision } = outcomes[i % outcomes.length];
    const home = i % 2 === 0;
    const date = new Date(start + Math.floor(i * 3.5) * 86_400_000).toISOString().slice(0, 10);
    const homeGoals = home ? gf : ga;
    const awayGoals = home ? ga : gf;
    return {
      id: `test-${i + 1}`,
      seasonId: 'test',
      date,
      home,
      city,
      opponent,
      homeGoals,
      awayGoals,
      goalsFor: gf,
      goalsAgainst: ga,
      result,
      decision,
    };
  });
  return snapshot(games, '2026-27', 'Synthetic fixture');
}

const escape = v => String(v).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;');

export async function buildPreview(accepted, dest) {
  const receipt = JSON.parse(await fs.readFile(path.join(accepted, 'receipt.json')));
  const data = await fs.readFile(path.join(accepted, 'data.json'));
  const current = await fs.readFile(path.join(accepted, 'frame.png'));
  const hash = b => createHash('sha256').update(b).digest('hex');
  assert.ok(receipt.verdict === 'PASS' && receipt.frameSha256 === hash(current) && receipt.dataSha256 === hash(data), 'Preview requires the matching accepted frame and data');
  const dataJson = JSON.parse(data);
  await fs.mkdir(dest, { recursive: true });
  const panels = [[`Current ${dataJson.season ?? ''} season · ${dataJson.gamesPlayed ?? 0} GP · official HockeyTech data`, current]];
  for (const n of [1, 15, 30, 52]) {
    const file = path.join(dest, `test-${n}.png`);
    await renderFrame(fixture(n), file);
    panels.push([`${n}-game synthetic scaling test · not official statistics`, await fs.readFile(file)]);
  }
  const [req, res] = receipt.review.wire ?? [{}, {}];
  const observations = Array.isArray(receipt.review.observations) ? receipt.review.observations : [];
  const html = `<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Ramblers | Winning percentage preview</title>
<style>
:root{color-scheme:dark;font:112.5%/1.5 system-ui,sans-serif;background:oklch(20% .046 302);color:oklch(97% .012 299)}
body{max-inline-size:90rem;margin-inline:auto;padding-inline:clamp(1rem,.6rem + 2vw,3rem);padding-block:clamp(1rem,.6rem + 2vw,3rem)}
h1{font-size:clamp(2rem,1.5rem + 2vw,4rem);margin-block:0;line-height:1.1}
.status,strong{color:oklch(87% .151 86)}
figure{margin:0;margin-block:2.5rem}
figcaption{font-weight:700;margin-block-end:.7rem;color:oklch(84% .032 301)}
img{display:block;inline-size:100%;block-size:auto;border-radius:.5rem}
.report{max-inline-size:70ch}
li+li{margin-block-start:.5rem}
.meta{color:oklch(84% .032 301)}
</style>
<main>
<p class="status">Game TV · Design proof</p>
<h1>Ramblers winning percentage</h1>
<p>The first frame is the exact accepted official HockeyTech season frame. The remaining frames use synthetic scores and dates to verify layout scaling at 1, 15, 30 and 52 games.</p>
${panels.map(([label, png], i) => `<figure><figcaption>${i + 1}. ${escape(label)}</figcaption><img alt="${escape(label)} winning percentage graph" width="1920" height="1080" src="data:image/png;base64,${png.toString('base64')}"></figure>`).join('')}
<section class="report">
<h2>Visual QA review <strong>PASS</strong></h2>
<p class="meta">${escape(req.model ?? '—')} · ${escape(req.effort ?? '—')} reasoning · requested tier ${escape(req.service_tier ?? 'default (omitted)')} · provider tier ${escape(res.service_tier ?? 'not reported')}</p>
<p class="meta">Reported hero: ${escape(receipt.review.reportedWinPct ?? '—')} · record ${escape(receipt.review.reportedRecord ?? '—')} · ${escape(receipt.review.gamesPlayed ?? '—')} GP · internal game IDs ${receipt.review.noInternalGameIds ? 'none' : 'present'}</p>
<ul>${observations.map(s => `<li>${escape(s)}</li>`).join('')}</ul>
</section>
</main>
</html>`;
  await fs.writeFile(path.join(dest, 'win-pct.html'), html);
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) await buildPreview(process.argv[2], process.argv[3]);
