// Standalone proof page. Fixtures never enter the official event/publish command.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import * as fs from 'node:fs/promises';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { snapshot } from './data.mjs';
import { renderFrame } from './frame.mjs';

export function fixture(n) {
  const opponents = [['Grand Falls','GFR'], ['Campbellton','CAM'], ['Pictou County','PCC'], ['Chaleur','CHA'], ['Summerside','SWC'], ['Truro','TRU'], ['Valley','VAL']];
  const games = Array.from({ length: n }, (_, i) => {
    const [city, opponent] = opponents[i % opponents.length];
    const homeGoals = [1, 0, 1, 4, 3][i % 5], awayGoals = 2;
    return { id: `test-${i + 1}`, city, opponent, homeGoals, awayGoals, outcome: homeGoals > awayGoals ? 'W' : 'L', date: new Date(Date.UTC(2026, 8, 12 + i * 7)).toISOString().slice(0,10),
      attendance: i === 12 ? null : 546 + ((i * 137 + i * i * 3) % 560) };
  });
  return snapshot(games, '2026-27', 'Synthetic fixture');
}
const escape = v => String(v).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;');
async function buildPreview(accepted, dest, piProof) {
  const receipt = JSON.parse(await fs.readFile(path.join(accepted, 'receipt.json')));
  const data = await fs.readFile(path.join(accepted, 'data.json'));
  const current = await fs.readFile(path.join(accepted, 'frame.png'));
  const hash = b => createHash('sha256').update(b).digest('hex');
  assert.ok(receipt.verdict === 'PASS' && receipt.frameSha256 === hash(current) && receipt.dataSha256 === hash(data), 'Preview requires the matching accepted frame and data');
  await fs.mkdir(dest, { recursive: true });
  const panels = [['Current season · official HockeyTech counts', current]];
  for (const n of [18, 28]) {
    const file = path.join(dest, `test-${n}.png`);
    await renderFrame(fixture(n), file);
    panels.push([`${n} home games · synthetic layout test`, await fs.readFile(file)]);
  }
  if (piProof) {
    const proof = JSON.parse(await fs.readFile(piProof));
    const capture = await fs.readFile(path.join(path.dirname(piProof), 'pi-screen.png'));
    assert.ok(proof.src === `file:///home/canteenpi/canteen-promo/slides/${receipt.frameSha256}.png` && proof.captureSha256 === hash(capture), 'Pi proof must match the accepted slide and kiosk capture');
    panels.push([`Live Pi 4 rotation · ${proof.at} · ${receipt.frameSha256.slice(0, 12)}`, capture]);
  }
  const meta = receipt.review.receipt ?? null;
  const legacy = !meta && Array.isArray(receipt.review.wire) ? receipt.review.wire : null;
  const req = meta ?? { model: legacy?.[0]?.model, effort: legacy?.[0]?.effort, service_tier: legacy?.[0]?.service_tier };
  const res = { service_tier: legacy?.[1]?.service_tier ?? meta?.status ?? null };
  const html = `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Ramblers | Attendance preview</title>
<style>:root{color-scheme:dark;font:112.5%/1.5 system-ui,sans-serif;background:oklch(18% .035 300);color:oklch(97% .01 300)}body{max-inline-size:90rem;margin-inline:auto;padding:clamp(1rem,.6rem + 2vw,3rem)}h1{font-size:clamp(2rem,1.5rem + 2vw,4rem);margin-block:0}.status,strong{color:oklch(87% .151 86)}figure{margin:0;margin-block:2.5rem}figcaption{font-weight:700;margin-block-end:.7rem}img{display:block;inline-size:100%;block-size:auto}.report{max-inline-size:70ch}li+li{margin-block-start:.5rem}</style>
<main><p class="status">Game TV · ${piProof ? 'Verified on the Pi 4' : 'Design proof'}</p><h1>Ramblers home attendance</h1><p>The first frame uses official home finals. A green W is a Ramblers win; a red L is a loss. The next two frames use synthetic scores and crowds to test spacing.</p>
${panels.map(([label, png], i) => `<figure><figcaption>${i + 1}. ${escape(label)}</figcaption><img alt="${escape(label)} attendance graph" width="1920" height="1080" src="data:image/png;base64,${png.toString('base64')}"></figure>`).join('')}
<section class="report"><h2>Current frame: visual review <strong>PASS</strong></h2><p>${escape(req.model ?? '')} · ${escape(req.effort ?? '')} reasoning · ${meta ? `first-party Antigravity ${escape(meta.status ?? '')}` : `requested tier ${escape(req.service_tier ?? 'default (omitted)')} · provider tier ${escape(res.service_tier ?? 'not reported')}`}</p><ul>${receipt.review.observations.map(s => `<li>${escape(s)}</li>`).join('')}</ul></section></main></html>`;
  await fs.writeFile(path.join(dest, 'attendance.html'), html);
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) await buildPreview(process.argv[2], process.argv[3], process.argv[4]);
