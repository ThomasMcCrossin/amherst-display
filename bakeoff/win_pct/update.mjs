import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import * as fs from 'node:fs/promises';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { official } from './data.mjs';
import { renderFrame } from './frame.mjs';
import { review } from './review.mjs';

const digest = bytes => createHash('sha256').update(bytes).digest('hex');
const json = value => JSON.stringify(value, null, 2) + '\n';
async function previous(state) {
  try { return JSON.parse(await fs.readFile(path.join(state, 'current', 'receipt.json'), 'utf8')); }
  catch (e) { if (e.code !== 'ENOENT') throw e; return null; }
}

// postgame.sh holds the process-scoped flock across acquisition, review and promotion.
export async function update(state, gameId, { build = official, render = renderFrame, inspect = review } = {}) {
  gameId = String(gameId);
  assert.match(gameId, /^\d+$/);
  const runs = path.join(state, 'runs');
  await fs.mkdir(runs, { recursive: true });
  const dir = await fs.mkdtemp(path.join(runs, gameId + '-'));
  const receipt = { gameId, at: new Date().toISOString() };
  const record = () => fs.writeFile(path.join(dir, 'receipt.json'), json(receipt));
  try {
    const data = await build(gameId);
    if (!data) { await fs.rm(dir, { recursive: true }); return 'ineligible'; }
    const contents = json(data), frame = path.join(dir, 'frame.png');
    receipt.dataSha256 = digest(contents);
    receipt.reviewPolicySha256 = digest(Buffer.concat(await Promise.all(
      ['review.mjs', 'vision-wire.mjs', '../attendance/vision-wire.mjs'].map(name => fs.readFile(new URL(name, import.meta.url))))));
    await fs.writeFile(path.join(dir, 'data.json'), contents);
    const last = await previous(state), current = path.join(state, 'current');
    if (last) {
      const prior = JSON.parse(await fs.readFile(path.join(current, 'data.json'), 'utf8'));
      if (prior.season === data.season) assert.ok(prior.games.every(g => data.games.some(n => n.id === g.id)), 'Previously completed game vanished from schedule');
    }
    await render(data, frame);
    receipt.frameSha256 = digest(await fs.readFile(frame));
    // Re-check the real accepted files. Corrections (even on the same game ID) get a new review.
    if (last?.verdict === 'PASS' && last.reviewPolicySha256 === receipt.reviewPolicySha256 && last.dataSha256 === receipt.dataSha256 && last.frameSha256 === receipt.frameSha256 &&
      digest(await fs.readFile(path.join(current, 'frame.png'))) === receipt.frameSha256 && digest(await fs.readFile(path.join(current, 'data.json'))) === receipt.dataSha256) {
      await fs.rm(dir, { recursive: true }); return 'unchanged';
    }
    receipt.review = await inspect(dir, data, receipt.frameSha256);
    assert.equal(receipt.review.verdict, 'PASS', receipt.review.defects?.join('; ') || 'Design gate did not pass');
    receipt.verdict = 'PASS';
    await record();
    const next = path.join(state, '.next-' + path.basename(dir));
    await fs.symlink(path.relative(state, dir), next);
    await fs.rename(next, current);
    return `accepted ${dir}`;
  } catch (err) {
    receipt.verdict = 'FAIL'; receipt.error = err.message;
    await record(); throw err;
  }
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  console.log(await update(path.resolve(process.argv[2]), process.argv[3]));
}
