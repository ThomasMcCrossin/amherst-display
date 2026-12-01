import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import { validate } from './build_insights.mjs';
import { generateCandidates, reviewCandidates } from './review_candidates.mjs';

// Approved in ThomasMcCrossin/watch-rams#110 (comment 7301500120).
const approved = new Map([
  ['Miller put up 14 points in Amherst’s last five games',
    'Coen Miller had 4 goals and 10 assists in 5 appearances through Nov 28.'],
  ['Amherst scored 9 last time Valley visited',
    '9–6 on Nov 21. The teams meet again at Amherst Stadium on Dec 5.'],
  ['Amherst Stadium’s largest reported crowd was 815',
    '815 against CAM on Oct 17. Average: 699 over 11 reported home crowds.'],
  ['Amherst’s power play went 12-for-27 in five games',
    '44% on the power play over five games through Nov 28.'],
  ['Wheeler earned a star in 2 of the last five games',
    'Zach Wheeler was first star in 1 of those games through Nov 28.'],
]);

export function publishCandidates(board, insights, now = Date.now()) {
  if (insights.source_generated_at !== board.generated_at) {
    throw new Error('Board and insights revisions differ');
  }
  const ids = new Set(insights.items.map(item => item.id));
  const headlines = new Set(insights.items.map(item => item.headline.toLowerCase()));
  const candidates = generateCandidates(board).filter(({ item }) =>
    approved.get(item.headline) === item.detail && !ids.has(item.id) && !headlines.has(item.headline.toLowerCase()));
  const { reviewed } = reviewCandidates(board, candidates, now);
  const curated = reviewed.filter(row => row.decision === 'kept').map(({ item, sources }) => ({
    ...item,
    source_fetched_at: Object.fromEntries(sources.map(({ key, fetched_at }) => [key, fetched_at])),
  }));
  const items = [...curated, ...insights.items];
  const errors = validate(items, board);
  if (errors.length) throw new Error(errors.join('\n'));
  return { ...insights, items };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const boardPath = new URL('./data/board.json', import.meta.url);
  const insightsPath = new URL('./data/insights.json', import.meta.url);
  const board = JSON.parse(fs.readFileSync(boardPath, 'utf8'));
  const insights = JSON.parse(fs.readFileSync(insightsPath, 'utf8'));
  const output = publishCandidates(board, insights);
  process.stdout.write(JSON.stringify(output, null, 2) + '\n');
}
