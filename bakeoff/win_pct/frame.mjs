import { readFile } from 'node:fs/promises';
import { launchLocalBrowser } from '../../scripts/browser.mjs';
import { formatPct } from './data.mjs';

const esc = v => String(v)
  .replaceAll('&', '&amp;')
  .replaceAll('<', '&lt;')
  .replaceAll('>', '&gt;')
  .replaceAll('"', '&quot;');

const shortDate = iso => new Intl.DateTimeFormat('en-US', {
  month: 'short',
  day: 'numeric',
  timeZone: 'UTC',
}).format(new Date(`${iso}T12:00:00Z`));

const txt = (x, y, cls, value, anchor = 'start', extra = '') =>
  `<text x="${x}" y="${y}" class="${cls}" text-anchor="${anchor}"${extra ? ` ${extra}` : ''}>${esc(value)}</text>`;

const rule = (x, y, x2, y2, cls = 'rule') =>
  `<line x1="${x}" y1="${y}" x2="${x2}" y2="${y2}" class="${cls}"/>`;

function outcomeClass(result) {
  if (result === 'W') return 'win';
  if (result === 'OTL' || result === 'SOL') return 'otl';
  return 'loss';
}

function outcomeChipLabel(result) {
  if (result === 'OTL') return 'OT';
  if (result === 'SOL') return 'SO';
  return result;
}

/**
 * Deterministically select x-axis milestone indices (0-based) so labels scale cleanly
 * from 1 to 52+ games with zero overlapping, clipped, or dropped milestones.
 * Game 1 and the latest game are always labeled.
 */
export function selectTickIndices(n, plotWidth) {
  if (n <= 0) return [];
  if (n === 1) return [0];
  if (n <= 8) return Array.from({ length: n }, (_, i) => i);

  const minGapPx = 124;
  const xPos = idx => (idx / (n - 1)) * plotWidth;
  const last = n - 1;

  // Choose clean human-friendly milestone intervals:
  //  9..16 -> odd games (G1, G3, G5, ..., Gn)
  // 17..35 -> multiples of 5 (G1, G5, G10, G15, ..., Gn)
  // 36..60 -> multiples of 10 (G1, G10, G20, G30, G40, ..., Gn)
  // >60    -> multiples of 15/20 as needed
  let raw = [0];
  if (n <= 16) {
    for (let idx = 2; idx < last; idx += 2) raw.push(idx);
  } else {
    const step = n <= 35 ? 5 : n <= 65 ? 10 : Math.ceil(n / 6 / 5) * 5;
    for (let gameNum = step; gameNum < n; gameNum += step) {
      raw.push(gameNum - 1);
    }
  }

  // Enforce minimum horizontal distance while always keeping G1 and Gn.
  const filtered = [0];
  for (let k = 1; k < raw.length; k++) {
    const idx = raw[k];
    if (xPos(idx) - xPos(filtered.at(-1)) >= minGapPx) {
      filtered.push(idx);
    }
  }
  while (filtered.length > 1 && xPos(last) - xPos(filtered.at(-1)) < minGapPx) {
    filtered.pop();
  }
  if (filtered.at(-1) !== last) filtered.push(last);
  return filtered;
}

function buildTakeaway(d) {
  const gp = d.gamesPlayed;
  if (!gp || !d.latest) return 'No completed games recorded yet this season.';
  const g = d.latest;
  const loc = g.home ? 'vs' : 'at';
  const score = `${g.goalsFor}–${g.goalsAgainst} ${g.result}`;
  const pct = formatPct(d.currentWinPct);
  if (gp === 1) {
    return `Season opener: Amherst stands at ${pct} after ${shortDate(g.date)} ${loc} ${g.city} (${score}).`;
  }
  const l5 = d.last5;
  const prior = l5.priorWinPct;
  if (gp >= 6 && prior != null) {
    const diff = d.currentWinPct - prior;
    const trend = Math.abs(diff) < 0.0005
      ? `steady at ${pct}`
      : diff > 0
        ? `up from ${formatPct(prior)} five games ago`
        : `down from ${formatPct(prior)} five games ago`;
    return `Amherst is ${l5.formatted} in the last five games, ${trend}.`;
  }
  return `Through ${gp} games, Amherst is ${d.record.formatted} (${pct}) after ${shortDate(g.date)} ${loc} ${g.city} (${score}).`;
}

function renderLast5Chips(results, xStart, yTop) {
  if (!results.length) return '';
  const chipW = 68;
  const chipH = 40;
  const gap = 12;
  return results.map((res, i) => {
    const x = xStart + i * (chipW + gap);
    const cls = outcomeClass(res);
    const label = outcomeChipLabel(res);
    return `<rect x="${x}" y="${yTop}" width="${chipW}" height="${chipH}" rx="8" class="chip chip-${cls}"/>` +
      txt(x + chipW / 2, yTop + 29, `chip-text chip-text-${cls}`, label, 'middle');
  }).join('');
}

function renderChart(d) {
  const left = 664;
  const right = 1812;
  const top = 398;
  const bottom = 790;
  const plotW = right - left;
  const plotH = bottom - top;
  const n = d.games.length;

  const x = i => (n <= 1 ? left + plotW * 0.5 : left + (i / (n - 1)) * plotW);
  const y = v => bottom - Math.max(0, Math.min(1, v)) * plotH;

  const parts = [];

  // Subtle chart surface wash for visual grounding without heavy borders.
  parts.push(`<rect x="${left}" y="${top}" width="${plotW}" height="${plotH}" rx="10" class="plot-bg"/>`);

  // Y-axis gridlines & labels (1.000, .750, .500, .250, .000).
  const yTicks = [1, 0.75, 0.5, 0.25, 0];
  for (const v of yTicks) {
    const py = y(v);
    const isHalf = v === 0.5;
    const isBase = v === 0;
    const lineCls = isHalf ? 'half-line' : isBase ? 'baseline' : 'grid';
    const labelCls = isHalf ? 'axis axis-half' : 'axis';
    parts.push(
      rule(left, py, right, py, lineCls),
      txt(left - 20, py + 9, labelCls, formatPct(v), 'end'),
    );
  }

  if (!n) return parts.join('');

  // Area fill + bold cumulative Win % broadcast curve.
  if (n === 1) {
    const g = d.games[0];
    const py = y(g.winPct);
    const px = x(0);
    parts.push(
      `<rect x="${left + 120}" y="${py}" width="${plotW - 240}" height="${bottom - py}" fill="url(#winArea)" opacity="0.65"/>`,
      `<line x1="${left + 120}" y1="${py}" x2="${right - 120}" y2="${py}" class="curve-under"/>`,
      `<line x1="${left + 120}" y1="${py}" x2="${right - 120}" y2="${py}" class="curve"/>`,
      `<circle cx="${px}" cy="${py}" r="14" class="beacon-halo"/>`,
      `<circle cx="${px}" cy="${py}" r="9" class="beacon"/>`,
    );
  } else {
    const coords = d.games.map((g, i) => [x(i), y(g.winPct)]);
    const lineD = coords.map(([px, py], i) => `${i === 0 ? 'M' : 'L'}${px.toFixed(1)},${py.toFixed(1)}`).join(' ');
    const areaD = `${lineD} L${coords.at(-1)[0].toFixed(1)},${bottom} L${coords[0][0].toFixed(1)},${bottom} Z`;

    parts.push(
      `<path d="${areaD}" fill="url(#winArea)"/>`,
      `<path d="${lineD}" class="curve-under"/>`,
      `<path d="${lineD}" class="curve"/>`,
    );

    // Subtle vertex dots for smaller seasons; keep curve sleek when dense.
    const dotR = n <= 16 ? 5 : n <= 32 ? 3.5 : 2.5;
    for (let i = 0; i < n - 1; i++) {
      const [px, py] = coords[i];
      parts.push(`<circle cx="${px.toFixed(1)}" cy="${py.toFixed(1)}" r="${dotR}" class="node"/>`);
    }

    // Prominent latest-game beacon.
    const [lx, ly] = coords.at(-1);
    parts.push(
      `<circle cx="${lx.toFixed(1)}" cy="${ly.toFixed(1)}" r="15" class="beacon-halo"/>`,
      `<circle cx="${lx.toFixed(1)}" cy="${ly.toFixed(1)}" r="8.5" class="beacon"/>`,
    );
  }

  // Game-by-game compact outcome rhythm strip just below baseline (1..52+ games).
  const stripY = bottom + 14;
  const stripH = 12;
  const pipW = n <= 1 ? 48 : Math.max(8, Math.min(28, (plotW / n) * 0.62));
  d.games.forEach((g, i) => {
    const px = x(i) - pipW / 2;
    parts.push(`<rect x="${px.toFixed(1)}" y="${stripY}" width="${pipW.toFixed(1)}" height="${stripH}" rx="3" class="strip strip-${outcomeClass(g.result)}"/>`);
  });

  // Deterministic, collision-free milestone ticks (game number + date).
  const tickIndices = selectTickIndices(n, plotW);
  for (const idx of tickIndices) {
    const g = d.games[idx];
    const px = x(idx);
    const isLast = idx === n - 1;
    parts.push(
      rule(px, bottom, px, bottom + 10, isLast ? 'tick-mark tick-mark-latest' : 'tick-mark'),
      txt(px, bottom + 58, isLast ? 'tick tick-latest' : 'tick', `G${g.gameNumber}`, 'middle'),
      txt(px, bottom + 88, 'tick-date', shortDate(g.date), 'middle'),
    );
  }

  // Latest-game value callout pill — positioned safely inside the plot with dark fill so
  // gridlines and neighboring curve vertices never collide with the digits.
  const latest = d.latest;
  const lx = x(n - 1);
  const ly = y(latest.winPct);
  const pillW = 104;
  const pillH = 44;
  const pillX = n === 1
    ? Math.min(right - pillW - 12, lx + 24)
    : Math.max(left + 12, Math.min(right - pillW, lx - pillW - 18));
  const nearPoints = d.games
    .map((g, i) => ({ px: x(i), py: y(g.winPct) }))
    .filter(p => p.px >= pillX - 10 && p.px <= pillX + pillW + 10);
  const highestNearY = nearPoints.length ? Math.min(...nearPoints.map(p => p.py)) : ly;
  const lowestNearY = nearPoints.length ? Math.max(...nearPoints.map(p => p.py)) : ly;
  const aboveY = highestNearY - pillH - 18;
  const belowY = lowestNearY + 20;
  const pillY = aboveY >= top + 10
    ? aboveY
    : Math.min(bottom - pillH - 10, belowY);
  parts.push(
    `<rect x="${pillX.toFixed(1)}" y="${pillY.toFixed(1)}" width="${pillW}" height="${pillH}" rx="8" class="callout-pill"/>`,
    txt((pillX + pillW / 2).toFixed(1), (pillY + 32).toFixed(1), 'callout-val', formatPct(latest.winPct), 'middle'),
  );

  return parts.join('');
}

export async function frameHtml(d) {
  const asset = async (rel, mime) =>
    `data:${mime};base64,${(await readFile(new URL(`../../assets/${rel}`, import.meta.url))).toString('base64')}`;

  const [bodySemi, bodyReg, display, crest] = await Promise.all([
    asset('fonts/BarlowSemiCondensed-SemiBold.ttf', 'font/ttf'),
    asset('fonts/BarlowSemiCondensed-Regular.ttf', 'font/ttf'),
    asset('fonts/BebasNeue-Regular.ttf', 'font/ttf'),
    asset('logos/mhl/amherst-ramblers.png', 'image/png'),
  ]);

  const official = d.source === 'HockeyTech';
  const gp = d.gamesPlayed;
  const gpLabel = `${gp} ${gp === 1 ? 'GAME' : 'GAMES'} PLAYED`;
  const latest = d.latest;
  const latestSummary = latest
    ? `LATEST: ${shortDate(latest.date).toUpperCase()} ${latest.home ? 'VS' : '@'} ${latest.opponent} (${latest.goalsFor}–${latest.goalsAgainst} ${latest.result})`
    : 'NO COMPLETED GAMES';
  const last5Heading = gp < 5 ? `LAST ${gp} ${gp === 1 ? 'GAME' : 'GAMES'}` : 'LAST 5 GAMES';
  const streakLabel = d.streak ? d.streak.label : '—';
  const streakCls = d.streak ? outcomeClass(d.streak.type) : 'muted';

  return `<!doctype html>
<html lang="en">
<meta charset="utf-8">
<title>Amherst Ramblers winning percentage</title>
<style>
  @font-face { font-family: Barlow; font-weight: 600; src: url(${bodySemi}); }
  @font-face { font-family: Barlow; font-weight: 400; src: url(${bodyReg}); }
  @font-face { font-family: Bebas; font-weight: 400; src: url(${display}); }

  :root {
    --deep: oklch(20% .046 302);
    --surface: color-mix(in oklch, var(--deep) 84%, oklch(36% .065 302));
    --ice: oklch(97% .012 299);
    --muted: oklch(84% .032 301);
    --grid: oklch(42% .049 301);
    --gold: oklch(87% .151 86);
    --gold-line: color-mix(in oklch, var(--gold) 78%, var(--grid));
    --lilac: oklch(68% .135 304);
    --win: oklch(84% .18 148);
    --loss: oklch(72% .19 27);
    --otl: oklch(83% .13 78);
  }

  *, *::before, *::after { box-sizing: border-box; }
  body {
    margin: 0;
    inline-size: 1920px;
    block-size: 1080px;
    overflow: clip;
    background: var(--deep);
    font-synthesis: none;
  }
  svg { display: block; inline-size: 1920px; block-size: 1080px; }

  text {
    font-family: Barlow, sans-serif;
    font-weight: 600;
    fill: var(--ice);
  }

  .tabular { font-variant-numeric: tabular-nums; }

  .mast, .tag, .goldtag, .issue, .latest-meta {
    font-size: 28px;
    letter-spacing: 2px;
  }
  .goldtag, .hero, .issue, .axis-half, .tick-latest, .callout-val { fill: var(--gold); }
  .tag, .axis, .detail, .credit, .tick-date, .split-pct, .legend { fill: var(--muted); }

  .title, .hero, .metric, .ctitle, .split-rec, .callout-val, .streak-text {
    font-family: Bebas, sans-serif;
    font-weight: 400;
  }

  .title { font-size: 98px; letter-spacing: 1px; }
  .hero { font-size: 148px; font-variant-numeric: tabular-nums; }
  .metric { font-size: 58px; font-variant-numeric: tabular-nums; }
  .split-rec { font-size: 44px; font-variant-numeric: tabular-nums; }
  .split-pct { font-size: 26px; font-variant-numeric: tabular-nums; }
  .ctitle { font-size: 48px; letter-spacing: 1px; }

  .record-line { font-size: 30px; font-variant-numeric: tabular-nums; }
  .detail { font-size: 26px; font-variant-numeric: tabular-nums; }
  .latest-meta { font-size: 24px; fill: var(--muted); font-variant-numeric: tabular-nums; }
  .legend { font-size: 26px; }
  .axis { font-size: 28px; font-variant-numeric: tabular-nums; }
  .axis-half { font-size: 30px; fill: var(--gold); }
  .tick { font-size: 26px; font-variant-numeric: tabular-nums; }
  .tick-latest { fill: var(--gold); }
  .tick-date { font-size: 22px; font-weight: 400; }
  .note { font-size: 34px; }
  .credit { font-size: 26px; font-weight: 400; }

  .plot-bg { fill: var(--surface); }
  .rule, .grid, .baseline, .tick-mark { stroke: var(--grid); stroke-width: 2; }
  .baseline { stroke: var(--muted); }
  .grid { stroke-dasharray: 5 9; }
  .half-line { stroke: var(--gold-line); stroke-width: 2.5; stroke-dasharray: 12 8; }
  .tick-mark-latest { stroke: var(--gold); stroke-width: 3; }

  .curve-under, .curve { fill: none; stroke-linejoin: round; stroke-linecap: round; }
  .curve-under { stroke: var(--deep); stroke-width: 11; }
  .curve { stroke: var(--gold); stroke-width: 5.5; }
  .node { fill: var(--gold); stroke: var(--deep); stroke-width: 2; }
  .beacon-halo { fill: color-mix(in oklch, var(--gold) 22%, transparent); stroke: var(--deep); stroke-width: 3; }
  .beacon { fill: var(--gold); stroke: var(--deep); stroke-width: 3; }

  .callout-pill {
    fill: color-mix(in oklch, var(--deep) 92%, black);
    stroke: var(--gold);
    stroke-width: 2;
  }
  .callout-val { font-size: 34px; font-variant-numeric: tabular-nums; }

  .chip-win { fill: color-mix(in oklch, var(--win) 18%, var(--deep)); stroke: var(--win); stroke-width: 2; }
  .chip-loss { fill: color-mix(in oklch, var(--loss) 18%, var(--deep)); stroke: var(--loss); stroke-width: 2; }
  .chip-otl { fill: color-mix(in oklch, var(--otl) 18%, var(--deep)); stroke: var(--otl); stroke-width: 2; }
  .chip-text { font-size: 24px; letter-spacing: 1px; }
  .chip-text-win { fill: var(--win); }
  .chip-text-loss { fill: var(--loss); }
  .chip-text-otl { fill: var(--otl); }

  .streak-pill-win { fill: color-mix(in oklch, var(--win) 18%, var(--deep)); stroke: var(--win); stroke-width: 2; }
  .streak-pill-loss { fill: color-mix(in oklch, var(--loss) 18%, var(--deep)); stroke: var(--loss); stroke-width: 2; }
  .streak-pill-otl { fill: color-mix(in oklch, var(--otl) 18%, var(--deep)); stroke: var(--otl); stroke-width: 2; }
  .streak-pill-muted { fill: var(--surface); stroke: var(--grid); stroke-width: 2; }
  .streak-text { font-size: 36px; letter-spacing: 1px; font-variant-numeric: tabular-nums; }
  .streak-text-win { fill: var(--win); }
  .streak-text-loss { fill: var(--loss); }
  .streak-text-otl { fill: var(--otl); }
  .streak-text-muted { fill: var(--muted); }

  .strip-win { fill: var(--win); }
  .strip-loss { fill: var(--loss); }
  .strip-otl { fill: var(--otl); }
</style>
<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1920 1080" width="1920" height="1080" role="img" aria-label="Amherst Ramblers cumulative winning percentage">
  <defs>
    <linearGradient id="winArea" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="oklch(87% .151 86)" stop-opacity="0.24"/>
      <stop offset="55%" stop-color="oklch(68% .135 304)" stop-opacity="0.14"/>
      <stop offset="100%" stop-color="oklch(20% .046 302)" stop-opacity="0"/>
    </linearGradient>
  </defs>

  <rect width="1920" height="1080" fill="var(--deep)"/>
  <path d="M0 0H1920V12H0Z" fill="var(--gold)"/>

  <!-- Top broadcast masthead -->
  <image href="${crest}" x="64" y="30" width="84" height="84"/>
  ${txt(166, 84, 'mast', 'AMHERST RAMBLERS')}
  ${txt(1848, 84, 'issue', `${d.season}  /  ${official ? 'WINNING PERCENTAGE' : 'TEST FIXTURE'}`, 'end')}
  ${rule(72, 124, 1848, 124)}

  <!-- Main screen header -->
  ${txt(72, 224, 'title', 'WINNING PERCENTAGE')}
  ${txt(1848, 214, 'tag tabular', `${gpLabel}  /  ${d.record.formatted}`, 'end')}
  ${rule(72, 256, 1848, 256)}

  <!-- Left KPI rail -->
  ${rule(512, 280, 512, 916)}

  ${txt(72, 308, 'goldtag', 'CURRENT WIN %')}
  ${txt(68, 452, 'hero', formatPct(d.currentWinPct))}
  ${txt(72, 528, 'record-line', `${d.record.formatted}  •  ${d.record.pts} PTS`)}
  ${txt(72, 564, 'detail', `${gp} GP  •  ${formatPct(d.currentPtsPct)} PTS%`)}

  ${rule(72, 584, 476, 584)}

  ${txt(72, 622, 'tag', last5Heading)}
  ${txt(72, 684, 'metric', d.last5.formatted)}
  <rect x="356" y="636" width="116" height="52" rx="10" class="streak-pill-${streakCls}"/>
  ${txt(414, 675, `streak-text streak-text-${streakCls}`, streakLabel, 'middle')}
  ${renderLast5Chips(d.last5.results, 72, 708)}

  ${rule(72, 766, 476, 766)}

  ${txt(72, 804, 'tag', 'HOME')}
  ${txt(72, 856, 'split-rec', d.splits.home.formatted)}
  ${txt(72, 898, 'split-pct', `${formatPct(d.splits.home.winPct)}  (${d.splits.home.gp} GP)`)}

  ${txt(284, 804, 'tag', 'ROAD')}
  ${txt(284, 856, 'split-rec', d.splits.road.formatted)}
  ${txt(284, 898, 'split-pct', `${formatPct(d.splits.road.winPct)}  (${d.splits.road.gp} GP)`)}

  <!-- Main broadcast chart stage -->
  ${txt(556, 332, 'ctitle', 'CUMULATIVE WIN % BY GAME')}
  ${rule(1390, 318, 1442, 318, 'curve')}
  ${txt(1456, 328, 'legend', 'Win %')}
  ${rule(1588, 318, 1640, 318, 'half-line')}
  ${txt(1654, 328, 'legend', '.500 mark')}
  ${txt(556, 372, 'latest-meta', latestSummary)}

  ${renderChart(d)}

  <!-- Footer takeaway + official credit -->
  ${rule(72, 940, 1848, 940)}
  ${txt(72, 994, 'note', buildTakeaway(d))}
  ${txt(72, 1044, 'credit', official ? 'Official statistics provided by Maritime Hockey League. Powered by HockeyTech.com' : 'Synthetic scaling fixture • Not official statistics')}
  ${txt(1848, 1044, 'credit', 'Win % = W ÷ GP', 'end')}
</svg>
</html>`;
}

export async function renderFrame(data, dest) {
  const browser = await launchLocalBrowser({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 1920, height: 1080 }, deviceScaleFactor: 1 });
    await page.setContent(await frameHtml(data));
    await page.evaluate(() => document.fonts.ready);

    // Measure actual rendered DOM bounds in headless Chrome; fail closed on any clip or overlap.
    const defects = await page.locator('svg text').evaluateAll(nodes => {
      const boxes = nodes.map(node => {
        const rect = node.getBoundingClientRect();
        return {
          text: node.textContent ?? '',
          cls: node.getAttribute('class') ?? '',
          r: {
            left: rect.left,
            right: rect.right,
            top: rect.top,
            bottom: rect.bottom,
            width: rect.width,
            height: rect.height,
          },
        };
      });
      const issues = [];
      for (let i = 0; i < boxes.length; i++) {
        const { text, r } = boxes[i];
        if (r.width <= 0 || r.height <= 0 || r.left < 0 || r.top < 0 || r.right > 1920 || r.bottom > 1080) {
          issues.push(`clipped: ${text}`);
        }
        for (let j = i + 1; j < boxes.length; j++) {
          const b = boxes[j];
          // Allow 1px subpixel tolerance only; flag any real bounding-box overlap.
          if (r.left + 1 < b.r.right && r.right - 1 > b.r.left && r.top + 1 < b.r.bottom && r.bottom - 1 > b.r.top) {
            issues.push(`${text} overlaps ${b.text}`);
          }
        }
      }
      return issues;
    });
    if (defects.length) throw new Error(defects.join('; '));
    await page.screenshot({ path: dest, type: 'png' });
  } finally {
    await browser.close();
  }
}
