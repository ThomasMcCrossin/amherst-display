import { readFile } from 'node:fs/promises';
import { launchLocalBrowser } from '../../scripts/browser.mjs';

const esc = v => String(v).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;');
const fmt = n => n == null ? '—' : n.toLocaleString('en-CA');
const day = iso => new Intl.DateTimeFormat('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' }).format(new Date(iso + 'T12:00:00Z'));
const gameLabel = g => g ? `${day(g.date)} vs ${g.city}` : 'No reported crowd';
const txt = (x, y, cls, value, anchor = 'start', style = '') => `<text x="${x}" y="${y}" class="${cls}" text-anchor="${anchor}"${style ? ` style="${style}"` : ''}>${esc(value)}</text>`;
const rule = (x, y, x2, y2, cls = 'rule') => `<line x1="${x}" y1="${y}" x2="${x2}" y2="${y2}" class="${cls}"/>`;

function chart(d) {
  const left = 596, right = 1824, top = 435;
  const n = d.games.length, pitch = (right - left) / Math.max(1, n);
  // A full MHL season cannot drop or crowd x-axis labels. Up to 13 games sit on one row;
  // denser seasons alternate two rows and keep every bar's date and opponent label readable.
  const dense = n > 13;
  const bottom = dense ? 730 : 790;
  const bw = Math.min(84, pitch * .67);
  const x = i => left + (i + .5) * pitch;
  const high = d.high?.attendance ?? 1;
  const mag = 10 ** Math.floor(Math.log10(Math.max(1, high / 4)));
  const step = Math.max(1, [1, 2, 2.5, 5, 10].map(m => m * mag).find(s => s >= high / 4));
  const max = Math.ceil(high / step) * step;
  const y = v => bottom - (bottom - top) * v / max;
  const plot = [];
  for (let v = 0; v <= max; v += step) {
    plot.push(rule(left, y(v), right, y(v), v ? 'grid' : 'baseline'), txt(left - 18, y(v) + 9, 'axis', fmt(v), 'end'));
  }
  const labelSpan = dense ? pitch * 2 : pitch;
  const maxLabelFactor = d.games.reduce((m, g) => Math.max(m,
    day(g.date).length * .42, String(g.opponent ?? '').length * .60), 2.5);
  const fit = Math.floor((labelSpan - 12) / maxLabelFactor);
  const dateSize = Math.max(16, Math.min(32, fit));
  const oppSize = Math.max(14, Math.min(30, dateSize - 2));
  d.games.forEach((g, i) => {
    if (g.attendance != null) {
      plot.push(`<rect class="${g.id === d.high?.id ? 'peak' : 'bar'}" x="${x(i) - bw / 2}" y="${y(g.attendance)}" width="${bw}" height="${bottom - y(g.attendance)}"/>`,
        txt(x(i), bottom + 42, `result ${g.outcome === 'W' ? 'win' : 'loss'}`, g.outcome, 'middle'));
    } else plot.push(txt(x(i), bottom - 12, 'missing', '–', 'middle'));
    const row = dense && i % 2 ? 1 : 0;
    const dateY = dense ? bottom + (row ? 169 : 86) : bottom + 85;
    const oppY = dense ? bottom + (row ? 206 : 123) : bottom + 122;
    plot.push(
      txt(x(i), dateY, 'tick', day(g.date), 'middle', `font-size:${dateSize}px`),
      txt(x(i), oppY, 'axis opp', g.opponent, 'middle', `font-size:${oppSize}px`),
    );
  });
  let points = '';
  d.rolling.forEach((v, i) => {
    if (v != null) points += `${i && d.rolling[i - 1] != null ? 'L' : 'M'}${x(i)},${y(v)} `;
  });
  plot.push(`<path class="trail-under" d="${points}"/><path class="trail" d="${points}"/>`);
  d.rolling.forEach((v, i) => { if (v != null) plot.push(`<circle cx="${x(i)}" cy="${y(v)}" r="6" class="dot"/>`); });
  return plot.join('');
}

function takeaway(d) {
  const last = d.rolling.at(-1), prior = d.rolling.at(-4);
  if (last != null && prior != null) return `The last three home games averaged ${fmt(last)} fans, ${last === prior ? 'level with' : last > prior ? 'up from' : 'down from'} ${fmt(prior)} in the previous three.`;
  if (last != null) return `The last three home games averaged ${fmt(last)} fans.`;
  return `${d.reported} of ${d.games.length} home games have a reported crowd. Unreported games are not counted in the average.`;
}

export async function frameHtml(d) {
  const asset = async (path, mime) => `data:${mime};base64,${(await readFile(new URL(`../../assets/${path}`, import.meta.url))).toString('base64')}`;
  const [body, display, crest] = await Promise.all([asset('fonts/BarlowSemiCondensed-SemiBold.ttf', 'font/ttf'), asset('fonts/BebasNeue-Regular.ttf', 'font/ttf'), asset('logos/mhl/amherst-ramblers.png', 'image/png')]);
  const real = d.source === 'HockeyTech', missing = d.games.length - d.reported;
  return `<!doctype html><meta charset="utf-8"><title>Ramblers home attendance</title><style>
  @font-face{font-family:Barlow;src:url(${body})} @font-face{font-family:Bebas;src:url(${display})}
  :root{--ice:oklch(97% .012 299);--muted:oklch(84% .032 301);--gold:oklch(87% .151 86);--lilac:oklch(68% .135 304);--deep:oklch(20% .046 302);--grid:oklch(42% .049 301)}
  body{margin:0;background:var(--deep)} svg{display:block} text{font:34px Barlow,sans-serif;fill:var(--ice)}
  .mast,.tag,.goldtag,.issue,.axis,.missing,.tick{font:30px Barlow,sans-serif}.mast,.tag,.goldtag,.issue{letter-spacing:2px}.goldtag,.hero,.issue{fill:var(--gold)}
  .title,.hero,.metric,.ctitle{font-family:Bebas,sans-serif}.title{font-size:104px}.hero{font-size:154px}.metric{font-size:86px}.ctitle{font-size:52px}
  .tag,.axis,.detail,.credit,.missing{fill:var(--muted)}.detail,.credit{font-size:30px}.tick{font-size:32px}.note{font-size:38px}
  .rule,.grid,.baseline{stroke:var(--grid);stroke-width:2}.baseline{stroke:var(--muted)}.grid{stroke-dasharray:5 9}
  .result{font:42px Bebas,sans-serif}.win{fill:oklch(84% .18 148)}.loss{fill:oklch(72% .19 27)}
  .bar{fill:var(--lilac)}.peak{fill:oklch(86% .084 305)}.trail,.trail-under{fill:none;stroke-linejoin:round;stroke-linecap:round}.trail-under,.dot{stroke:var(--deep);stroke-width:11}.trail{stroke:var(--gold);stroke-width:5}.dot{stroke-width:2;fill:var(--gold)}
  </style><svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1920 1080" width="1920" height="1080" role="img" aria-label="Amherst Ramblers home attendance">
  <rect width="1920" height="1080" fill="var(--deep)"/><path d="M0 0H1920V12H0Z" fill="var(--gold)"/>
  <image href="${crest}" x="63" y="32" width="86" height="86"/>
  ${txt(166, 87, 'mast', 'AMHERST RAMBLERS')} ${txt(1848, 87, 'issue', `${d.season}  /  ${real ? 'HOME ATTENDANCE' : 'TEST FIXTURE'}`, 'end')}
  ${rule(72, 128, 1848, 128)} ${txt(72, 240, 'title', 'The home crowd')}
  ${txt(1848, 227, 'tag', `${d.games.length} HOME ${d.games.length === 1 ? 'GAME' : 'GAMES'}  /  ${d.reported} REPORTED`, 'end')}
  ${rule(72, 272, 1848, 272)} ${rule(478, 310, 478, 910)}
  ${txt(72, 352, 'goldtag', missing ? 'REPORTED HIGH' : 'SEASON HIGH')} ${txt(68, 483, 'hero', fmt(d.high?.attendance))} ${txt(73, 538, 'detail', gameLabel(d.high))}
  ${rule(72, 576, 427, 576)} ${txt(72, 630, 'tag', 'LATEST HOME CROWD')} ${txt(70, 711, 'metric', fmt(d.latest?.attendance))} ${txt(73, 755, 'detail', gameLabel(d.latest))}
  ${rule(72, 789, 427, 789)} ${txt(72, 840, 'tag', missing ? 'REPORTED AVERAGE' : 'SEASON AVERAGE')} ${txt(70, 922, 'metric', fmt(d.average))}
  ${txt(526, 355, 'ctitle', 'Fans per home game')} <rect x="1194" y="333" width="22" height="22" class="bar"/>${txt(1232, 355, 'axis', 'Crowd')}
  ${rule(1370, 345, 1424, 345, 'trail')} ${txt(1442, 355, 'axis', '3-game average')}
  ${chart(d)}
  ${rule(72, 954, 1848, 954)} ${txt(72, 1004, 'note', takeaway(d))}
  ${txt(72, 1049, 'credit', real ? 'Official statistics provided by Maritime Hockey League. Powered by HockeyTech.com' : 'Synthetic scaling fixture • Not official attendance')}
  ${missing ? txt(1848, 1049, 'credit', '–  Crowd not reported', 'end') : ''}
  </svg>`;
}

export async function renderFrame(data, dest) {
  const browser = await launchLocalBrowser({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 1920, height: 1080 }, deviceScaleFactor: 1 });
    await page.setContent(await frameHtml(data));
    await page.evaluate(() => document.fonts.ready);
    // Test actual font metrics at broadcast size. Publication must fail rather than crop a name.
    const defects = await page.locator('svg text').evaluateAll(nodes => {
      const ctx = document.createElement('canvas').getContext('2d');
      const boxes = nodes.map(n => {
        const css = getComputedStyle(n), t = n.textContent;
        ctx.font = `${css.fontSize} ${css.fontFamily}`; ctx.letterSpacing = css.letterSpacing === 'normal' ? '0px' : css.letterSpacing;
        ctx.textAlign = { middle: 'center', end: 'right' }[n.getAttribute('text-anchor')] || 'left';
        const m = ctx.measureText(t), x = +n.getAttribute('x'), y = +n.getAttribute('y');
        return { t, r: { left: x - m.actualBoundingBoxLeft, right: x + m.actualBoundingBoxRight,
          top: y - m.actualBoundingBoxAscent, bottom: y + m.actualBoundingBoxDescent } };
      });
      return boxes.flatMap(({ t, r }, i) => {
        if (r.left < 0 || r.top < 0 || r.bottom > 1080 || r.right > 1920) return [`clipped: ${t}`];
        return boxes.slice(i + 1).filter(b => r.left < b.r.right && r.right > b.r.left && r.top < b.r.bottom && r.bottom > b.r.top).map(b => `${t} overlaps ${b.t}`);
      });
    });
    if (defects.length) throw new Error(defects.join('; '));
    await page.screenshot({ path: dest, type: 'png' });
  } finally { await browser.close(); }
}
