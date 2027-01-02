import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
import test from 'node:test';
import vm from 'node:vm';

const REPO_ROOT = path.resolve(new URL('..', import.meta.url).pathname);
const HYBRID_DIR = path.join(REPO_ROOT, 'bakeoff', 'designs', 'hybrid');

function cssRuleBody(css, selector) {
  const escaped = selector.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const re = new RegExp(`(?:^|[}\\n])\\s*${escaped}\\s*\\{([^}]*)\\}`, 'g');
  const matches = [...css.matchAll(re)].map(m => m[1]);
  return matches.join(';');
}

function makeFakeElement(tagName, id = '') {
  const attrs = new Map();
  const styles = new Map();
  const children = [];
  let _innerHTML = '';
  let _textContent = '';
  let _className = '';
  const el = {
    tagName: tagName.toUpperCase(),
    id,
    dataset: {},
    children,
    style: {
      setProperty(k, v) { styles.set(k, String(v)); },
      getPropertyValue(k) { return styles.get(k) ?? ''; },
      display: '',
      visibility: '',
    },
    _styles: styles,
    classList: {
      add(c) {
        const set = new Set(_className.split(/\s+/).filter(Boolean));
        set.add(c);
        _className = [...set].join(' ');
      },
      contains(c) { return _className.split(/\s+/).includes(c); },
    },
    get className() { return _className; },
    set className(v) { _className = String(v ?? ''); },
    get innerHTML() { return _innerHTML; },
    set innerHTML(v) {
      _innerHTML = String(v ?? '');
      // Track a lightweight firstChild for ticker width measurement.
      const m = _innerHTML.match(/^<span class="cp">([\s\S]*?)<\/span>/);
      if (m) {
        const textLen = m[1].replace(/<[^>]+>/g, '').length;
        el.firstChild = {
          offsetWidth: Math.max(0, textLen * 14),
          getBoundingClientRect() { return { width: Math.max(0, textLen * 14.3) }; },
        };
      } else {
        el.firstChild = null;
      }
    },
    get textContent() { return _textContent; },
    set textContent(v) { _textContent = String(v ?? ''); },
    src: '',
    clientWidth: id === 'tickWin' ? 1700 : 1920,
    offsetWidth: id === 'tickWin' ? 1700 : 1920,
    scrollWidth: 0,
    firstChild: null,
    onanimationend: null,
    getBoundingClientRect() {
      return { width: el.clientWidth, height: id === 'tickWin' ? 76 : 112 };
    },
    appendChild(child) {
      children.push(child);
      child.parentNode = el;
      return child;
    },
    setAttribute(k, v) { attrs.set(k, String(v)); },
    getAttribute(k) { return attrs.get(k) ?? null; },
  };
  return el;
}

async function runHybridApp({ board, insights = null, overnight = null, nowIso }) {
  const code = await fs.readFile(path.join(HYBRID_DIR, 'app.js'), 'utf8');
  const byId = new Map();
  for (const id of ['bugLogo', 'bugRec', 'bugSec', 'dots', 'bugLab', 'bugWhen', 'bugCd', 'prog', 'stage', 'wipe', 'tickWin', 'tickRun', 'credit']) {
    byId.set(id, makeFakeElement('div', id));
  }
  const docEl = makeFakeElement('html');
  const storage = new Map();
  const timers = [];

  const sandbox = {
    URLSearchParams,
    Date,
    Math,
    Intl,
    JSON,
    Number,
    String,
    Array,
    Object,
    RegExp,
    Error,
    Promise,
    isNaN,
    isFinite,
    encodeURIComponent,
    console,
    location: { search: `?now=${encodeURIComponent(nowIso)}` },
    localStorage: {
      getItem: k => (storage.has(k) ? storage.get(k) : null),
      setItem: (k, v) => { storage.set(k, String(v)); },
    },
    setTimeout(fn, ms) { timers.push({ fn, ms }); return timers.length; },
    clearTimeout() {},
    setInterval() { return 1; },
    clearInterval() {},
    fetch: async url => {
      const clean = String(url).split('?')[0];
      let payload = null;
      if (clean.endsWith('/board.json')) payload = board;
      else if (clean.endsWith('/insights.json')) payload = insights;
      else if (clean.endsWith('/overnight-storylines.json')) payload = overnight;
      if (!payload) return { ok: false, status: 404, json: async () => null };
      return { ok: true, status: 200, json: async () => payload };
    },
    document: {
      documentElement: docEl,
      getElementById: id => byId.get(id) || null,
      createElement: tag => makeFakeElement(tag),
      querySelectorAll: () => [],
      fonts: {
        ready: Promise.resolve(),
        addEventListener() {},
      },
    },
  };
  sandbox.window = sandbox;
  sandbox.globalThis = sandbox;

  vm.runInNewContext(code, sandbox, { filename: 'bakeoff/designs/hybrid/app.js' });
  // Flush microtasks for fetch + Promise.all + document.fonts.ready.
  for (let i = 0; i < 8; i++) await new Promise(r => setImmediate(r));

  return {
    window: sandbox,
    byId,
    panels: byId.get('stage').children,
    api: sandbox.__hybridBoard,
  };
}

function syntheticBoard(overrides = {}) {
  const generatedAt = overrides.generated_at ?? '2027-02-14T15:00:00-04:00';
  const opp = { id: 42, name: 'Northshore Pines', abbr: 'NSP', division: 'Coastal South' };
  const longOpp = {
    id: 43,
    name: 'Cedar Valley Regional Metropolitan Icebreakers Hockey Club',
    abbr: 'CVR',
    division: 'Coastal South',
  };
  const recentGame = {
    id: 9101,
    date: '2027-02-13',
    start_iso: '2027-02-13T19:00:00-04:00',
    home: true,
    final: true,
    venue: 'Harbor Civic Arena',
    attendance: 612,
    opp,
    score: { for: 5, against: 3 },
    result: 'W',
    ot_so: null,
    goals: [
      { mine: true, team: 'AMH', period: '1st', time: '06:12', scorer: 'Kieran Holt', assists: ['Devon Park'] },
    ],
    three_stars: [
      { star: 1, name: 'Kieran Holt', team: 'AMH', id: 9001, line: '2G 1A' },
      { star: 2, name: 'Devon Park', team: 'NSP', id: 9002, headshot_url: 'data:image/svg+xml,<svg/>', line: '31 saves' },
      { star: 3, name: 'Toby Mercer', team: 'AMH', id: null, line: '1G 2A' },
    ],
  };

  return {
    generated_at: generatedAt,
    season: '2026-27',
    copyright: 'Official statistics provided by Synthetic Hockey League.\nPowered by SyntheticStats International Broadcasting Services Group Limited Worldwide Distribution Network 2027.',
    team: { id: 1, abbr: 'AMH', name: 'Amherst Ramblers', division: 'Coastal South', logo_url: '' },
    team_stats: {
      record: '18-10-2-1',
      pts: 39,
      pct: 0.629,
      division_rank: 2,
      gf_pg: 3.91,
      ga_pg: 2.84,
      pp_pct: 23.4,
      pk_pct: 83.2,
      league_ranks: { of_teams: 12, gf: 2, ga: 3, pp_pct: 2, pk_pct: 1 },
    },
    standings: {
      divisions: [{
        name: 'Coastal South Regional Conference Division',
        rows: [
          { is_ramblers: false, team_id: 43, team: 'Cedar Valley Regional Metropolitan Icebreakers Hockey Club', abbr: 'CVR', rank: 1, gp: 32, w: 22, l: 8, otl: 1, sol: 1, pts: 46, gf: 130, ga: 82, streak: '3-0-0-0' },
          { is_ramblers: true, team_id: 1, team: 'Amherst Ramblers', abbr: 'AMH', rank: 2, gp: 31, w: 18, l: 10, otl: 2, sol: 1, pts: 39, gf: 121, ga: 88, streak: '2-0-0-0' },
        ],
      }],
    },
    skaters: [
      { id: 9001, name: 'Kieran Holt-Fitzgerald-Montgomery', pos: 'C', number: 17, gp: 31, g: 24, a: 28, pts: 52, last5: [] },
    ],
    goalies: [
      { id: 9009, name: 'Callum Reid', gp: 21, sv_pct: 0.919, gaa: 2.58, w: 14, l: 5, otl: 1, sol: 1 },
    ],
    streaks: { ramblers: [] },
    milestones_near: [],
    league_leaders: { ramblers_ranks: { points: [{ id: 9001, rank: 2 }] }, goalies: { sv_pct: [] } },
    league_scores: [
      {
        start_iso: '2027-02-14T19:00:00-04:00',
        status: 'live',
        period: '2nd',
        clock: '09:42',
        away: { abbr: 'NSP', name: 'Northshore Pines', goals: 2, is_ramblers: false },
        home: { abbr: 'CVR', name: 'Cedar Valley Icebreakers', goals: 3, is_ramblers: false },
      },
      {
        start_iso: '2027-02-14T18:00:00-04:00',
        status: 'live',
        period: '1st',
        clock: '14:00',
        away: { abbr: 'MRW', name: 'Maple Ridge Wolves', goals: null, is_ramblers: false },
        home: { abbr: 'HBF', name: 'Harbor Fog', goals: undefined, is_ramblers: false },
      },
    ],
    recent: [recentGame],
    season_results: [recentGame],
    upcoming: [
      { id: 9201, start_iso: '2027-02-18T19:00:00-04:00', home: true, venue: 'Harbor Civic Arena', opp: longOpp },
    ],
    next_game: {
      id: 9201,
      start_iso: '2027-02-18T19:00:00-04:00',
      home: true,
      venue: 'Harbor Civic Arena',
      opp: longOpp,
      opponent: { record: { overall: '22-8-1-1' } },
      opponent_form: { last5: [] },
      h2h_this_season: [],
      h2h_last_season: [],
    },
    ...overrides,
  };
}

test('3-Stars headshot CSS replaces rigid 170x170 square cutout with circular portrait framing and center 18% focus', async () => {
  const css = await fs.readFile(path.join(HYBRID_DIR, 'style.css'), 'utf8');

  const starPhImg = cssRuleBody(css, '.star .ph img');
  assert.ok(starPhImg, 'expected .star .ph img rule');
  assert.doesNotMatch(starPhImg, /width\s*:\s*170px/, '.star .ph img must not be a rigid 170px square box');
  assert.doesNotMatch(starPhImg, /height\s*:\s*170px/, '.star .ph img must not be a rigid 170px square box');
  assert.match(starPhImg, /object-fit\s*:\s*cover/, '.star .ph img must use object-fit: cover');
  assert.match(starPhImg, /object-position\s*:\s*center\s+18%/, '.star .ph img must frame heads cleanly with object-position: center 18%');
  assert.match(starPhImg, /border-radius\s*:\s*50%/, '.star .ph img must be circularly framed');

  const starAv = cssRuleBody(css, '.star .av');
  assert.ok(starAv, 'expected .star .av circular portrait frame rule');
  assert.match(starAv, /border-radius\s*:\s*50%/, '.star .av must be circular');
  assert.match(starAv, /aspect-ratio\s*:\s*1\s*\/\s*1/, '.star .av must preserve 1:1 aspect ratio');
  assert.match(starAv, /overflow\s*:\s*hidden/, '.star .av must clip headshot cleanly inside circle');

  const starAvVignette = cssRuleBody(css, '.star .av::after');
  assert.ok(starAvVignette, 'expected .star .av::after inner vignette/blend overlay');
  assert.match(starAvVignette, /inset/, '.star .av::after must overlay the portrait frame');

  const starFb = cssRuleBody(css, '.star .av.fallback .av-fb');
  assert.ok(starFb, 'expected .star .av.fallback .av-fb visible fallback rule');

  const starsGrid = cssRuleBody(css, '.stars');
  assert.match(starsGrid, /minmax\(0,\s*1fr\)/, '.stars grid columns must allow shrinking with minmax(0, 1fr)');
  const starCard = cssRuleBody(css, '.star');
  assert.match(starCard, /min-inline-size\s*:\s*0/, '.star card must set min-inline-size: 0');
  const tightPh = cssRuleBody(css, '.tight .star .ph');
  assert.match(tightPh, /height\s*:\s*0/, '.tight .star .ph must collapse cleanly for 21+ goal games');
  assert.match(tightPh, /padding\s*:\s*0/, '.tight .star .ph must zero padding when collapsed');
});

test('bottom ticker and footer CSS prevents vertical/horizontal clipping and selector collisions', async () => {
  const css = await fs.readFile(path.join(HYBRID_DIR, 'style.css'), 'utf8');

  const foot = cssRuleBody(css, '#foot');
  assert.match(foot, /height\s*:\s*112px/, '#foot must keep fixed 112px footer height');
  assert.match(foot, /display\s*:\s*flex/, '#foot must use flex layout for tick + credit rows');
  assert.match(foot, /overflow\s*:\s*hidden/, '#foot must prevent overflow outside 1920x1080');

  const tick = cssRuleBody(css, '.tick');
  assert.match(tick, /min-inline-size\s*:\s*0/, '.tick must set min-inline-size: 0');
  assert.match(tick, /overflow\s*:\s*hidden/, '.tick must clip overflowing tracks cleanly');

  const tickTag = cssRuleBody(css, '.tick-tag');
  assert.match(tickTag, /display\s*:\s*flex/, '.tick-tag must vertically center with flex');
  assert.match(tickTag, /align-items\s*:\s*center/, '.tick-tag must center LATEST vertically');

  const tickWin = cssRuleBody(css, '.tick-win');
  assert.match(tickWin, /min-inline-size\s*:\s*0/, '.tick-win must set min-inline-size: 0 for proper flex shrinking');
  assert.match(tickWin, /overflow\s*:\s*hidden/, '.tick-win must keep overflow: hidden');

  const tickRun = cssRuleBody(css, '.tick-run');
  assert.match(tickRun, /display\s*:\s*flex/, '.tick-run must use flex centering instead of fragile inline-block line-height');
  assert.match(tickRun, /align-items\s*:\s*center/, '.tick-run must vertically center items inside .tick-win');
  assert.doesNotMatch(tickRun, /\/76px/, '.tick-run must not rely on 76px line-height that clips descenders/symbol fallbacks');
  assert.doesNotMatch(tickRun, /translateX\(100vw\)/, '.tick-run should use --w0 fallback rather than 100vw');

  assert.equal(cssRuleBody(css, '.tick-run span'), '', 'broad .tick-run span selector must be replaced by .tick-run .tick-item so .cp is not double-padded');
  const tickCp = cssRuleBody(css, '.tick-run .cp');
  assert.match(tickCp, /padding\s*:\s*0/, '.tick-run .cp must have zero padding so loop seams stay even');
  const tickItem = cssRuleBody(css, '.tick-run .tick-item');
  assert.ok(tickItem, 'expected dedicated .tick-run .tick-item selector');
  const tickSep = cssRuleBody(css, '.tick-run em');
  assert.match(tickSep, /line-height\s*:\s*1/, '.tick-run em separator must constrain line-height to avoid expanding the line box');

  const credit = cssRuleBody(css, '.credit');
  assert.match(credit, /white-space\s*:\s*nowrap/, '.credit must stay single-line');
  assert.match(credit, /overflow\s*:\s*hidden/, '.credit must prevent vertical clipping on long copyright text');
  assert.match(credit, /text-overflow\s*:\s*ellipsis/, '.credit must truncate extra-long copyright strings cleanly');
  assert.match(credit, /min-inline-size\s*:\s*0/, '.credit must set min-inline-size: 0');
});

test('3-Stars markup uses circular portrait wrapper, custom headshot_url, and clean fallback without undefined.jpg', async () => {
  const board = syntheticBoard();
  const { panels, api } = await runHybridApp({ board, nowIso: '2027-02-14T15:00:00-04:00' });

  const lastPanel = panels.find(p => p.dataset.key === 'last');
  assert.ok(lastPanel, 'expected last panel in recap mode');
  const html = lastPanel.innerHTML;

  // Star 1: normal numeric ID uses circular .av wrapper + onerror fallback + monogram
  assert.match(html, /<div class="ph"><div class="av"><img src="https:\/\/assets\.leaguestat\.com\/mhl\/240x240\/9001\.jpg"/);
  assert.match(html, /classList\.add\('fallback'\)/, 'img onerror must activate circular fallback class');
  assert.match(html, /<span class="av-fb" aria-hidden="true">KH<\/span>/);

  // Star 2: explicit headshot_url is respected
  assert.match(html, /src="data:image\/svg\+xml,&lt;svg\/&gt;"/);
  assert.match(html, /<span class="av-fb" aria-hidden="true">DP<\/span>/);

  // Star 3: missing id produces immediate .av.fallback with monogram and NO broken undefined/null image URL
  assert.doesNotMatch(html, /undefined\.jpg|null\.jpg/, 'missing star id must never emit undefined.jpg or null.jpg');
  assert.match(html, /<div class="ph"><div class="av fallback"><span class="av-fb" aria-hidden="true">TM<\/span><\/div><\/div>/);

  // Unit tests for exported helper functions
  assert.ok(api, 'expected window.__hybridBoard test hooks');
  assert.equal(api.starMonogram({ name: 'Kieran Holt' }), 'KH');
  assert.equal(api.starMonogram({ name: '  Devon   Van Der Park ' }), 'DP');
  assert.equal(api.starMonogram({ name: 'Solo' }), 'SO');
  assert.equal(api.starMonogram({ name: '', team: 'AMH' }), 'AMH');
  assert.equal(api.starMonogram({}), '★');
  assert.equal(api.starHeadshotUrl({ id: null }), '');
  assert.equal(api.starHeadshotUrl({ id: '', headshot_url: '' }), '');
  assert.equal(api.starHeadshotUrl({ id: 9001 }), 'https://assets.leaguestat.com/mhl/240x240/9001.jpg');
  assert.equal(api.starHeadshotUrl({ id: 9001, headshot_url: 'https://cdn.example.test/p.jpg' }), 'https://cdn.example.test/p.jpg');
});

test('ticker formatting sanitizes newlines, bounds long synthetic items, omits incomplete scores, and works across all 4 board modes', async () => {
  const longHeadline = 'Synthetic breaking league headline '.repeat(8) + 'with trailing detail that must truncate cleanly';
  const insights = {
    generated_at: '2027-02-14T15:00:00-04:00',
    source_generated_at: '2027-02-14T15:00:00-04:00',
    items: [
      { id: 'syn-long', kind: 'headline\nextra', priority: 1, headline: `Line one\nLine two ${longHeadline}`, valid_until: null },
    ],
  };

  const modes = [
    {
      name: 'recap',
      nowIso: '2027-02-14T15:00:00-04:00',
      board: syntheticBoard(),
    },
    {
      name: 'home',
      nowIso: '2027-02-18T15:00:00-04:00',
      board: syntheticBoard({ generated_at: '2027-02-18T15:00:00-04:00' }),
    },
    {
      name: 'away',
      nowIso: '2027-02-18T15:00:00-04:00',
      board: syntheticBoard({
        generated_at: '2027-02-18T15:00:00-04:00',
        upcoming: [
          { id: 9202, start_iso: '2027-02-18T19:00:00-04:00', home: false, venue: 'Cedar Valley Ice Arena', opp: { id: 43, name: 'Cedar Valley Regional Metropolitan Icebreakers Hockey Club', abbr: 'CVR', division: 'Coastal South' } },
        ],
      }),
    },
    {
      name: 'off',
      nowIso: '2027-02-16T15:00:00-04:00',
      board: syntheticBoard({ generated_at: '2027-02-16T15:00:00-04:00' }),
    },
  ];

  for (const m of modes) {
    const ins = { ...insights, generated_at: m.board.generated_at, source_generated_at: m.board.generated_at };
    const { byId, api } = await runHybridApp({ board: m.board, insights: ins, nowIso: m.nowIso });
    const run = byId.get('tickRun');
    const credit = byId.get('credit');

    assert.ok(run.innerHTML.includes('<span class="tick-item">'), `${m.name}: expected .tick-item spans inside #tickRun`);
    assert.doesNotMatch(run.innerHTML, /\bundefined\b|\bnull\b|\bNaN\b/, `${m.name}: ticker must not render undefined/null/NaN`);
    assert.doesNotMatch(run.innerHTML, /\r|\n/, `${m.name}: ticker HTML must not contain raw line breaks`);
    assert.doesNotMatch(credit.textContent, /\r|\n/, `${m.name}: footer credit must collapse line breaks`);

    const d0 = parseFloat(run.style.getPropertyValue('--d0'));
    const d1 = parseFloat(run.style.getPropertyValue('--d1'));
    const tw = parseFloat(run.style.getPropertyValue('--tw'));
    const w0 = parseFloat(run.style.getPropertyValue('--w0'));
    assert.ok(d0 >= 1 && Number.isFinite(d0), `${m.name}: invalid --d0 (${d0})`);
    assert.ok(d1 >= 1 && Number.isFinite(d1), `${m.name}: invalid --d1 (${d1})`);
    assert.ok(tw > 0 && w0 === 1700, `${m.name}: expected valid --tw (${tw}) and --w0 (${w0})`);

    const items = api.tickerItems();
    assert.ok(items.length >= 3, `${m.name}: expected ticker items`);
    for (const [tag, body] of items) {
      assert.ok(tag.length <= 29, `${m.name}: tag too long: ${tag}`);
      assert.ok(body.length <= 195, `${m.name}: ticker body unbounded (${body.length} chars): ${body}`);
    }
    const nextItem = items.find(([tag]) => tag === 'NEXT');
    if (nextItem) {
      assert.match(nextItem[1], /7:00 PM$/, `${m.name}: NEXT ticker item must keep date/time after truncating long opponent name`);
    }
    const stItem = items.find(([tag]) => tag === 'STANDINGS');
    assert.ok(stItem, `${m.name}: expected STANDINGS ticker item`);
    assert.match(stItem[1], /with 46 points$/, `${m.name}: STANDINGS ticker item must preserve points after truncating long team/division`);
  }
});

test('buildTicker handles empty ticker feed cleanly without 0s infinite loop', async () => {
  const emptyBoard = {
    generated_at: '2020-01-01T00:00:00Z', // stale so factItems() is empty
    team: { id: 1, abbr: 'AMH', name: 'Amherst Ramblers', division: 'Coastal South' },
    team_stats: {},
    standings: { divisions: [] },
    skaters: [],
    goalies: [],
    recent: [],
    season_results: [],
    upcoming: [],
    league_scores: [],
  };
  const { byId } = await runHybridApp({ board: emptyBoard, nowIso: '2027-02-14T15:00:00-04:00' });
  const run = byId.get('tickRun');
  assert.equal(run.innerHTML, '', 'empty ticker must clear #tickRun instead of repeating empty copies');
  assert.equal(run.className, 'tick-run', 'empty ticker must not start .in or .loop animation');
});
