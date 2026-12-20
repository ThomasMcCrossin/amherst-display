import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createHash } from 'node:crypto';
import * as fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { official } from '../bakeoff/attendance/data.mjs';
import { frameHtml, renderFrame } from '../bakeoff/attendance/frame.mjs';
import { fixture } from '../bakeoff/attendance/preview.mjs';
import { update } from '../bakeoff/attendance/update.mjs';
import { assertAllowedVisionModel, ATTENDANCE_REVIEW_POLICY, parseVerdictJson, reviewArgs, verifyReview } from '../bakeoff/attendance/review.mjs';
import { pngHashes, registerVisionWire } from '../bakeoff/attendance/vision-wire.mjs';
import { reconcileAttendance, runAttendance } from '../bakeoff/overnight/run.mjs';
import { launchLocalBrowser } from '../scripts/browser.mjs';

const row = (id, attendance, extra = {}) => ({ game_id: id, season_id: '46', home_team: '1', visiting_team: '8', final: '1',
  home_goal_count: '0', visiting_goal_count: '2', date_played: '2026-11-' + id, visiting_team_code: 'TRU', visiting_team_city: 'Truro', attendance, ...extra });
const rows = [row('25', 0), row('22', '500', {home_goal_count:'6', visiting_goal_count:'5', shootout:'1'}), row('21', '600', {home_goal_count:'4', visiting_goal_count:'5', overtime:'1'}), row('23', '700'), row('24', '700'), row('26', 900, {home_team:'8'}), row('27', '', {final:'0'})];
const schedule = async () => ({ rows });
const sheet = async id => ({ details: { id, final: '1', seasonId: '46', GameDateISO8601: `2026-11-${id}T19:00:00-04:00`, attendance: rows.find(r => r.game_id === id)?.attendance }, homeTeam: { info: { id: 1 }, stats: { goals: Number(rows.find(r => r.game_id === id).home_goal_count), goalCount: 5 } }, visitingTeam: { info: { id: 8 }, stats: { goals: Number(rows.find(r => r.game_id === id).visiting_goal_count) } } });

test('only final home games in local-date order; zero stays unknown, a tied high credits the first game', async () => {
  const d = await official('25', schedule, sheet);
  assert.deepEqual(d.games.map(g => [g.id, g.attendance]), [['21',600],['22',500],['23',700],['24',700],['25',null]]);
  assert.deepEqual(d.games.map(g => [g.homeGoals, g.awayGoals, g.outcome]), [[4,5,'L'],[6,5,'W'],[0,2,'L'],[0,2,'L'],[0,2,'L']]);
  assert.deepEqual([d.average, d.reported, d.high.id, d.latest.id, d.latest.attendance, d.rolling], [625,4,'23','25',null,[null,null,600,633,null]]);
  assert.equal(await official('26', schedule, sheet), null); assert.equal(await official('27', schedule, sheet), null);
  await assert.rejects(official('28', schedule, sheet), /Unknown game/);
  const conflict = async id => { const b = await sheet(id); b.details.attendance = 123; return b; };
  await assert.rejects(official('25', schedule, conflict), /Conflicting attendance/);
  for (const goals of [null, '', 'F', -1, 5, 6]) {
    await assert.rejects(official('25', schedule, async id => { const b = await sheet(id); b.homeTeam.stats.goals = goals; return b; }), /final score/);
  }
});

test('review cannot accept a substituted image, model, tier, effort, disallowed or retired provider, or a PASS with defects', () => {
  const games = [{homeGoals:4, awayGoals:1, outcome:'W', attendance:600}, {homeGoals:1, awayGoals:2, outcome:'L', attendance:500}, {homeGoals:3, awayGoals:2, outcome:'W', attendance:null}];
  const raw = JSON.stringify({ verdict: 'PASS', markers:['green W','red L',null], observations: ['The gold line starts at game three.', 'Oct 17 is the highlighted highest bar.'], defects: [] });
  const req = { event: 'request', provider: ATTENDANCE_REVIEW_POLICY.provider, model: ATTENDANCE_REVIEW_POLICY.model, effort: 'high', service_tier: null, tool_count: 0, images: ['exact'] };
  const res = { event: 'completed', provider: req.provider, model: req.model, service_tier: null, id: 'response' };
  assert.equal(verifyReview(raw, [req,res], 'exact', games).verdict, 'PASS');
  assert.equal(verifyReview(raw, [{...req,service_tier:'default'}, {...res,service_tier:'default'}], 'exact', games).verdict, 'PASS');
  assert.deepEqual(parseVerdictJson('```json\n' + raw + '\n```'), JSON.parse(raw));
  // Auto-retried valid requests normalize to the 2-element [req, res] wire expected by preview.mjs.
  const retried = verifyReview(raw, [req, req, res], 'exact', games);
  assert.equal(retried.wire.length, 2);
  assert.equal(retried.wire_attempts, 2);
  // A mismatched provider on an earlier retried attempt still fails closed.
  assert.throws(() => verifyReview(raw, [{ ...req, provider: 'ollama-cloud' }, req, res], 'exact', games), /Unverified model\/effort\/tier/);
  const args = reviewArgs('/tmp/run', 'check frame', '/tmp/vision-wire.mjs');
  assert.equal(args[args.indexOf('--provider') + 1], ATTENDANCE_REVIEW_POLICY.provider);
  assert.equal(args[args.indexOf('--model') + 1], ATTENDANCE_REVIEW_POLICY.model);
  assert.equal(args[args.indexOf('--thinking') + 1], 'high');
  assert.ok(!/^xai$/i.test(ATTENDANCE_REVIEW_POLICY.provider));
  assert.ok(!/grok/i.test(ATTENDANCE_REVIEW_POLICY.model));
  assert.ok(args.includes('--no-tools'));
  assert.ok(args.includes('@/tmp/run/frame.png'));
  assert.ok(!/openai|codex|gpt-|kimi|grok|xai|ultrafast/i.test(args.join(' ')));
  for (const markers of [[], ['red W','red L',null], ['green W','green W',null], ['green W','red L','green W']]) {
    assert.throws(() => verifyReview(JSON.stringify({...JSON.parse(raw),markers}),[req,res],'exact',games), /Observed markers/);
  }
  assert.throws(() => verifyReview(raw,[req,res],'exact',[{...games[0],outcome:'L'},...games.slice(1)]), /Dataset outcome/);
  for (const delta of [{ effort:'low' }, { service_tier:'ultrafast' }, { tool_count: 1 }, { tool_count: undefined }, { provider: null }, { provider: 'openai-codex' }, { provider: 'ollama-cloud' }, { images:[] }, {images:['other']}]) {
    assert.throws(() => verifyReview(raw,[{...req,...delta},res],'exact', games));
  }
  for (const delta of [{model:'other'}, {provider: null}, {provider: 'ollama-cloud'}, {service_tier:'ultrafast'}]) {
    assert.throws(() => verifyReview(raw,[req,{...res,...delta}],'exact', games));
  }
  assert.doesNotThrow(() => assertAllowedVisionModel({ provider: 'opencode-go', model: 'gemini-4-argon', effort: 'high', service_tier: null }));
  for (const bad of [
    { provider: 'openai-codex', model: 'gpt-6.2-astra', effort: 'xhigh', service_tier: 'default' },
    { provider: 'ollama-cloud', model: 'kimi-k3', effort: 'high', service_tier: 'default' },
    { provider: 'deepseek', model: 'deepseek-v4.1-flash', effort: 'high', service_tier: 'default' },
    { provider: 'anthropic', model: 'claude-opus-5-5', effort: 'high', service_tier: 'default' },
    { provider: 'xai', model: 'grok-4.7', effort: 'high', service_tier: 'default' },
    { provider: 'ollama-cloud', model: 'grok-4.7', effort: 'high', service_tier: 'default' },
    { provider: 'opencode-go', model: 'gemini-4-argon', effort: 'low', service_tier: null },
    { provider: 'opencode-go', model: 'gemini-4-argon', effort: 'high', service_tier: 'ultrafast' },
  ]) {
    assert.throws(() => assertAllowedVisionModel(bad), /Disallowed|standard\/default/);
  }
  assert.throws(() => verifyReview(raw.replace('"defects":[]','"defects":["clipped date"]'),[req,res],'exact', games), /Incomplete visual verdict/);
});

test('vision-wire hashes PNG bytes across input_image and image_url and records runtime provider', () => {
  const bytes = Buffer.from('fake-png-bytes');
  const expected = createHash('sha256').update(bytes).digest('hex');
  const dataUrl = `data:image/png;base64,${bytes.toString('base64')}`;
  assert.deepEqual(pngHashes({ input: [{ content: [{ type: 'input_image', image_url: dataUrl }] }] }), [expected]);
  assert.deepEqual(pngHashes({ messages: [{ content: [{ type: 'image_url', image_url: { url: dataUrl } }] }] }), [expected]);
  assert.deepEqual(pngHashes({ contents: [{ parts: [{ inlineData: { mimeType: 'image/png', data: bytes.toString('base64') } }] }] }), [expected]);
  const handlers = new Map();
  const rows = [];
  registerVisionWire({ on: (name, fn) => handlers.set(name, fn) }, { log: row => rows.push(row), requestDefaultTier: false });
  const mutated = handlers.get('before_provider_request')({
    payload: { model: 'gemini-4-argon', reasoning: { effort: 'high' }, input: [{ content: [{ type: 'input_image', image_url: dataUrl }] }] },
  }, { model: { provider: 'opencode-go' } });
  assert.equal(mutated.service_tier, undefined);
  handlers.get('provider_stream_event')({ provider: 'opencode-go', data: null }, { model: { provider: 'opencode-go' } });
  handlers.get('provider_stream_event')({
    provider: 'opencode-go',
    data: { id: 'chatcmpl-9', model: 'gemini-4-argon', choices: [{ finish_reason: 'stop' }],
      usage: { prompt_tokens: 100, completion_tokens: 50, completion_tokens_details: { reasoning_tokens: 40 } } },
  }, { model: { provider: 'opencode-go' } });
  handlers.get('agent_end')({});
  assert.deepEqual(rows, [
    { event: 'request', provider: 'opencode-go', model: 'gemini-4-argon', effort: 'high', service_tier: null, tool_count: 0, images: [expected] },
    { event: 'completed', provider: 'opencode-go', id: 'chatcmpl-9', model: 'gemini-4-argon', service_tier: null, finish_reason: 'stop', input_tokens: 100, output_tokens: 50, reasoning_tokens: 40 },
  ]);
});

test('vision-wire accepts Gemini contents, thinkingLevel and candidate completions', () => {
  const bytes = Buffer.from('gemini-png-bytes');
  const expected = createHash('sha256').update(bytes).digest('hex');
  const handlers = new Map();
  const rows = [];
  registerVisionWire({ on: (name, fn) => handlers.set(name, fn) }, { log: row => rows.push(row), requestDefaultTier: false });
  const mutated = handlers.get('before_provider_request')({
    payload: {
      model: 'gemini-4-argon',
      contents: [{ role: 'user', parts: [{ text: 'check' }, { inlineData: { mimeType: 'image/png', data: bytes.toString('base64') } }] }],
      config: { thinkingConfig: { thinkingLevel: 'HIGH' } },
    },
  }, { model: { provider: 'opencode-go', id: 'gemini-4-argon' } });
  assert.equal(mutated.service_tier, undefined);
  handlers.get('provider_stream_event')({ provider: 'opencode-go', data: {
    candidates: [{ content: { role: 'model', parts: [{ text: 'partial' }] } }],
    modelVersion: 'gemini-4-argon', responseId: 'resp-gemini',
  } }, { model: { provider: 'opencode-go' } });
  handlers.get('provider_stream_event')({ provider: 'opencode-go', data: {
    candidates: [{ finishReason: 'STOP' }], modelVersion: 'gemini-4-argon', responseId: 'resp-gemini',
    usageMetadata: { promptTokenCount: 100, candidatesTokenCount: 50, thoughtsTokenCount: 40 },
  } }, { model: { provider: 'opencode-go' } });
  handlers.get('agent_end')({});
  assert.deepEqual(rows, [
    { event: 'request', provider: 'opencode-go', model: 'gemini-4-argon', effort: 'high', service_tier: null, tool_count: 0, images: [expected] },
    { event: 'completed', provider: 'opencode-go', id: 'resp-gemini', model: 'gemini-4-argon', service_tier: null, finish_reason: 'stop', input_tokens: 100, output_tokens: 50, reasoning_tokens: 40 },
  ]);
});

async function sandbox(t) { const dir = await fs.mkdtemp(path.join(os.tmpdir(),'attendance-test-')); t.after(() => fs.rm(dir,{recursive:true,force:true})); return dir; }
test('retry of identical frame costs no review; failed correction leaves both accepted files and pointer alone', async t => {
  const state = await sandbox(t); let count = 0, data = fixture(8);
  const actions = { build: async () => data, render: async (d, file) => fs.writeFile(file, JSON.stringify(d)), inspect: () => {
    count++; return count === 2 ? { verdict:'FAIL', defects:['Dec 5 label overlaps Dec 7'] } : { verdict:'PASS', defects:[] };
  } };
  assert.match(await update(state,'21',actions), /^accepted /);
  const link = path.join(state,'current'), before = await fs.readlink(link), frame = await fs.readFile(path.join(link,'frame.png'));
  assert.equal(await update(state,'21',actions), 'unchanged'); assert.equal(count,1);
  data = fixture(14); await assert.rejects(update(state,'21',actions), /Dec 5 label overlaps/);
  assert.equal(await fs.readlink(link), before);
  assert.deepEqual(await fs.readFile(path.join(link,'frame.png')), frame);
  assert.equal(JSON.parse(await fs.readFile(path.join(link,'data.json'))).games.length, 8);
  const logs = await Promise.all((await fs.readdir(path.join(state,'runs'))).map(async n => JSON.parse(await fs.readFile(path.join(state,'runs',n,'receipt.json')))));
  assert.deepEqual(logs.filter(r => r.verdict === 'FAIL').map(r => r.review.defects), [['Dec 5 label overlaps Dec 7']]);
  assert.match(await update(state,'21',actions), /^accepted /); assert.equal(count,3);
  assert.equal(JSON.parse(await fs.readFile(path.join(link,'data.json'))).games.length, 14);
});

test('published attendance JSON keeps unreported crowds as explicit nulls', async t => {
  const state = await sandbox(t);
  const actions = {
    build: () => official('25', schedule, sheet),
    render: async (_data, file) => fs.writeFile(file, 'frame fixture'),
    inspect: () => ({ verdict: 'PASS', defects: [] }),
  };
  assert.match(await update(state, '25', actions), /^accepted /);
  const data = JSON.parse(await fs.readFile(path.join(state, 'current', 'data.json')));
  assert.deepEqual(data.games.map(game => [game.id, game.attendance]),
    [['21', 600], ['22', 500], ['23', 700], ['24', 700], ['25', null]],
    'Serialize attendance as a reported positive count or explicit null, including upstream zero');
  assert.equal(data.latest.attendance, null, 'Keep the latest unreported crowd null in the published summary');
});

test('overnight retries an unexpectedly ineligible home final, skips idle successes, and honors an explicit correction replay', async t => {
  const state = await sandbox(t), events = path.join(state, 'home-finals');
  await fs.mkdir(events); await fs.writeFile(path.join(events, '21.json'), '{}');
  const previous = process.env.BOARD_ATTENDANCE_HOOK;
  t.after(() => { if (previous === undefined) delete process.env.BOARD_ATTENDANCE_HOOK; else process.env.BOARD_ATTENDANCE_HOOK = previous; });
  process.env.BOARD_ATTENDANCE_HOOK = '1';
  const results = ['ineligible', 'accepted first', 'accepted corrected'];
  const call = replay => runAttendance(state, 21, Date.now(), replay, () => ({ status: 0, stdout: results.shift() }));
  const receipt = async () => JSON.parse(await fs.readFile(path.join(events, '21-attendance.json')));
  await fs.writeFile(path.join(events, '21-attendance.json'), JSON.stringify({ status: 'ok', output: 'ineligible\n' }));
  call(false); assert.equal((await receipt()).status, 'ineligible');
  call(false); assert.equal((await receipt()).output, 'accepted first');
  call(false); assert.deepEqual(results, ['accepted corrected']);
  await fs.writeFile(path.join(events, '21-attendance.json'), 'truncated');
  call(true); assert.equal((await receipt()).output, 'accepted corrected');
});

const attendanceNow = Date.parse('2026-12-01T02:30:00Z');
const homeFinal = (id, attendance, date) => ({ id, final: true, home: true, attendance, start_iso: `${date}T19:00:00-04:00` });
function attendanceBoard(games) { return { generated_at: '2026-12-01T02:29:00.000Z', season_results: games, recent: games }; }

async function attendanceSandbox(t) {
  const root = await sandbox(t);
  const state = path.join(root, 'overnight'), graph = path.join(root, 'graph');
  const previous = { graph: process.env.ATTENDANCE_GRAPH_STATE, hook: process.env.BOARD_ATTENDANCE_HOOK };
  t.after(() => {
    if (previous.graph === undefined) delete process.env.ATTENDANCE_GRAPH_STATE;
    else process.env.ATTENDANCE_GRAPH_STATE = previous.graph;
    if (previous.hook === undefined) delete process.env.BOARD_ATTENDANCE_HOOK;
    else process.env.BOARD_ATTENDANCE_HOOK = previous.hook;
  });
  process.env.ATTENDANCE_GRAPH_STATE = graph;
  process.env.BOARD_ATTENDANCE_HOOK = '1';
  await fs.mkdir(path.join(graph, 'current'), { recursive: true });
  const accept = async games => fs.writeFile(path.join(graph, 'current', 'data.json'),
    JSON.stringify({ season: '2026-27', games }));
  return { state, graph, accept };
}

test('the first home final with no announced crowd still publishes a gap once', async t => {
  const { state, accept } = await attendanceSandbox(t);
  const board = attendanceBoard([homeFinal(21, 0, '2026-11-30')]);
  let calls = 0;
  const invoke = () => { calls++; return { status: 0, stdout: 'accepted runs/21' }; };
  assert.equal(runAttendance(state, 21, attendanceNow, false, invoke, board), 'ok');
  await accept([{ id: '21', attendance: null }]);
  assert.equal(runAttendance(state, 21, attendanceNow + 60000, false, invoke, board), 'settled');
  assert.equal(calls, 1);
});

test('a crowd HockeyTech posts after the accepted frame re-runs the graph once, then costs nothing', async t => {
  const { state, accept } = await attendanceSandbox(t);
  const events = path.join(state, 'home-finals'), status = path.join(events, '21-attendance.json');
  await fs.mkdir(events, { recursive: true });
  await fs.writeFile(path.join(events, '21.json'), '{}');
  // The 01:30 tick accepted the graph with an unknown bar and an ok receipt.
  await accept([{ id: '21', attendance: null }]);
  await fs.writeFile(status, JSON.stringify({ status: 'ok', output: 'accepted runs/21-old' }));
  let calls = 0;
  const invoke = () => { calls++; return { status: 0, stdout: 'accepted runs/21-new' }; };
  // HockeyTech still has no crowd: the settled receipt is not re-run.
  assert.equal(runAttendance(state, 21, attendanceNow, false, invoke, attendanceBoard([homeFinal(21, 0, '2026-11-30')])), 'settled');
  assert.equal(calls, 0);
  // HockeyTech now reports 742 while the accepted frame still has a null bar: run the hook.
  const late = attendanceBoard([homeFinal(21, 742, '2026-11-30')]);
  assert.equal(runAttendance(state, 21, attendanceNow, false, invoke, late), 'ok');
  assert.equal(calls, 1);
  // The hook published 742. Every later tick is a zero-agent no-op.
  await accept([{ id: '21', attendance: 742 }]);
  assert.equal(runAttendance(state, 21, attendanceNow + 60000, false, invoke, late), 'settled');
  assert.equal(runAttendance(state, 21, attendanceNow + 120000, false, invoke, late), 'settled');
  assert.equal(calls, 1);
});

test('reconciles the older home final, backfills its event, and leaves road finals alone', async t => {
  const { state, accept } = await attendanceSandbox(t);
  const events = path.join(state, 'home-finals');
  await fs.mkdir(events, { recursive: true });
  const newest = homeFinal(22, 900, '2026-11-30'), older = homeFinal(21, 742, '2026-11-29');
  const board = attendanceBoard([newest, older]);
  await accept([{ id: '21', attendance: null }, { id: '22', attendance: 900 }]);
  const seen = [];
  const invoke = id => { seen.push(id); return { status: 0, stdout: 'accepted runs/' + id }; };
  // The newest final is already accepted; no event file exists for either home final yet.
  assert.deepEqual(reconcileAttendance(state, board, attendanceNow, false, invoke),
    { status: 'ran', results: [{ game_id: 21, status: 'ok' }] });
  assert.deepEqual(seen, [21]);
  assert.deepEqual((await fs.readdir(events)).sort(), ['21-attendance.json', '21.json', '22.json']);
  assert.equal(JSON.parse(await fs.readFile(path.join(events, '21.json'))).backfilled, true);
  // Once the rebuilt graph carries the older crowd, nothing runs again.
  await accept([{ id: '21', attendance: 742 }, { id: '22', attendance: 900 }]);
  assert.deepEqual(reconcileAttendance(state, board, attendanceNow + 60000, false, invoke),
    { status: 'settled', results: [] });
  assert.deepEqual(seen, [21]);
  // A road final never gets an event or a hook, even when its crowd is late.
  const road = { ...homeFinal(23, 615, '2026-11-28'), home: false };
  assert.deepEqual(reconcileAttendance(state, attendanceBoard([road]), attendanceNow, false, invoke),
    { status: 'no-home-final', results: [] });
  assert.equal(runAttendance(state, 23, attendanceNow, false, invoke, attendanceBoard([road])), 'not-home');
  assert.deepEqual(seen, [21]);
  await assert.rejects(fs.stat(path.join(events, '23.json')), { code: 'ENOENT' });
});

test('a permanently ineligible newest row settles and never starves an older late crowd', async t => {
  const { state, accept } = await attendanceSandbox(t);
  // Both accepted bars are unknown while HockeyTech now reports a crowd for both finals.
  await accept([{ id: '22', attendance: null }, { id: '21', attendance: null }]);
  const board = attendanceBoard([homeFinal(22, 900, '2026-11-30'), homeFinal(21, 742, '2026-11-29')]);
  const seen = [], results = { 22: 'ineligible', 21: 'accepted runs/21' };
  const invoke = id => { seen.push(id); return { status: 0, stdout: results[id] }; };
  // The newest row cannot build a frame, but the older positive crowd still gets its turn.
  assert.deepEqual(reconcileAttendance(state, board, attendanceNow, false, invoke),
    { status: 'ran', results: [{ game_id: 22, status: 'ineligible' }, { game_id: 21, status: 'ok' }] });
  assert.deepEqual(seen, [22, 21]);
  // The same official crowd was already refused: an unchanged tick buys no second review,
  // and the accepted older crowd settles without the hook.
  await accept([{ id: '22', attendance: null }, { id: '21', attendance: 742 }]);
  assert.deepEqual(reconcileAttendance(state, board, attendanceNow + 60000, false, invoke),
    { status: 'settled', results: [] });
  assert.deepEqual(seen, [22, 21]);
  // A corrected official count is a change, so the newest row is attempted again.
  results[22] = 'accepted runs/22';
  const corrected = attendanceBoard([homeFinal(22, 901, '2026-11-30'), homeFinal(21, 742, '2026-11-29')]);
  assert.equal(runAttendance(state, 22, attendanceNow + 120000, false, invoke, corrected), 'ok');
  assert.deepEqual(seen, [22, 21, 22]);
  assert.equal(JSON.parse(await fs.readFile(path.join(state, 'home-finals', '22-attendance.json'))).reported, 901);
});

test('a truncated hook receipt costs nothing unchanged and is repaired once the crowd appears', async t => {
  const { state, accept } = await attendanceSandbox(t);
  const events = path.join(state, 'home-finals');
  await fs.mkdir(events, { recursive: true });
  await fs.writeFile(path.join(events, '21.json'), '{}');
  await fs.writeFile(path.join(events, '21-attendance.json'), '{"status":"ok","out');
  await accept([{ id: '21', attendance: null }]);
  let calls = 0;
  const invoke = () => { calls++; return { status: 0, stdout: 'unchanged' }; };
  // No new official crowd: a truncated receipt wedges nothing and buys no review.
  assert.equal(runAttendance(state, 21, attendanceNow, false, invoke, attendanceBoard([homeFinal(21, 0, '2026-11-30')])), 'settled');
  assert.equal(calls, 0);
  // HockeyTech now reports the crowd: the unreadable receipt cannot suppress the repair.
  assert.equal(runAttendance(state, 21, attendanceNow + 60000, false, invoke,
    attendanceBoard([homeFinal(21, 742, '2026-11-30')])), 'ok');
  assert.equal(calls, 1);
  assert.equal(JSON.parse(await fs.readFile(path.join(events, '21-attendance.json'))).status, 'ok');
});

test('actual Chrome output labels every home game in bounds from 1 through a full 28-game season', async t => {
  const dir = await sandbox(t);
  for (const n of [1,8,11,13,14,18,22,26,28,36]) {
    const data = fixture(n), html = await frameHtml(data), out = path.join(dir,n+'.png');
    assert.equal((html.match(/<rect class="(?:peak|bar)"/g) || []).length, n - (n >= 13 ? 1 : 0));
    const markers = [...html.matchAll(/class="result (win|loss)" text-anchor="middle">([WL])/g)].map(m => m.slice(1));
    assert.deepEqual(markers, data.games.filter(g => g.attendance !== null).map(g => g.homeGoals > g.awayGoals ? ['win','W'] : ['loss','L']));
    assert.equal((html.match(/class="tick"/g) || []).length, n);
    assert.equal((html.match(/class="axis opp"/g) || []).length, n);
    await renderFrame(data,out); const png = await fs.readFile(out);
    assert.deepEqual([png.toString('ascii',1,4), png.readUInt32BE(16), png.readUInt32BE(20)], ['PNG',1920,1080]);
  }
});

test('13, 18 and 26 home games keep every date and opponent label visible with non-overlapping DOM bounds', async t => {
  const browser = await launchLocalBrowser({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 1920, height: 1080 }, deviceScaleFactor: 1 });
    for (const n of [13,18,26]) {
      const data = fixture(n);
      await page.setContent(await frameHtml(data));
      await page.evaluate(() => document.fonts.ready);
      const labels = await page.locator('svg text.tick, svg text.axis.opp').evaluateAll(nodes => nodes.map(node => {
        const box = node.getBoundingClientRect();
        return { text: node.textContent, cls: node.getAttribute('class'),
          left: box.left, right: box.right, top: box.top, bottom: box.bottom, width: box.width, height: box.height };
      }));
      assert.equal(labels.length, n * 2, `${n} games must label every bar with date and opponent`);
      const expected = data.games.flatMap(g => [
        [new Intl.DateTimeFormat('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' })
          .format(new Date(g.date + 'T12:00:00Z')), 'tick'],
        [g.opponent, 'axis opp'],
      ]);
      labels.forEach((label, i) => {
        assert.equal(label.cls, expected[i][1], `${n}: label class/order`);
        assert.equal(label.text, expected[i][0], `${n}: label text/order`);
        assert.ok(label.width > 0 && label.height > 0 && label.left >= 0 && label.top >= 0 &&
          label.right <= 1920 && label.bottom <= 1080, `${n}: label "${label.text}" must be rendered in bounds`);
      });
      for (let i = 0; i < labels.length; i++) {
        for (let j = i + 1; j < labels.length; j++) {
          const a = labels[i], b = labels[j];
          assert.ok(!(a.left < b.right && a.right > b.left && a.top < b.bottom && a.bottom > b.top),
            `${n}: labels "${a.text}" and "${b.text}" overlap`);
        }
      }
    }
  } finally { await browser.close(); }
});

test('an explicit replay re-runs only the named final and leaves accepted peers settled', async t => {
  const { state, accept } = await attendanceSandbox(t);
  const board = attendanceBoard([homeFinal(22, 900, '2026-11-30'), homeFinal(21, 742, '2026-11-29')]);
  // Both crowds are already accepted into the graph's live dataset.
  await accept([{ id: '22', attendance: 900 }, { id: '21', attendance: 742 }]);
  const seen = [];
  const invoke = id => { seen.push(id); return { status: 0, stdout: 'accepted runs/' + id }; };
  assert.deepEqual(reconcileAttendance(state, board, attendanceNow, 22, invoke),
    { status: 'ran', results: [{ game_id: 22, status: 'ok' }] });
  assert.deepEqual(seen, [22]);
  // Without a named replay, both accepted rows settle and buy nothing.
  assert.deepEqual(reconcileAttendance(state, board, attendanceNow + 60000, null, invoke),
    { status: 'settled', results: [] });
  assert.deepEqual(seen, [22]);
});
