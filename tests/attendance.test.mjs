import assert from 'node:assert/strict';
import { test } from 'node:test';
import * as fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { official } from '../bakeoff/attendance/data.mjs';
import { frameHtml, renderFrame } from '../bakeoff/attendance/frame.mjs';
import { fixture } from '../bakeoff/attendance/preview.mjs';
import { update } from '../bakeoff/attendance/update.mjs';
import { verifyReview } from '../bakeoff/attendance/review.mjs';
import { runAttendance } from '../bakeoff/overnight/run.mjs';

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

test('review cannot accept a substituted image, model, tier, effort, or a PASS with defects', () => {
  const games = [{homeGoals:4, awayGoals:1, outcome:'W', attendance:600}, {homeGoals:1, awayGoals:2, outcome:'L', attendance:500}, {homeGoals:3, awayGoals:2, outcome:'W', attendance:null}];
  const raw = JSON.stringify({ verdict: 'PASS', markers:['green W','red L',null], observations: ['The gold line starts at game three.', 'Oct 17 is the highlighted highest bar.'], defects: [] });
  const req = { event: 'request', model: 'gpt-6.2-astra', effort: 'xhigh', service_tier: 'default', images: ['exact'] };
  const res = { event: 'completed', model: req.model, service_tier: 'default', id: 'response' };
  assert.equal(verifyReview(raw, [req,res], 'exact', games).verdict, 'PASS');
  for (const markers of [[], ['red W','red L',null], ['green W','green W',null], ['green W','red L','green W']]) {
    assert.throws(() => verifyReview(JSON.stringify({...JSON.parse(raw),markers}),[req,res],'exact',games), /Observed markers/);
  }
  assert.throws(() => verifyReview(raw,[req,res],'exact',[{...games[0],outcome:'L'},...games.slice(1)]), /Dataset outcome/);
  for (const delta of [{ effort:'low' }, { service_tier:'ultrafast' }, { images:[] }, {images:['other']}]) assert.throws(() => verifyReview(raw,[{...req,...delta},res],'exact'));
  for (const delta of [{model:'other'}, {service_tier:null}, {service_tier:'ultrafast'}]) assert.throws(() => verifyReview(raw,[req,{...res,...delta}],'exact'));
  assert.throws(() => verifyReview(raw.replace('"defects":[]','"defects":["clipped date"]'),[req,res],'exact'), /Incomplete visual verdict/);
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

test('actual Chrome output keeps labels in bounds from 8 through playoff density; thins dates but retains every crowd', async t => {
  const dir = await sandbox(t);
  for (const n of [8,11,14,18,22,28,36]) {
    const data = fixture(n), html = await frameHtml(data), out = path.join(dir,n+'.png');
    assert.equal((html.match(/<rect class="(?:peak|bar)"/g) || []).length, n - (n >= 13 ? 1 : 0));
    const markers = [...html.matchAll(/class="result (win|loss)" text-anchor="middle">([WL])</g)].map(m => m.slice(1));
    assert.deepEqual(markers, data.games.filter(g => g.attendance !== null).map(g => g.homeGoals > g.awayGoals ? ['win','W'] : ['loss','L']));
    assert.equal((html.match(/class="tick"/g) || []).length, n === 11 ? 11 : 8);
    await renderFrame(data,out); const png = await fs.readFile(out);
    assert.deepEqual([png.toString('ascii',1,4), png.readUInt32BE(16), png.readUInt32BE(20)], ['PNG',1920,1080]);
  }
});
