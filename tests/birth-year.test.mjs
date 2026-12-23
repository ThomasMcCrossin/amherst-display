// Public data files carry birth years only. Every player and date in this file is made up.
import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { birthdateFields, birthYear, scanRepository } from '../scripts/birth_year.mjs';
import { processRoster } from '../scripts/rosters.mjs';
import { normalizePlayer } from '../scripts/league_stats.mjs';

const ROOT = fileURLToPath(new URL('../', import.meta.url));

test('no committed data file holds a full birthdate, birthday or exact age', () => {
  assert.deepEqual(scanRepository(ROOT), []);
});

test('the scan catches every date format and field name, and leaves season data alone', () => {
  for (const bad of [
    { birthdate: '2001-01-05' }, { note: '2001-01-05T00:00:00Z' }, { note: 'Jan  5, 2001' }, { note: 'January 5th, 2001' },
    { note: '5 Jan 2001' }, { note: '01/05/2001' }, { note: '2001/1/5' }, { note: '20010105' }, { note: 20010105 },
    { dob: 'Jan 5' }, { birth_day: 5 }, { rawbirthdate: 978652800 }, { player: { bday: '01-05' } }, { '2001-01-05': 'x' },
    { headline: 'Birthday on Friday: Testa' }, { detail: 'Alex Testa, turning 18' }, { headline: '17-year-old rookie Testa' }, { detail: 'Ages 17 to 18.' },
  ]) assert.equal(birthdateFields({ players: [bad] }).length, 1, JSON.stringify(bad));
  assert.deepEqual(birthdateFields({ birth_year: 2001, age: 25, birthplace: 'Testville', birthdate_year: "'01", dob: null,
    date: '2026-12-10', updated_at: '2026-12-10T18:00:00Z', last_game: 'Dec 10, 2026', season: '2026-27', record: '15-8-1-1', division: 'U18' }), []);
});

test('birthYear reads each feed format', () => {
  for (const value of ['2001-01-01', 'Jan  1, 2001', '2001', "'01"]) assert.equal(birthYear(value), 2001);
  assert.equal(birthYear(undefined, '', "'01"), 2001);
  assert.equal(birthYear("'99"), 1999);
  assert.equal(birthYear(null, '0000-00-00', ''), null);
});

test('roster and league builders write a birth year and a year-only age', async () => {
  const raw = born => ({ id: '9001', name: 'Alex Testa', tp_jersey_number: '9', position: 'C', ...born });
  const players = await processRoster('amherst-ramblers', 'Amherst-Ramblers', [
    raw({ birthdate: '2001-01-01', rawbirthdate: '2001-01-01', birthdate_year: "'01" }),
    raw({ birthdate: '2001-12-31', rawbirthdate: '2001-12-31', birthdate_year: "'01" }),
    raw({}),
  ], new Map());
  const age = new Date().getFullYear() - 2001;
  assert.deepEqual(players.map(p => [p.birth_year, p.age]), [[2001, age], [2001, age], [undefined, undefined]]);
  const leader = normalizePlayer({ player_id: '9001', name: 'Alex Testa', birthdate: 'Jan  5, 2001' });
  assert.equal(leader.birth_year, 2001);
  assert.deepEqual(birthdateFields([players, leader]), []);
});

test('the command fails on an uncommitted file and does not print the date or the name', () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'birth-year-'));
  try {
    fs.mkdirSync(path.join(tmp, 'scripts'));
    fs.copyFileSync(path.join(ROOT, 'scripts/birth_year.mjs'), path.join(tmp, 'scripts/birth_year.mjs'));
    execFileSync('git', ['init', '-q'], { cwd: tmp });
    const run = () => spawnSync(process.execPath, ['scripts/birth_year.mjs'], { cwd: tmp, encoding: 'utf8' });
    assert.notEqual(run().status, 0, 'nothing to scan must not pass');
    const file = path.join(tmp, 'roster.json');
    fs.writeFileSync(file, JSON.stringify({ players: [{ name: 'Alex Testa', birth_year: 2001 }] }));
    assert.equal(run().status, 0);
    fs.writeFileSync(file, JSON.stringify({ players: [{ name: 'Alex Testa', birthdate: '2001-01-05' }] }));
    const failed = run();
    assert.equal(failed.status, 1);
    assert.match(failed.stderr, /roster\.json: \$\.players\[0\]\.birthdate/);
    assert.doesNotMatch(failed.stdout + failed.stderr, /2001|Testa/);
    fs.writeFileSync(file, '{');
    assert.equal(run().status, 1);
  } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
});
