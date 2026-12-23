#!/usr/bin/env node
/**
 * Published files carry a player's birth year, never a full birthdate.
 *
 *   node scripts/birth_year.mjs    scan every tracked or about-to-be-committed data file, exit 1 on a hit
 *
 * Output names the file and field only, because workflow logs are public.
 */
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

/** Birth year from "2001-01-05", "Jan  5, 2001", "2001" or "'01"; null when there is none. */
export function birthYear(...values) {
  for (const value of values) {
    const text = String(value ?? '').trim();
    const full = text.match(/(?<!\d)(?:19|20)\d\d(?!\d)/);
    if (full) return Number(full[0]);
    const short = text.match(/^'?(\d\d)$/);
    if (short) {
      const year = 2000 + Number(short[1]);
      return year > new Date().getFullYear() ? year - 100 : year;
    }
  }
  return null;
}

const MONTH = '(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\\.?';
const YEAR = '((?:19|20)\\d\\d)';
const DATES = [
  `(?<!\\d)${YEAR}\\s*[-/.]\\s*\\d{1,2}\\s*[-/.]\\s*\\d{1,2}(?!\\d)`, // 2001-01-05
  `(?<!\\d)\\d{1,2}\\s*[-/.]\\s*\\d{1,2}\\s*[-/.]\\s*${YEAR}(?!\\d)`, // 01/05/2001
  `\\b${MONTH}\\s+\\d{1,2}(?:st|nd|rd|th)?,?\\s+${YEAR}\\b`, // Jan  5, 2001
  `\\b\\d{1,2}(?:st|nd|rd|th)?[\\s-]+${MONTH},?[\\s-]+${YEAR}\\b`, // 5 Jan 2001
  `^${YEAR}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\\d|3[01])$`, // 20010105
].map(source => new RegExp(source, 'gi'));
const BIRTH_KEY = /birth|born|bday|(?:^|_)dob(?:$|_)/i;
const PLACE_KEY = /place|town|city|country|prov|state/i;
const YEAR_ONLY = /^(?:(?:19|20)\d\d|'\d\d)$/;
const AGE_TEXT = /\bbirthdays?\b|\bturn(?:s|ing)?\s+[12]\d\b|\b\d{1,2}[- ]years?[- ]old\b|\b(?:ages?|aged)\s+\d/i;

/** True for wording that gives away a birthday or an exact age ("turning 18", "17-year-old"). */
export const revealsAge = text => AGE_TEXT.test(String(text ?? ''));

/** Dates this old are birthdates here: schedules and stats only cover recent seasons. */
function holdsOldDate(text) {
  const newest = new Date().getFullYear() - 12;
  return DATES.some(pattern => [...text.matchAll(pattern)].some(match => Number(match[1]) <= newest));
}

/** Field paths in parsed JSON that hold a full birthdate, a birthday or an exact age in words. */
export function birthdateFields(value, at = '$', key = '') {
  if (value && typeof value === 'object') {
    return Object.entries(value).flatMap(([name, child]) => Array.isArray(value)
      ? birthdateFields(child, `${at}[${name}]`, key)
      : [...(holdsOldDate(name) ? [`${at} (key)`] : []), ...birthdateFields(child, holdsOldDate(name) ? `${at}.*` : `${at}.${name}`, name)]);
  }
  if (typeof value !== 'string' && typeof value !== 'number') return [];
  const text = String(value).trim();
  const birthField = text && BIRTH_KEY.test(key) && !PLACE_KEY.test(key) && !YEAR_ONLY.test(text);
  return birthField || holdsOldDate(text) || revealsAge(text) ? [at] : [];
}

/** Scan the data files git tracks or would add. Returns "file: field" lines without the values. */
export function scanRepository(root) {
  const files = execFileSync('git', ['ls-files', '-z', '--cached', '--others', '--exclude-standard', '--', '*.json', '*.jsonl', '*.ics', '*.csv'],
    { cwd: root, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 }).split('\0').filter(Boolean);
  if (!files.length) throw new Error('No data files found to scan');
  return [...new Set(files)].filter(file => fs.existsSync(path.join(root, file))).flatMap(file => {
    const text = fs.readFileSync(path.join(root, file), 'utf8');
    let data;
    if (file.endsWith('.json')) {
      try { data = JSON.parse(text); } catch { return [`${file}: not valid JSON`]; }
    } else if (file.endsWith('.jsonl')) {
      try { data = text.split('\n').filter(line => line.trim()).map(line => JSON.parse(line)); } catch { return [`${file}: not valid JSON`]; }
    } else data = text.split(/\r?\n/);
    return birthdateFields(data).map(field => `${file}: ${field}`);
  });
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const hits = scanRepository(fileURLToPath(new URL('../', import.meta.url)));
  if (hits.length) {
    console.error(`[birth-year] ${hits.length} field(s) hold more than a birth year:\n- ${hits.slice(0, 40).join('\n- ')}`);
    process.exit(1);
  }
  console.log('[birth-year] OK: data files hold birth years only');
}
