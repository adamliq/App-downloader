// Limits of the date and time handling: every time zone the runtime knows,
// daylight-saving gaps and overlaps, odd offsets and extreme dates.
// Run: node tests/stress/limits_time.mjs
import { createRequire } from 'node:module';
import assert from 'node:assert/strict';
const require = createRequire(import.meta.url);
const LX = require('../../large_export/appserver/static/large_export.js');

const zones = Intl.supportedValuesOf('timeZone');
let checks = 0, zonesWithDst = 0;
const failures = [];
const t0 = Date.now();

// 1. Round trip in every zone: instant -> wall clock text with offset -> instant,
//    every 7h13m over 2024-2027 (about 4,860 instants per zone), and
//    wall clock without offset + zone -> same instant (except in overlaps).
const START = Date.UTC(2024, 0, 1), END = Date.UTC(2028, 0, 1), STEP = (7 * 60 + 13) * 60000;
for (const tz of zones) {
  let prevOff = null, changes = 0;
  for (let t = START; t < END; t += STEP) {
    const d = new Date(t);
    const iso = LX.zonedIso(d, tz);
    checks++;
    if (LX.parseAbsoluteTime(iso, 'UTC').getTime() !== t) failures.push(`${tz} ${iso}: offset text does not round-trip`);
    const off = LX.zoneOffsetMinutes(d, tz);
    if (prevOff !== null && off !== prevOff) changes++;
    prevOff = off;
    // Wall clock text without the offset, read back in the same zone.
    const back = LX.parseAbsoluteTime(iso.slice(0, 19), tz).getTime();
    checks++;
    if (back !== t) {
      // Allowed only when that wall-clock time happens twice (clocks went back): then the other instant has the same wall text.
      if (LX.zonedIso(new Date(back), tz).slice(0, 19) !== iso.slice(0, 19)) failures.push(`${tz} ${iso}: wall clock resolved to ${new Date(back).toISOString()}`);
    }
    assert.match(LX.toSplunkTime(iso.slice(0, 19), tz), /^\d+\.000$/);
  }
  if (changes) zonesWithDst++;
}

// 2. Every offset change in every zone, to the minute: times just before, inside and after.
let transitions = 0, gapTimes = 0, overlapTimes = 0;
for (const tz of zones) {
  let lo = START, loOff = LX.zoneOffsetMinutes(new Date(lo), tz);
  for (let t = START + 86400000; t <= END; t += 86400000) {
    const off = LX.zoneOffsetMinutes(new Date(t), tz);
    if (off !== loOff) {
      // binary search the minute of the change in (t - 1 day, t]
      let a = t - 86400000, b = t;
      while (b - a > 60000) { const m = a + Math.floor((b - a) / 120000) * 60000; if (LX.zoneOffsetMinutes(new Date(m), tz) === loOff) a = m; else b = m; }
      transitions++;
      for (let k = -180; k <= 180; k += 15) {
        const inst = new Date(b + k * 60000);
        const iso = LX.zonedIso(inst, tz);
        checks++;
        if (LX.parseAbsoluteTime(iso).getTime() !== inst.getTime()) failures.push(`${tz} ${iso}: transition round trip`);
      }
      // Wall-clock times around the change, typed without an offset: must give a valid instant
      // whose wall clock is the typed one, or (in a gap, where that time does not exist) one shifted by the size of the gap.
      const wallAtChange = b + loOff * 60000;
      for (let k = -180; k <= 180; k += 15) {
        const w = new Date(wallAtChange + k * 60000);
        const text = w.toISOString().slice(0, 16);
        const got = LX.parseAbsoluteTime(text, tz);
        checks++;
        if (!got) { failures.push(`${tz} ${text}: not parsed`); continue; }
        const shown = LX.zonedIso(got, tz).slice(0, 16);
        if (shown !== text) {
          gapTimes++;
          const shift = Math.abs(new Date(shown + 'Z') - new Date(text + 'Z')) / 60000;
          if (shift !== Math.abs(off - loOff)) failures.push(`${tz} ${text}: in a gap, became ${shown} (shift ${shift} min, change ${off - loOff} min)`);
        } else if (off < loOff && k >= -(loOff - off) && k < 0) overlapTimes++;
      }
      loOff = off;
    }
    lo = t;
  }
}

// 3. Extreme and odd inputs.
const cases = [
  ['1970-01-01T00:00:00Z', '0.000'],
  ['1970-01-01', 'UTC', '0.000'],
  ['2038-01-19T03:14:08Z', '2147483648.000'],
  ['9999-12-31T23:59:59Z', '253402300799.000'],
  ['2024-02-29T12:00', 'UTC', '1709208000.000'],
  ['2026-12-04T09:30:00.999+11:00', '1796337000.999'],
  ['2026-12-04T09:30:00+14:00', (Date.UTC(2026, 11, 3, 19, 30) / 1000).toFixed(3)],
  ['2026-12-04T09:30:00-12:00', (Date.UTC(2026, 11, 4, 21, 30) / 1000).toFixed(3)],
  ['2026-12-04T10:00', 'Pacific/Kiritimati', (Date.UTC(2026, 11, 3, 20) / 1000).toFixed(3)],   // UTC+14
  ['2026-12-04T10:00', 'Pacific/Niue', (Date.UTC(2026, 11, 4, 21) / 1000).toFixed(3)],         // UTC-11
  ['2026-12-04T10:00', 'Asia/Kathmandu', (Date.UTC(2026, 11, 4, 4, 15) / 1000).toFixed(3)],    // UTC+5:45
  ['2026-12-04T10:00', 'Australia/Lord_Howe', (Date.UTC(2026, 11, 3, 23) / 1000).toFixed(3)],  // UTC+11 in summer (30-minute daylight saving)
  ['2026-07-04T10:00', 'Australia/Lord_Howe', (Date.UTC(2026, 6, 3, 23, 30) / 1000).toFixed(3)] // UTC+10:30 in winter
];
for (const c of cases) {
  const [text, tz, want] = c.length === 3 ? c : [c[0], '', c[1]];
  checks++;
  const got = LX.toSplunkTime(text, tz);
  if (got !== want) failures.push(`${text} ${tz}: got ${got}, want ${want}`);
}
// Not dates: passed to Splunk unchanged.
for (const text of ['2026-02-30', '2025-02-29', '2026-04-31T10:00', '2026-00-10', '2026-12-04T24:00', '2026-12-04T10:60', '2026-12-04T10:00:60', '26-12-04', '2026/12/04', '04/12/2026', '2026-12-04T10', 'yesterday', '-0d@d', '@w0', 'rt-5m', '2026-12-04T10:00+25', '٢٠٢٦-١٢-٠٤', '2026-12-04T10:00 Sydney', '0', '-1', '1e9']) {
  for (const tz of ['', 'UTC', 'America/New_York']) {
    checks++;
    if (LX.toSplunkTime(text, tz) !== text) failures.push(`${JSON.stringify(text)} in ${tz || 'local'} was changed to ${LX.toSplunkTime(text, tz)}`);
  }
}
// Years before 1970 and 0001: valid, negative epochs (Splunk itself has no events there; the range check is Splunk's).
checks++;
if (LX.toSplunkTime('1969-12-31T23:59:59Z') !== '-1.000') failures.push('1969 epoch');

// 4. Speed: the form recomputes on every keystroke.
const s0 = performance.now();
for (let i = 0; i < 20000; i++) LX.toSplunkTime('2026-12-04T09:30', 'America/New_York');
const perCall = (performance.now() - s0) / 20000;

console.log(JSON.stringify({ zones: zones.length, zonesWithOffsetChanges: zonesWithDst, offsetChangesChecked: transitions, wallTimesInGaps: gapTimes, wallTimesInOverlaps: overlapTimes, checks, failures: failures.length, msPerConversion: +perCall.toFixed(4), secs: +((Date.now() - t0) / 1000).toFixed(1) }));
if (failures.length) { console.log(failures.slice(0, 20).join('\n')); process.exit(1); }
console.log('TIME LIMITS PASS');
