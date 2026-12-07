/*
 * Large Export for Splunk - browser-side exporter.
 *
 * Runs entirely in the user's browser through Splunk Web's REST proxy
 * (/<locale>/splunkd/__raw/...), so it needs no server-side code, no REST
 * port (8089) access and no filesystem access on the search head. This is
 * what makes it usable on Splunk Cloud.
 *
 * Strategy:
 *   1. Resolve the time range and cut it into time slices.
 *   2. Dispatch one search job per slice (a few ahead, in parallel).
 *   3. If a job was truncated (max_count reached / auto-finalized), split
 *      the slice in half and retry.
 *   4. Page through each job's results (offset/count, <= maxresultrows).
 *   5. Stream rows into part files that roll over by row count / size,
 *      optionally gzip-compressed, written directly to a local folder
 *      (File System Access API) or downloaded one by one (fallback).
 *   6. Checkpoint after every closed part so an interrupted export can
 *      be resumed.
 *
 * The file is UMD-ish: in Node it exports the core (for unit tests); in a
 * browser it exposes window.LargeExport and mounts the UI into #lx-root.
 */
(function (root, factory) {
  'use strict';
  var core = factory();
  if (typeof module === 'object' && module.exports) {
    module.exports = core;
  } else {
    root.LargeExport = core;
    if (typeof document !== 'undefined') core.autoMount();
    else if (typeof importScripts === 'function') core.workerMain(root); // loaded as the export worker
  }
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';

  var VERSION = '1.14.0';
  var CHECKPOINT_VERSION = 2;
  var CHECKPOINT_KEY = 'large_export:checkpoint:v2';
  var INTERNAL_KEEP = { _time: true, _raw: true };
  var TRANSFORMING_RE = /\|\s*(stats|chart|timechart|top|rare|dedup|sort|head|tail|transaction|eventstats|streamstats|join|append|appendcols|tstats|inputlookup|rest|dbinspect|metadata|geostats|xyseries|untable)\b/i;

  // ------------------------------------------------------------------
  // Small helpers
  // ------------------------------------------------------------------

  function parseDuration(str) {
    if (str === undefined || str === null) return 0;
    var s = String(str).trim().toLowerCase();
    if (s === '' || s === '0') return 0;
    var m = /^(\d+(?:\.\d+)?)\s*(s|sec|m|min|h|hr|d|day|w|week)?s?$/.exec(s);
    if (!m) throw new Error('Invalid duration: "' + str + '" (use e.g. 30m, 1h, 1d)');
    var n = parseFloat(m[1]);
    var unit = (m[2] || 's')[0];
    var mult = { s: 1, m: 60, h: 3600, d: 86400, w: 604800 }[unit];
    return Math.round(n * mult);
  }

  function parseSize(str) {
    if (str === undefined || str === null) return 0;
    var s = String(str).trim().toLowerCase();
    if (s === '' || s === '0') return 0;
    var m = /^(\d+(?:\.\d+)?)\s*(b|k|kb|kib|m|mb|mib|g|gb|gib|t|tb|tib)?$/.exec(s);
    if (!m) throw new Error('Invalid size: "' + str + '" (use e.g. 500MB, 2GB)');
    var mult = { b: 1, k: 1024, m: Math.pow(1024, 2), g: Math.pow(1024, 3), t: Math.pow(1024, 4) }[(m[2] || 'b')[0]];
    return Math.floor(parseFloat(m[1]) * mult);
  }

  function formatBytes(n) {
    if (!n) return '0 B';
    var units = ['B', 'KB', 'MB', 'GB', 'TB'];
    var i = Math.min(units.length - 1, Math.floor(Math.log(n) / Math.log(1024)));
    return (n / Math.pow(1024, i)).toFixed(i ? 1 : 0) + ' ' + units[i];
  }

  function formatEpoch(t) {
    // Splunk accepts fractional epoch seconds for earliest_time/latest_time.
    return String(Math.round(t * 1000) / 1000);
  }

  function pad(n, w) {
    var s = String(n);
    while (s.length < w) s = '0' + s;
    return s;
  }

  var ABS_TIME_RE = /^(\d{4})-(\d\d)-(\d\d)(?:[T ](\d\d):(\d\d)(?::(\d\d)(\.\d+)?)?)?\s*(Z|[+-]\d\d:?\d\d)?$/i;

  function pad2(n) { return (n < 10 ? '0' : '') + n; }

  /** A Date as local time with its UTC offset, e.g. 2026-12-04T09:30:00+11:00. */
  function localIso(d) {
    var off = -d.getTimezoneOffset();
    var a = Math.abs(off);
    return d.getFullYear() + '-' + pad2(d.getMonth() + 1) + '-' + pad2(d.getDate()) + 'T' + pad2(d.getHours()) + ':' + pad2(d.getMinutes()) + ':' + pad2(d.getSeconds()) +
      (off < 0 ? '-' : '+') + pad2(Math.floor(a / 60)) + ':' + pad2(a % 60);
  }

  var zoneFormats = {};

  /** Wall-clock parts of a Date in an IANA time zone ('' = this computer's zone). */
  function zoneParts(d, tz) {
    if (!tz) return { y: d.getFullYear(), mo: d.getMonth() + 1, da: d.getDate(), h: d.getHours(), mi: d.getMinutes(), se: d.getSeconds() };
    var out = {};
    // Building a formatter is slow: keep one per zone.
    var fmt = zoneFormats[tz] || (zoneFormats[tz] = new Intl.DateTimeFormat('en-US', { timeZone: tz, hourCycle: 'h23', year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric', second: 'numeric' }));
    fmt.formatToParts(d).forEach(function (p) { out[p.type] = parseInt(p.value, 10); });
    return { y: out.year, mo: out.month, da: out.day, h: out.hour % 24, mi: out.minute, se: out.second };
  }

  /** Minutes east of UTC of a time zone at a given instant. */
  function zoneOffsetMinutes(d, tz) {
    if (!tz) return -d.getTimezoneOffset();
    var p = zoneParts(d, tz);
    return Math.round((Date.UTC(p.y, p.mo - 1, p.da, p.h, p.mi, p.se) - Math.floor(d.getTime() / 1000) * 1000) / 60000);
  }

  function offsetText(off) {
    var a = Math.abs(off);
    return (off < 0 ? '-' : '+') + pad2(Math.floor(a / 60)) + ':' + pad2(a % 60);
  }

  /** A Date as wall-clock time in a time zone with its UTC offset, e.g. 2026-12-04T09:30:00+11:00. */
  function zonedIso(d, tz) {
    if (!tz) return localIso(d);
    var p = zoneParts(d, tz);
    return p.y + '-' + pad2(p.mo) + '-' + pad2(p.da) + 'T' + pad2(p.h) + ':' + pad2(p.mi) + ':' + pad2(p.se) + offsetText(zoneOffsetMinutes(d, tz));
  }

  /** The Date of a wall-clock time in a time zone (two passes, so daylight saving changes are handled). */
  function zonedDate(y, mo, da, h, mi, se, ms, tz) {
    var wall = Date.UTC(y, mo - 1, da, h, mi, se, ms);
    var t = wall - zoneOffsetMinutes(new Date(wall), tz) * 60000;
    t = wall - zoneOffsetMinutes(new Date(t), tz) * 60000;
    return new Date(t);
  }

  /** e.g. "2026-12-03 22:30:00 UTC". */
  function utcText(d) {
    return d.toISOString().slice(0, 19).replace('T', ' ') + ' UTC';
  }

  function isTimeZone(tz) {
    try { new Intl.DateTimeFormat('en-US', { timeZone: tz }); return true; } catch (e) { return false; }
  }

  /** The Date of an absolute time such as 2026-12-04, 2026-12-04 09:30 or 2026-12-04T09:30:00+11:00; null for anything else. Without an offset it is in time zone tz (default: this computer's). */
  function parseAbsoluteTime(str, tz) {
    var m = ABS_TIME_RE.exec(String(str || '').trim());
    if (!m) return null;
    var y = +m[1], mo = +m[2], da = +m[3], h = +(m[4] || 0), mi = +(m[5] || 0), se = +(m[6] || 0), ms = m[7] ? Math.round(parseFloat(m[7]) * 1000) : 0;
    if (mo < 1 || mo > 12 || da < 1 || da > 31 || h > 23 || mi > 59 || se > 59) return null;
    var d;
    if (m[8]) {
      var offMin = 0;
      if (!/^z$/i.test(m[8])) {
        var o = m[8].replace(':', '');
        offMin = (o.charAt(0) === '-' ? -1 : 1) * (parseInt(o.slice(1, 3), 10) * 60 + parseInt(o.slice(3, 5), 10));
      }
      d = new Date(Date.UTC(y, mo - 1, da, h, mi, se, ms) - offMin * 60000);
    } else if (tz) {
      if (da > new Date(Date.UTC(y, mo, 0)).getUTCDate()) return null;
      d = zonedDate(y, mo, da, h, mi, se, ms, tz);
    } else {
      d = new Date(y, mo - 1, da, h, mi, se, ms);
      if (d.getMonth() !== mo - 1 || d.getDate() !== da) return null; // e.g. 31 February
    }
    return isNaN(d.getTime()) ? null : d;
  }

  /**
   * What to send to Splunk for an Earliest/Latest box: an absolute date and
   * time becomes epoch seconds (no dependence on the Splunk user's time zone
   * setting); relative times (-7d@d, now, @d) and epochs pass through.
   */
  function toSplunkTime(str, tz) {
    var d = parseAbsoluteTime(str, tz);
    return d ? (d.getTime() / 1000).toFixed(3) : String(str === undefined || str === null ? '' : str).trim();
  }

  function normalizeSearch(spl) {
    var s = String(spl || '').trim();
    if (!s) throw new Error('Search string is empty');
    if (s.charAt(0) === '|' || /^search\s/i.test(s)) return s;
    return 'search ' + s;
  }

  function looksTransforming(spl) {
    return TRANSFORMING_RE.test(String(spl || ''));
  }

  function planSlices(min, max, sliceSec) {
    if (!(max > min)) throw new Error('Empty time range (earliest >= latest)');
    if (!sliceSec || sliceSec <= 0) return [{ earliest: min, latest: max }];
    var out = [];
    for (var t = min; t < max; t += sliceSec) {
      out.push({ earliest: t, latest: Math.min(max, t + sliceSec) });
    }
    return out;
  }

  function isInternalField(name) {
    return name.charAt(0) === '_' && !INTERNAL_KEEP[name];
  }

  var CSV_SPECIAL = /[",\r\n]|^\s|\s$/;
  var NON_ASCII = /[^\x00-\x7f]/;

  function csvCell(v) {
    if (v === null || v === undefined) return '';
    if (Array.isArray(v)) v = v.join('\n'); // Splunk's own CSV joins multivalues with newlines
    else if (typeof v !== 'string') v = String(v);
    if (CSV_SPECIAL.test(v)) return '"' + v.replace(/"/g, '""') + '"';
    return v;
  }

  function csvLine(values) {
    var out = new Array(values.length);
    for (var i = 0; i < values.length; i++) out[i] = csvCell(values[i]);
    return out.join(',') + '\n';
  }

  /** UTF-8 length of a string without encoding it when it is plain ASCII. */
  // UTF-8 size of a string, counted without encoding it (the text is encoded
  // once, a block at a time, when it is written).
  function utf8Length(str) {
    if (!NON_ASCII.test(str)) return str.length;
    var n = 0;
    for (var i = 0; i < str.length; i++) {
      var ch = str.charCodeAt(i);
      if (ch < 0x80) n += 1;
      else if (ch < 0x800) n += 2;
      else if (ch >= 0xd800 && ch <= 0xdbff && i + 1 < str.length && (str.charCodeAt(i + 1) & 0xfc00) === 0xdc00) { n += 4; i++; }
      else n += 3;
    }
    return n;
  }

  function formatDuration(sec) {
    sec = Math.max(0, Math.round(sec));
    if (sec < 60) return sec + 's';
    var m = Math.round(sec / 60);
    if (m < 60) return m + ' min';
    return Math.floor(m / 60) + 'h ' + (m % 60 < 10 ? '0' : '') + (m % 60) + 'm';
  }

  function sleep(ms, signal) {
    return new Promise(function (resolve, reject) {
      if (signal && signal.aborted) return reject(abortError());
      var t = setTimeout(function () {
        if (signal) signal.removeEventListener('abort', onAbort);
        resolve();
      }, ms);
      function onAbort() { clearTimeout(t); reject(abortError()); }
      if (signal) signal.addEventListener('abort', onAbort, { once: true });
    });
  }

  function abortError() {
    var e = new Error('Export paused/cancelled');
    e.name = 'AbortError';
    return e;
  }

  function isAbort(e) { return e && e.name === 'AbortError'; }

  /** Rejects if `promise` has not settled within `ms` (0 = no limit). */
  function withTimeout(promise, ms, what) {
    if (!ms) return promise;
    var t;
    var timeout = new Promise(function (_, reject) {
      t = setTimeout(function () {
        var e = new Error(what + ' did not finish within ' + (ms >= 10000 ? Math.round(ms / 1000) : ms / 1000) + 's. The disk or folder may be stalled or full.');
        e.name = 'StallError';
        reject(e);
      }, ms);
    });
    return Promise.race([promise, timeout]).then(function (v) { clearTimeout(t); return v; }, function (e) { clearTimeout(t); throw e; });
  }

  var NETWORK_PATIENCE_MS = 10 * 60 * 1000;
  var BUSY_PATIENCE_MS = 30 * 60 * 1000;
  var RESUME_FILE_MS = 30 * 1000;      // longest gap between two writes of the resume file
  var RESUME_FILE_MIN_MS = 1000;       // shortest gap
  var SAMPLE_ROWS = 1000, SAMPLE_PARTS = 5;
  var PAGE_TARGET_BYTES = 64 * 1024 * 1024;   // aim for result pages of about this size (as written), far below the ~512 MB a browser can read
  var PROBE_ROWS = 1000;
  var SLICE_LOG_MAX = 10000;
  var offlineWaiters = 0;

  function isOffline() {
    return typeof navigator !== 'undefined' && navigator.onLine === false;
  }

  /**
   * Retry with exponential backoff.
   * - HTTP 5xx / 429: up to `tries` attempts.
   * - Network errors (no HTTP status: Wi-Fi drop, VPN reconnect, the computer
   *   slept): keep trying for `networkPatienceMs`, and while the browser says
   *   it is offline wait for it to come back without using up that time.
   */
  async function retry(fn, opts) {
    opts = opts || {};
    var tries = opts.tries || 5;
    var base = opts.baseDelay === undefined ? 1000 : opts.baseDelay;
    var patience = opts.networkPatienceMs === undefined ? NETWORK_PATIENCE_MS : opts.networkPatienceMs;
    var delay = base;
    var statusFailures = 0;
    var networkSince = 0;
    var busySince = 0, busyLogged = false;
    var busyPatience = opts.busyPatienceMs === undefined ? BUSY_PATIENCE_MS : opts.busyPatienceMs;
    for (;;) {
      try {
        return await fn();
      } catch (e) {
        if (isAbort(e) || e.retryable === false) throw e;
        if (e.busy) {
          // Splunk refused the search because too many are running. That clears
          // by itself, so wait (up to busyPatienceMs) instead of failing.
          var nowB = Date.now();
          if (!busySince) busySince = nowB;
          if (nowB - busySince >= busyPatience) throw e;
          if (opts.log && !busyLogged) opts.log('warn', 'Splunk is at its concurrent search limit (' + e.message.slice(0, 160) + '). Waiting for a free search slot; the export continues by itself.');
          if (!busyLogged && opts.onBusy) opts.onBusy();
          busyLogged = true;
          delay = Math.min(Math.max(delay, base * 5), 30000);
        } else if (e.status && !e.outage) {
          if (++statusFailures >= tries) throw e;
          if (opts.log) opts.log('warn', 'Request failed (' + e.message + '), retrying in ' + Math.round(delay / 1000) + 's (attempt ' + (statusFailures + 1) + '/' + tries + ')');
        } else {
          if (isOffline()) {
            var first = !offlineWaiters++;
            try {
              if (first && opts.log) opts.log('warn', 'The network is offline. Waiting for it to come back; the export continues by itself.');
              while (isOffline()) await sleep(Math.max(base, 2000), opts.signal);
              if (first && opts.log) opts.log('info', 'The network is back.');
            } finally { offlineWaiters--; }
            networkSince = 0;
            delay = base;
            continue;
          }
          var now = Date.now();
          if (!networkSince) networkSince = now;
          if (now - networkSince >= patience) throw e;
          if (opts.log) opts.log('warn', 'Request failed (' + e.message + '), retrying in ' + Math.round(delay / 1000) + 's (giving up after ' + Math.round(patience / 60000) + ' min without ' + (e.outage ? 'an answer from Splunk' : 'a connection') + ')');
        }
        // The server may say how long to stay away (Retry-After).
        await sleep(e.retryAfterMs ? Math.max(delay, e.retryAfterMs) : delay, opts.signal);
        delay = Math.min(delay * 2, 30000);
      }
    }
  }

  // ------------------------------------------------------------------
  // Sinks: where bytes go. A sink factory has open(name) -> sink, where
  // sink = { write(Uint8Array), close(), abort() } (all may be async).
  // ------------------------------------------------------------------

  /** Wraps a sink so everything written to it is gzip-compressed. */
  // ------------------------------------------------------------------
  // SHA-256 (incremental). WebCrypto can only hash a whole buffer at once,
  // and a part file can be far larger than memory.
  // ------------------------------------------------------------------

  var SHA_K = new Int32Array([
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
  ]);

  function Sha256() {
    this.h = new Int32Array([0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19]);
    this.w = new Int32Array(64);
    this.buf = new Uint8Array(64);
    this.bufLen = 0;
    this.bytes = 0;
  }

  Sha256.prototype._block = function (d, o) {
    var w = this.w, h = this.h, i;
    for (i = 0; i < 16; i++, o += 4) w[i] = (d[o] << 24) | (d[o + 1] << 16) | (d[o + 2] << 8) | d[o + 3];
    for (i = 16; i < 64; i++) {
      var x = w[i - 15], y = w[i - 2];
      w[i] = (w[i - 16] + ((x >>> 7 | x << 25) ^ (x >>> 18 | x << 14) ^ (x >>> 3)) + w[i - 7] + ((y >>> 17 | y << 15) ^ (y >>> 19 | y << 13) ^ (y >>> 10))) | 0;
    }
    var a = h[0], b = h[1], c = h[2], dd = h[3], e = h[4], f = h[5], g = h[6], hh = h[7];
    for (i = 0; i < 64; i++) {
      var t1 = (hh + ((e >>> 6 | e << 26) ^ (e >>> 11 | e << 21) ^ (e >>> 25 | e << 7)) + ((e & f) ^ (~e & g)) + SHA_K[i] + w[i]) | 0;
      var t2 = (((a >>> 2 | a << 30) ^ (a >>> 13 | a << 19) ^ (a >>> 22 | a << 10)) + ((a & b) ^ (a & c) ^ (b & c))) | 0;
      hh = g; g = f; f = e; e = (dd + t1) | 0; dd = c; c = b; b = a; a = (t1 + t2) | 0;
    }
    h[0] = (h[0] + a) | 0; h[1] = (h[1] + b) | 0; h[2] = (h[2] + c) | 0; h[3] = (h[3] + dd) | 0;
    h[4] = (h[4] + e) | 0; h[5] = (h[5] + f) | 0; h[6] = (h[6] + g) | 0; h[7] = (h[7] + hh) | 0;
  };

  Sha256.prototype.update = function (u8) {
    var i = 0, n = u8.length;
    this.bytes += n;
    if (this.bufLen) {
      while (i < n && this.bufLen < 64) this.buf[this.bufLen++] = u8[i++];
      if (this.bufLen < 64) return this;
      this._block(this.buf, 0);
      this.bufLen = 0;
    }
    for (; i + 64 <= n; i += 64) this._block(u8, i);
    while (i < n) this.buf[this.bufLen++] = u8[i++];
    return this;
  };

  /** Finish and return the digest as hex. The object must not be used afterwards. */
  Sha256.prototype.hex = function () {
    var total = this.bytes;
    var tail = new Uint8Array(this.bufLen < 56 ? 64 : 128);
    tail.set(this.buf.subarray(0, this.bufLen));
    tail[this.bufLen] = 0x80;
    var hi = Math.floor(total / 0x20000000), lo = (total << 3) >>> 0, p = tail.length - 8;
    tail[p] = hi >>> 24; tail[p + 1] = hi >>> 16; tail[p + 2] = hi >>> 8; tail[p + 3] = hi;
    tail[p + 4] = lo >>> 24; tail[p + 5] = lo >>> 16; tail[p + 6] = lo >>> 8; tail[p + 7] = lo;
    for (var o = 0; o < tail.length; o += 64) this._block(tail, o);
    var out = '';
    for (var i = 0; i < 8; i++) out += ('00000000' + (this.h[i] >>> 0).toString(16)).slice(-8);
    return out;
  };

  /** Wraps a sink: hashes and counts the bytes that reach the file. close() resolves with { sha256, bytes }. */
  function hashingSink(inner) {
    var sha = new Sha256();
    return {
      write: function (u8) { sha.update(u8); return inner.write(u8); },
      close: async function () { await inner.close(); return { sha256: sha.hex(), bytes: sha.bytes }; },
      abort: function () { return inner.abort ? inner.abort() : undefined; }
    };
  }

  function gzipSink(inner) {
    if (typeof CompressionStream === 'undefined') throw new Error('This browser does not support CompressionStream (gzip)');
    var cs = new CompressionStream('gzip');
    var writer = cs.writable.getWriter();
    var reader = cs.readable.getReader();
    var pumpError = null;
    var last = null;
    var pump = (async function () {
      try {
        for (;;) {
          var r = await reader.read();
          if (r.done) break;
          await inner.write(r.value);
        }
      } catch (e) {
        pumpError = e;
        try { await reader.cancel(e); } catch (ignore) { /* already errored */ }
        throw e;
      }
    })();
    pump.catch(function () {});
    return {
      // Waits only until the compressor can take more (back-pressure), not until
      // this chunk is compressed and on disk: the caller can prepare the next one.
      write: async function (u8) {
        if (pumpError) throw pumpError;
        await writer.ready;
        var w = writer.write(u8);
        w.catch(function () {});
        last = w;
        if (pumpError) throw pumpError;
      },
      close: async function () {
        if (pumpError) throw pumpError;
        await last;
        await writer.close();
        await pump;
        return inner.close();
      },
      abort: async function () {
        try { await writer.abort(); } catch (ignore) { /* noop */ }
        if (inner.abort) await inner.abort();
      }
    };
  }

  /** Writes files straight into a folder picked with showDirectoryPicker(). */
  function directorySinkFactory(dirHandle) {
    return {
      kind: 'folder',
      open: async function (name) {
        var fh = await dirHandle.getFileHandle(name, { create: true });
        var w = await fh.createWritable({ keepExistingData: false });
        return {
          write: function (u8) { return w.write(u8); },
          close: function () { return w.close(); },
          abort: function () { return w.abort(); }
        };
      },
      remove: function (name) { return dirHandle.removeEntry(name); }
    };
  }

  /** Buffers each part in memory and hands it over as a Blob when it is complete. */
  function blobSinkFactory(onBlob) {
    return {
      kind: 'download',
      open: async function (name) {
        var chunks = [];
        return {
          write: function (u8) { chunks.push(u8); },
          close: function () {
            var blob = new Blob(chunks, { type: 'application/octet-stream' });
            chunks = [];
            return onBlob(name, blob);
          },
          abort: function () { chunks = []; }
        };
      }
    };
  }

  function saveBlob(doc, name, blob) {
    var url = URL.createObjectURL(blob);
    var a = doc.createElement('a');
    a.href = url;
    a.download = name;
    a.style.display = 'none';
    doc.body.appendChild(a);
    a.click();
    setTimeout(function () { URL.revokeObjectURL(url); a.remove(); }, 120000);
  }

  /** Fallback: each part is held in memory and downloaded when it is complete. */
  function downloadSinkFactory(doc) {
    return blobSinkFactory(function (name, blob) { saveBlob(doc, name, blob); });
  }

  /**
   * Azure Blob storage: every file becomes a block blob in a container (or a
   * folder in one) named by a SAS URL with create and write permission, e.g.
   * https://acct.blob.core.windows.net/exports?sv=...&sp=cw...&sig=...
   * Files are sent in blocks of BLOB_BLOCK bytes and committed when complete,
   * so a half-written file never appears under its name.
   * The storage account must allow this Splunk site (a CORS rule).
   */
  var BLOB_BLOCK = 8 * 1024 * 1024;
  function parseBlobUrl(sasUrl) {
    var m = /^(https?:\/\/[^/?#]+)(\/[^?#]*)?\?([^#]+)$/.exec(String(sasUrl || '').trim());
    if (!m || !m[2] || m[2] === '/') throw new Error('Paste a SAS URL of a blob container, like https://account.blob.core.windows.net/container?sv=...&sig=... (it needs create and write permission).');
    if (!/(^|&)sig=/.test(m[3])) throw new Error('The URL has no SAS signature (sig=...). Create a SAS for the container with create and write permission.');
    return { base: m[1] + m[2].replace(/\/+$/, ''), query: m[3], where: m[1].replace(/^https?:\/\//, '') + m[2].replace(/\/+$/, '') };
  }
  function blobError(resp, text, what, name) {
    var code = /<Code>([^<]*)<\/Code>/.exec(text || '');
    var hint = resp.status === 403 ? ' The SAS URL may have expired or lack create/write permission.' : resp.status === 404 ? ' Check the container name in the URL.' : '';
    var err = new Error(what + ' ' + name + ' failed: HTTP ' + resp.status + (code ? ' ' + code[1] : '') + '.' + hint);
    err.status = resp.status;
    err.retryable = resp.status >= 500 || resp.status === 429 || resp.status === 408;
    if (resp.status >= 502 && resp.status <= 504 && !code) err.outage = true;
    var ra = parseFloat(resp.headers && resp.headers.get && resp.headers.get('Retry-After'));
    if (ra > 0) err.retryAfterMs = Math.min(ra, 300) * 1000;
    return err;
  }
  function azureSinkFactory(sasUrl, o) {
    o = o || {};
    var u = parseBlobUrl(sasUrl);
    var doFetch = o.fetch || fetch.bind(typeof window !== 'undefined' ? window : globalThis);
    function url(name, extra) {
      return u.base + '/' + name.split('/').map(encodeURIComponent).join('/') + '?' + u.query + (extra ? '&' + extra : '');
    }
    async function once(method, name, extra, headers, body, what) {
      var h = { 'x-ms-version': '2021-08-06' };
      Object.keys(headers || {}).forEach(function (k) { h[k] = headers[k]; });
      var resp;
      try {
        resp = await doFetch(url(name, extra), { method: method, headers: h, body: body, signal: o.signal, credentials: 'omit' });
      } catch (e) {
        if (isAbort(e)) throw e;
        var ne = new Error('Network error while sending ' + name + ' to Azure: ' + e.message);
        ne.retryable = true;
        throw ne;
      }
      if (resp.ok || (method === 'DELETE' && resp.status === 404)) { try { await resp.arrayBuffer(); } catch (ignore) { /* drained */ } return resp; }
      var text = '';
      try { text = await resp.text(); } catch (ignore) { /* no body */ }
      throw blobError(resp, text, what, name);
    }
    function call(method, name, extra, headers, body, what) {
      return retry(function () { return once(method, name, extra, headers, body, what); }, o.rOpts || { signal: o.signal, log: o.log });
    }
    function concat(chunks, size) {
      var out = new Uint8Array(size), at = 0;
      for (var i = 0; i < chunks.length; i++) { out.set(chunks[i], at); at += chunks[i].length; }
      return out;
    }
    return {
      kind: 'azure',
      where: u.where,
      /** One write and one delete, without retries, so a wrong URL or a missing CORS rule shows at once. */
      check: async function (prefix) {
        var name = (prefix || 'large_export') + '.write-test';
        try {
          await once('PUT', name, '', { 'x-ms-blob-type': 'BlockBlob', 'Content-Type': 'text/plain' }, new TextEncoder().encode('test'), 'Writing');
          await once('DELETE', name, '', {}, undefined, 'Deleting');
        } catch (e) {
          if (isAbort(e)) throw e;
          if (!e.status) throw new Error('Cannot reach the storage account (' + e.message + '). Usually the storage account has no CORS rule for this Splunk site: allow origin ' + (typeof location !== 'undefined' ? location.origin : 'of this site') + ', methods PUT, DELETE and OPTIONS, and headers * (Storage account > Resource sharing (CORS) > Blob service). A content security policy on the Splunk site can also block it.');
          throw e;
        }
      },
      open: async function (name) {
        var chunks = [], size = 0, blocks = [];
        async function putBlock() {
          var id = btoa('lxblock-' + ('00000' + blocks.length).slice(-6));
          var data = concat(chunks, size);
          chunks = []; size = 0;
          await call('PUT', name, 'comp=block&blockid=' + encodeURIComponent(id), {}, data, 'Sending');
          blocks.push(id);
        }
        return {
          write: async function (u8) {
            chunks.push(u8);
            size += u8.length;
            if (size >= BLOB_BLOCK) await putBlock();
          },
          close: async function () {
            if (!blocks.length) {
              var data = concat(chunks, size);
              chunks = []; size = 0;
              await call('PUT', name, '', { 'x-ms-blob-type': 'BlockBlob', 'x-ms-blob-content-type': 'application/octet-stream' }, data, 'Sending');
              return;
            }
            if (size) await putBlock();
            var xml = '<?xml version="1.0" encoding="utf-8"?><BlockList>' + blocks.map(function (id) { return '<Latest>' + id + '</Latest>'; }).join('') + '</BlockList>';
            await call('PUT', name, 'comp=blocklist', { 'Content-Type': 'application/xml', 'x-ms-blob-content-type': 'application/octet-stream' }, xml, 'Committing');
          },
          // Blocks that were sent but never committed are discarded by Azure after 7 days.
          abort: function () { chunks = []; size = 0; }
        };
      },
      remove: function (name) { return call('DELETE', name, '', {}, undefined, 'Deleting'); }
    };
  }

  /** In-memory sink, used by tests. */
  function memorySinkFactory() {
    var files = {};
    return {
      kind: 'memory',
      files: files,
      open: async function (name) {
        var chunks = [];
        return {
          write: function (u8) { chunks.push(u8); },
          close: function () {
            var len = chunks.reduce(function (a, c) { return a + c.length; }, 0);
            var buf = new Uint8Array(len);
            var o = 0;
            chunks.forEach(function (c) { buf.set(c, o); o += c.length; });
            files[name] = buf;
          },
          abort: function () { chunks = []; }
        };
      },
      remove: function (name) { delete files[name]; }
    };
  }

  /** A TSV cell: tab, newline, carriage return and backslash are written as \\t \\n \\r \\\\, so every row is one line. */
  function tsvCell(v) {
    if (v === null || v === undefined) return '';
    var str = Array.isArray(v) ? v.join('\n') : String(v);
    return /[\t\n\r\\]/.test(str) ? str.replace(/\\/g, '\\\\').replace(/\t/g, '\\t').replace(/\n/g, '\\n').replace(/\r/g, '\\r') : str;
  }

  /** Splunk's _time text (2026-12-04T09:30:00.000+11:00) as epoch seconds; anything else is left alone. */
  function isoToEpoch(v) {
    if (typeof v !== 'string') return v;
    var t = Date.parse(v);
    return isNaN(t) ? v : (t / 1000).toFixed(3);
  }

  // ------------------------------------------------------------------
  // PartManager: turns pages of rows into rolling part files.
  // ------------------------------------------------------------------

  function PartManager(opts) {
    this.sinkFactory = opts.sinkFactory;
    this.prefix = opts.prefix;
    this.format = opts.format === 'jsonl' || opts.format === 'raw' || opts.format === 'tsv' ? opts.format : 'csv';
    this.delimited = this.format === 'csv' || this.format === 'tsv';   // has a header row
    this.bom = !!opts.bom && this.delimited;                           // UTF-8 byte order mark, so Excel reads the file as UTF-8
    this.timeFormat = opts.timeFormat === 'epoch' ? 'epoch' : 'iso';
    this.hash = !!opts.hash;
    this.gzip = !!opts.gzip;
    this.maxRows = opts.maxRows || 0;
    this.maxBytes = opts.maxBytes || 0;
    this.dropInternal = opts.dropInternal !== false;
    this.fixedFields = opts.fieldList && opts.fieldList.length ? opts.fieldList.slice() : null;
    this.nextIndex = opts.startIndex || 1;
    this.onClose = opts.onClose || function () {};
    this.ioTimeout = opts.ioTimeoutMs === undefined ? 120000 : opts.ioTimeoutMs;
    this.encoder = new TextEncoder();
    this.current = null; // { index, name, sink, rows, bytes, header, buf, bufBytes }
    this.uncommittedRows = 0;
  }

  PartManager.prototype.fileName = function (index) {
    var ext = this.format === 'csv' ? '.csv' : this.format === 'tsv' ? '.tsv' : this.format === 'raw' ? '.txt' : '.jsonl';
    return this.prefix + '_part' + pad(index, 5) + ext + (this.gzip ? '.gz' : '');
  };

  PartManager.prototype._open = async function (header) {
    var index = this.nextIndex++;
    var name = this.fileName(index);
    var sink = await this.sinkFactory.open(name);
    if (this.hash) sink = hashingSink(sink); // hashes what lands on disk (the compressed bytes when gzip is on)
    if (this.gzip) sink = gzipSink(sink);
    this.current = { index: index, name: name, sink: sink, rows: 0, bytes: 0, header: header, buf: [], bufBytes: 0, first: null };
    if (this.bom) this._push('\uFEFF', 3);
    if (this.delimited && header) {
      var line = this.format === 'tsv' ? header.map(tsvCell).join('\t') + '\n' : csvLine(header);
      this._push(line, utf8Length(line));
    }
  };

  // Lines are buffered as strings and encoded once per flush: one TextEncoder
  // call per ~4MB instead of one per row.
  PartManager.prototype._push = function (line, bytes) {
    var c = this.current;
    c.buf.push(line);
    c.bufBytes += bytes;
    c.bytes += bytes;
  };

  PartManager.prototype._flush = async function () {
    var c = this.current;
    if (!c || !c.bufBytes) return;
    var merged = this.encoder.encode(c.buf.join(''));
    c.buf = [];
    c.bufBytes = 0;
    // One write may still be under way while the next block is prepared, so
    // encoding overlaps with compression and the disk. Writes are issued in
    // order (and hashed as they are issued); a failure surfaces at the next
    // flush or at close.
    var prev = c.pending;
    var w = withTimeout(Promise.resolve(c.sink.write(merged)), this.ioTimeout, 'Writing to ' + c.name);
    w.catch(function () {});
    c.pending = w;
    if (prev) await prev;
  };

  /** Close (commit) the current part. `position` is where the next unwritten row is. */
  PartManager.prototype.close = async function (position) {
    var c = this.current;
    if (!c) return null;
    await this._flush();
    if (c.pending) await c.pending;
    var closed = await withTimeout(Promise.resolve(c.sink.close()), this.ioTimeout, 'Saving ' + c.name);
    this.current = null;
    this.uncommittedRows = 0;
    var info = { index: c.index, file: c.name, rows: c.rows, bytes_uncompressed: c.bytes, header: c.header || undefined, first: c.first, next: position };
    if (closed && closed.sha256) { info.sha256 = closed.sha256; info.bytes = closed.bytes; }
    await this.onClose(info, position);
    return info;
  };

  /** Discard the current part (used when a write fails half-way). */
  PartManager.prototype.abort = async function () {
    var c = this.current;
    if (!c) return;
    this.current = null;
    this.uncommittedRows = 0;
    this.nextIndex = c.index; // re-use the number on resume
    try { await withTimeout(Promise.resolve(c.sink.abort()), 10000, 'Discarding ' + c.name); } catch (ignore) { /* noop */ }
  };

  PartManager.prototype._columns = function (fields) {
    var self = this;
    var names;
    if (this.fixedFields) {
      names = this.fixedFields;
    } else {
      names = fields.filter(function (f) { return !(self.dropInternal && isInternalField(f)); });
    }
    return names;
  };

  /**
   * Add a page of results.
   * fields: array of field names; rows: array of value arrays (json_rows).
   * posAt(i): the resume position of row i (used if a part closes before it).
   */
  PartManager.prototype.addPage = async function (fields, rows, posAt) {
    if (!rows.length) return;
    var idx = {};
    for (var f = 0; f < fields.length; f++) idx[fields[f]] = f;
    var cols = this._columns(fields);

    if (this.delimited) {
      // If this page has columns the open part's header lacks, start a new part.
      if (this.current) {
        var hdr = this.current.header;
        var hset = {};
        for (var h = 0; h < hdr.length; h++) hset[hdr[h]] = true;
        var missing = cols.some(function (c) { return !hset[c]; });
        if (missing) {
          await this.close(posAt(0));
        } else {
          cols = hdr;
        }
      }
    }
    var map = cols.map(function (c) { return idx.hasOwnProperty(c) ? idx[c] : -1; });
    var isCsv = this.delimited;
    var isTsv = this.format === 'tsv';
    // _time as epoch seconds instead of Splunk's ISO text.
    if (this.timeFormat === 'epoch' && idx.hasOwnProperty('_time')) {
      var tAt = idx._time;
      for (var tr = 0; tr < rows.length; tr++) rows[tr][tAt] = isoToEpoch(rows[tr][tAt]);
    }
    var rawAt = this.format === 'raw' ? (idx.hasOwnProperty('_raw') ? idx._raw : -1) : -2;
    if (rawAt === -1) throw new Error('The "raw events" format needs the _raw field, but these results do not have it. Remove commands that drop _raw (fields, table, stats ...) or pick another format.');
    var n = map.length;
    var keys = isCsv ? null : cols.map(function (c) { return JSON.stringify(c) + ':'; });
    var cells = new Array(n);
    var pageBytes = 0;

    for (var r = 0; r < rows.length; r++) {
      var row = rows[r];
      var line;
      if (rawAt >= 0) {
        var rv = row[rawAt];
        line = (rv === null || rv === undefined ? '' : Array.isArray(rv) ? rv.join('\n') : String(rv)) + '\n';
      } else if (isCsv) {
        if (isTsv) {
          for (var kt = 0; kt < n; kt++) cells[kt] = map[kt] < 0 ? '' : tsvCell(row[map[kt]]);
          line = cells.join('\t') + '\n';
        } else {
          for (var k = 0; k < n; k++) cells[k] = map[k] < 0 ? '' : csvCell(row[map[k]]);
          line = cells.join(',') + '\n';
        }
      } else {
        line = '';
        for (var j = 0; j < n; j++) {
          if (map[j] < 0) continue;
          var v = row[map[j]];
          if (v !== null && v !== undefined) line += (line ? ',' : '') + keys[j] + JSON.stringify(v);
        }
        line = '{' + line + '}\n';
      }
      var lineBytes = utf8Length(line);
      var c = this.current;
      if (c && c.rows > 0 && ((this.maxRows && c.rows >= this.maxRows) || (this.maxBytes && c.bytes + lineBytes > this.maxBytes))) {
        await this.close(posAt(r));
        c = null;
      }
      if (!this.current) await this._open(this.delimited ? cols.slice() : null);
      c = this.current;
      if (!c.first) c.first = posAt(r);
      this._push(line, lineBytes);
      pageBytes += lineBytes;
      c.rows++;
      this.uncommittedRows++;
      if (c.bufBytes >= 4 * 1024 * 1024) await this._flush();
    }
    await this._flush();
    this.lastPageBytes = pageBytes;
  };

  // ------------------------------------------------------------------
  // Splunk Web REST client (goes through /<locale>/splunkd/__raw/...)
  // ------------------------------------------------------------------

  function readCookie(doc, re) {
    var m = re.exec(doc.cookie || '');
    return m ? decodeURIComponent(m[1]) : null;
  }

  function csrfToken(doc) {
    return readCookie(doc, /splunkweb_csrf_token_\d+=([^;]+)/);
  }

  function SplunkWebApi(opts) {
    this.base = opts.base;                 // e.g. "/en-US" (whatever precedes /app/ in the URL)
    this.app = opts.app || 'search';       // namespace for macros/lookups
    this.owner = opts.owner || '-';
    this.doc = opts.document;
    this.formKey = opts.formKey;           // optional function; used in a worker, which has no cookies
    this.fetch = opts.fetch || fetch.bind(typeof window !== 'undefined' ? window : globalThis);
    this.pollMs = opts.pollMs || 1000;
    this.retryDelayMs = opts.retryDelayMs;
    this.networkPatienceMs = opts.networkPatienceMs;
  }

  SplunkWebApi.prototype._url = function (path, params) {
    var url = this.base + '/splunkd/__raw/servicesNS/' + encodeURIComponent(this.owner) + '/' + encodeURIComponent(this.app) + '/' + path;
    if (params) url += (url.indexOf('?') < 0 ? '?' : '&') + params.toString();
    return url;
  };

  SplunkWebApi.prototype.request = async function (method, path, query, body, signal) {
    var headers = { 'X-Requested-With': 'XMLHttpRequest', 'Accept': 'application/json' };
    var formKey = this.formKey ? this.formKey() : (this.doc ? csrfToken(this.doc) : null);
    if (formKey) headers['X-Splunk-Form-Key'] = formKey;
    var init = { method: method, headers: headers, credentials: 'same-origin', signal: signal };
    if (body) {
      headers['Content-Type'] = 'application/x-www-form-urlencoded';
      init.body = body.toString();
    }
    var resp;
    // After a Retry-After answer, every request of this export stays away, not only the one that was refused.
    if (this.pausedUntil && Date.now() < this.pausedUntil) await sleep(this.pausedUntil - Date.now(), signal);
    // An optional cap on requests per second, to be gentle on a shared search head.
    if (this.minGapMs > 0) {
      var slot = Math.max(Date.now(), this.nextSlot || 0);
      this.nextSlot = slot + this.minGapMs;
      if (slot > Date.now()) await sleep(slot - Date.now(), signal);
    }
    try {
      resp = await this.fetch(this._url(path, query), init);
    } catch (e) {
      if (isAbort(e)) throw e;
      var ne = new Error('Network error: ' + e.message);
      ne.retryable = true;
      throw ne;
    }
    var text;
    try {
      text = await resp.text();
    } catch (e) {
      if (isAbort(e)) throw e;
      // A body too large for one string (about 512 MB) cannot be retried as it is.
      if (e.name === 'RangeError' || /string longer|Invalid string length|out of memory|allocation/i.test(e.message)) {
        var big = new Error('The response is too large to read (' + e.message + ')');
        big.tooLarge = true;
        big.retryable = false;
        throw big;
      }
      throw e;
    }
    // Chromium returns an empty body, without an error, for a response over ~512 MB.
    if (resp.ok && resp.status === 200 && text === '' && method === 'GET') {
      var empty = new Error('Splunk returned an empty response');
      empty.tooLarge = true;
      empty.emptyBody = true;
      empty.retryable = false;
      throw empty;
    }
    var data = null;
    var badJson = false;
    try { data = text ? JSON.parse(text) : null; } catch (ignore) { badJson = true; }
    if (resp.ok && badJson) {
      // A 200 that is not JSON: a sign-in page (single sign-on session ended), a
      // proxy error page, or a cut-off answer. Never treat it as "no data".
      var html = /^\s*</.test(text);
      var bad = new Error(html
        ? 'Splunk answered with a web page instead of data (' + method + ' ' + path + '). If this keeps happening your sign-in has probably ended: sign in to Splunk again in another tab, then click Resume.'
        : 'Splunk sent an incomplete answer (' + method + ' ' + path + ').');
      bad.status = resp.status;
      bad.retryable = true;
      throw bad;
    }
    if (!resp.ok) {
      var msg = data && data.messages && data.messages.length ? data.messages.map(function (m) { return m.text; }).join('; ')
        : (text || '').replace(/<(script|style)[^>]*>[^]*?<\/\1>/gi, ' ').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 300);
      var err = new Error('HTTP ' + resp.status + ' ' + method + ' ' + path + ': ' + msg);
      err.status = resp.status;
      err.retryable = resp.status >= 500 || resp.status === 429;
      // 502/503/504 without a Splunk message come from the load balancer while Splunk
      // restarts or is unreachable: waited out like a lost connection.
      if ((resp.status === 502 || resp.status === 503 || resp.status === 504) && !(data && data.messages)) err.outage = true;
      if (err.retryable && /maximum number of concurrent|concurrency_limit|concurrent (historical|real-time)? ?search/i.test(msg)) err.busy = true;
      var ra = resp.headers && resp.headers.get && resp.headers.get('Retry-After');
      if (ra && /^\d+$/.test(String(ra).trim())) {
        err.retryAfterMs = Math.min(parseInt(ra, 10) * 1000, 5 * 60 * 1000);
        this.pausedUntil = Math.max(this.pausedUntil || 0, Date.now() + err.retryAfterMs);
      }
      if (resp.status === 401) {
        err.message = 'Your Splunk session has ended (HTTP 401). Sign in to Splunk again in another tab, then click Resume here. Everything up to the last completed file is saved.';
        err.sessionEnded = true;
      }
      throw err;
    }
    return data;
  };

  /** Resolve earliest/latest (relative or absolute) to epoch seconds via addinfo. */
  SplunkWebApi.prototype.resolveRange = async function (earliest, latest, signal) {
    var body = new URLSearchParams();
    body.set('search', '| makeresults | addinfo | table info_min_time info_max_time');
    body.set('exec_mode', 'oneshot');
    body.set('output_mode', 'json');
    if (earliest) body.set('earliest_time', earliest);
    if (latest) body.set('latest_time', latest);
    var data = await this.request('POST', 'search/jobs', new URLSearchParams({ output_mode: 'json' }), body, signal);
    var r = data && data.results && data.results[0];
    if (!r) throw new Error('Could not resolve time range');
    var min = parseFloat(r.info_min_time);
    var max = String(r.info_max_time) === '+Infinity' ? Date.now() / 1000 : parseFloat(r.info_max_time);
    return { min: min, max: max };
  };

  SplunkWebApi.prototype.dispatch = async function (o, signal) {
    var body = new URLSearchParams();
    body.set('search', o.search);
    body.set('exec_mode', 'normal');
    body.set('preview', 'false');
    body.set('timeout', String(o.ttl || 86400));
    if (o.maxCount) body.set('max_count', String(o.maxCount));
    if (o.earliest !== undefined && o.earliest !== null) body.set('earliest_time', formatEpoch(o.earliest));
    if (o.latest !== undefined && o.latest !== null) body.set('latest_time', formatEpoch(o.latest));
    if (o.allFields) body.set('rf', '*');
    if (o.searchMode) body.set('adhoc_search_level', o.searchMode);
    // custom.* values are kept on the job, so the app can find the jobs it created.
    if (o.custom) Object.keys(o.custom).forEach(function (k) { body.set('custom.' + k, String(o.custom[k])); });
    var data = await this.request('POST', 'search/jobs', new URLSearchParams({ output_mode: 'json' }), body, signal);
    if (!data || !data.sid) throw new Error('Dispatch returned no sid');
    return data.sid;
  };

  SplunkWebApi.prototype.getJob = async function (sid, signal) {
    var data = await this.request('GET', 'search/jobs/' + encodeURIComponent(sid), new URLSearchParams({ output_mode: 'json' }), null, signal);
    var c = data && data.entry && data.entry[0] && data.entry[0].content;
    if (!c) throw new Error('Job ' + sid + ' not found');
    return c;
  };

  SplunkWebApi.prototype.waitForJob = async function (sid, onTick, signal, log) {
    var delay = this.pollMs;
    for (;;) {
      var c = await retry(this.getJob.bind(this, sid, signal), { signal: signal, log: log, baseDelay: this.retryDelayMs, networkPatienceMs: this.networkPatienceMs });
      if (c.isFailed || c.dispatchState === 'FAILED') {
        var msgs = (c.messages && (c.messages.fatal || c.messages.error)) || [];
        var jf = new Error('Search job ' + sid + ' failed: ' + (Array.isArray(msgs) ? msgs.join('; ') : String(msgs)));
        jf.jobFailed = true;
        jf.retryable = false;
        throw jf;
      }
      if (c.isDone || c.dispatchState === 'DONE') return c;
      if (onTick) onTick(c);
      await sleep(delay, signal);
      delay = Math.min(delay * 1.5, 5000);
    }
  };

  SplunkWebApi.prototype.fetchPage = async function (sid, offset, count, fieldList, signal) {
    // Rows per request drop for the rest of the run once a page proves too
    // large for the browser to read (a response body over ~512 MB).
    var n = this.maxPage ? Math.min(count, this.maxPage) : count;
    var data;
    for (;;) {
      var q = new URLSearchParams({ output_mode: 'json_rows', offset: String(offset), count: String(n) });
      if (fieldList && fieldList.length) fieldList.forEach(function (f) { q.append('f', f); });
      try {
        data = await this.request('GET', 'search/jobs/' + encodeURIComponent(sid) + '/results', q, null, signal);
        break;
      } catch (e) {
        if (!e.tooLarge) throw e;
        if (n <= 1) {
          // A single row that cannot be read. An empty body is reported as "no rows", as before.
          if (e.emptyBody) { data = null; break; }
          var one = new Error('One event is too large for the browser to read (over about 500 MB), at row ' + offset + ' of job ' + sid + '. Exclude it from the search, or drop its large field with "| fields - <field>".');
          one.retryable = false;
          throw one;
        }
        n = Math.max(1, Math.floor(n / 2));
        if (!this.maxPage || n < this.maxPage) { this.maxPage = n; this.maxPageChanged = true; }
      }
    }
    var fields = ((data && data.fields) || []).map(function (f) { return typeof f === 'string' ? f : f.name; });
    return { fields: fields, rows: (data && data.rows) || [] };
  };

  /** Who is signed in: { username, roles }. */
  SplunkWebApi.prototype.currentContext = async function (signal) {
    var data = await this.request('GET', 'authentication/current-context', new URLSearchParams({ output_mode: 'json' }), null, signal);
    var c = (data && data.entry && data.entry[0] && data.entry[0].content) || {};
    return { username: c.username || '', roles: c.roles || [] };
  };

  /** A role's search limits: { jobs, diskMB }; null when the user may not read the role. */
  SplunkWebApi.prototype.roleLimits = async function (role, signal) {
    try {
      var data = await this.request('GET', 'authorization/roles/' + encodeURIComponent(role), new URLSearchParams({ output_mode: 'json' }), null, signal);
      var c = data.entry[0].content;
      // A role also gets the limits of the roles it inherits from (imported_*); the larger applies.
      var num = function (a, b) { var x = parseInt(a, 10), y = parseInt(b, 10); return isNaN(x) ? (isNaN(y) ? null : y) : isNaN(y) ? x : Math.max(x, y); };
      var cum = parseInt(c.cumulativeSrchJobsQuota, 10);
      return { jobs: num(c.srchJobsQuota, c.imported_srchJobsQuota), diskMB: num(c.srchDiskQuota, c.imported_srchDiskQuota), cumulative: isNaN(cum) || cum <= 0 ? null : cum };
    } catch (e) {
      if (isAbort(e)) throw e;
      return null;
    }
  };

  /** The time zone set in the user's Splunk preferences ('' = Splunk's default). */
  SplunkWebApi.prototype.userTimeZone = async function (signal) {
    var data = await this.request('GET', 'data/user-prefs/general', new URLSearchParams({ output_mode: 'json' }), null, signal);
    var c = (data && data.entry && data.entry[0] && data.entry[0].content) || {};
    return String(c.tz || '');
  };

  /** Saved searches and reports the user can see: [{ name, search, earliest, latest }]. */
  SplunkWebApi.prototype.savedSearches = async function (signal) {
    var data = await this.request('GET', 'saved/searches', new URLSearchParams({ output_mode: 'json', count: '0', search: 'disabled=0' }), null, signal);
    return ((data && data.entry) || []).map(function (e) {
      var c = e.content || {};
      return { name: e.name, search: c.search || '', earliest: c['dispatch.earliest_time'] || '', latest: c['dispatch.latest_time'] || '' };
    }).filter(function (x) { return x.search; }).sort(function (a, b) { return a.name.toLowerCase() < b.name.toLowerCase() ? -1 : 1; });
  };

  /** The most recent jobs of this user: [{ sid, custom }]. */
  SplunkWebApi.prototype.listJobs = async function (signal) {
    var data = await this.request('GET', 'search/jobs', new URLSearchParams({ output_mode: 'json', count: '300' }), null, signal);
    return ((data && data.entry) || []).map(function (e) {
      var c = e.content || {};
      var custom = c.custom || {};
      if (c['custom.large_export'] !== undefined) custom = { large_export: c['custom.large_export'] };
      return { sid: c.sid || e.name, custom: custom };
    });
  };

  /** Extend a job's lifetime (used while an export is paused). */
  SplunkWebApi.prototype.touchJob = async function (sid, signal) {
    var body = new URLSearchParams({ action: 'touch' });
    await this.request('POST', 'search/jobs/' + encodeURIComponent(sid) + '/control', new URLSearchParams({ output_mode: 'json' }), body, signal);
  };

  SplunkWebApi.prototype.deleteJob = async function (sid) {
    await this.request('DELETE', 'search/jobs/' + encodeURIComponent(sid), new URLSearchParams({ output_mode: 'json' }), null);
  };

  // ------------------------------------------------------------------
  // Checkpoint stores
  // ------------------------------------------------------------------

  /**
   * The resume checkpoint in localStorage. The list of finished files grows
   * with the export, so it is stored in blocks of PART_BLOCK files under their
   * own keys and only the block that changed is rewritten: saving stays cheap
   * however many files there are. The head key is written last, so a save
   * that is cut short leaves the previous checkpoint readable.
   */
  var PART_BLOCK = 500;
  function localStorageCheckpoints(storage) {
    var written = [];   // number of parts last written to each block
    var writtenId = null;
    function blockKey(i) { return CHECKPOINT_KEY + ':parts:' + i; }
    function removeBlocks(from) {
      var doomed = [];
      for (var i = 0; i < storage.length; i++) {
        var k = storage.key(i);
        if (k && k.indexOf(CHECKPOINT_KEY + ':parts:') === 0 && parseInt(k.slice(CHECKPOINT_KEY.length + 7), 10) >= from) doomed.push(k);
      }
      doomed.forEach(function (k) { storage.removeItem(k); });
    }
    return {
      load: function () {
        try {
          var head = JSON.parse(storage.getItem(CHECKPOINT_KEY));
          if (!head || head.partBlocks === undefined) return head;
          var parts = [];
          for (var i = 0; i < head.partBlocks; i++) parts = parts.concat(JSON.parse(storage.getItem(blockKey(i))));
          if (parts.length < head.partCount) return null;
          head.parts = parts.slice(0, head.partCount);
          delete head.partBlocks;
          delete head.partCount;
          return head;
        } catch (e) { return null; }
      },
      save: function (s) {
        var parts = s.parts || [];
        var id = (s.exportId || '') + '|' + (s.startedAt || '');
        // Another export, or a new page load: rewrite every block once (the old ones stay readable until the head is replaced).
        var fresh = id !== writtenId;
        if (fresh) { written = []; writtenId = id; }
        var blocks = Math.ceil(parts.length / PART_BLOCK);
        for (var i = 0; i < blocks; i++) {
          var n = Math.min(PART_BLOCK, parts.length - i * PART_BLOCK);
          if (written[i] === n && i < blocks - 1) continue;
          if (written[i] === n && n === PART_BLOCK) continue;
          storage.setItem(blockKey(i), JSON.stringify(parts.slice(i * PART_BLOCK, i * PART_BLOCK + n)));
          written[i] = n;
        }
        var head = {};
        Object.keys(s).forEach(function (k) { if (k !== 'parts') head[k] = s[k]; });
        head.partBlocks = blocks;
        head.partCount = parts.length;
        storage.setItem(CHECKPOINT_KEY, JSON.stringify(head));
        if (fresh || written.length > blocks) { written.length = blocks; removeBlocks(blocks); }
      },
      clear: function () { storage.removeItem(CHECKPOINT_KEY); removeBlocks(0); written = []; writtenId = null; }
    };
  }

  function memoryCheckpoints() {
    var v = null;
    return {
      load: function () { return v ? JSON.parse(v) : null; },
      save: function (s) { v = JSON.stringify(s); },
      clear: function () { v = null; }
    };
  }

  // ------------------------------------------------------------------
  // Export engine
  // ------------------------------------------------------------------

  var PAGE_MEMORY_FACTOR = 4;

  function newExportId() {
    var chars = 'abcdefghijklmnopqrstuvwxyz0123456789';
    var out = '';
    for (var i = 0; i < 12; i++) out += chars.charAt(Math.floor(Math.random() * chars.length));
    return out;
  }

  function auditComment(cfg, exportId) {
    return cfg.auditTag && exportId ? ' ```large_export:' + exportId + '```' : '';
  }

  /** Run a small transforming search and return all its rows: { fields, rows }. */
  async function runTable(api, o) {
    var sid = await retry(function () {
      return api.dispatch({ search: o.search, earliest: o.earliest, latest: o.latest, maxCount: o.maxCount || 50000, ttl: 600, custom: o.custom }, o.signal);
    }, o.rOpts);
    try {
      var job = await api.waitForJob(sid, o.onTick || null, o.signal, o.rOpts && o.rOpts.log);
      var total = parseInt(job.resultCount, 10) || 0;
      var fields = [];
      var rows = [];
      while (rows.length < total) {
        var at = rows.length;
        var page = await retry(function () { return api.fetchPage(sid, at, 50000, null, o.signal); }, o.rOpts);
        if (!page.rows.length) break;
        fields = page.fields;
        rows = rows.concat(page.rows);
      }
      return { fields: fields, rows: rows };
    } finally {
      api.deleteJob(sid).catch(function () {});
    }
  }

  /**
   * Count the events per time bucket with one search over the whole range.
   * Returns { span, buckets: [[epoch, count], ...] (oldest first), rows, maxBucket }.
   */
  async function precount(api, cfg, range, o) {
    var span = Math.max(cfg.minSliceSec || 60, Math.ceil((range.max - range.min) / 10000));
    var t = await runTable(api, {
      search: cfg.search + ' | bin _time span=' + span + 's | stats count by _time | rename _time as t | fields t count' + (o.tag || ''),
      earliest: range.min, latest: range.max, custom: o.custom, signal: o.signal, rOpts: o.rOpts, onTick: o.onTick
    });
    var ti = t.fields.indexOf('t'), ci = t.fields.indexOf('count');
    var buckets = [];
    var rows = 0, maxBucket = 0;
    t.rows.forEach(function (r) {
      var when = parseFloat(r[ti]), c = parseInt(r[ci], 10) || 0;
      if (!(when >= 0) || !c) return;
      buckets.push([when, c]);
      rows += c;
      if (c > maxBucket) maxBucket = c;
    });
    buckets.sort(function (a, b) { return a[0] - b[0]; });
    return { span: span, buckets: buckets, rows: rows, maxBucket: maxBucket };
  }

  /**
   * Turn bucket counts into slice boundaries [min, ..., max] so that each
   * slice holds about `target` events. A bucket that is over the target on
   * its own gets a slice to itself, as small as the buckets allow.
   */
  function planBoundaries(min, max, buckets, span, target) {
    var b = [min];
    var acc = 0;
    function cut(at) {
      if (at > b[b.length - 1] && at < max) { b.push(at); acc = 0; }
    }
    buckets.forEach(function (bk) {
      var start = Math.max(min, bk[0]);
      if (acc > 0 && acc + bk[1] > target) cut(start);
      acc += bk[1];
      if (bk[1] > target) cut(bk[0] + span);
    });
    b.push(max);
    return b;
  }

  /** Delete the jobs this export created that are still around (lost dispatch responses, crashes). */
  async function cleanupJobs(api, exportId, keepSid, log) {
    if (!exportId || !api.listJobs) return 0;
    var n = 0;
    try {
      var jobs = await withTimeout(api.listJobs(), 15000, 'Listing search jobs');
      var mine = jobs.filter(function (j) { return j.custom && j.custom.large_export === exportId && j.sid !== keepSid; });
      await withTimeout(Promise.all(mine.map(function (j) { return api.deleteJob(j.sid).then(function () { n++; }, function () {}); })), 15000, 'Deleting search jobs');
      if (n && log) log('info', 'Removed ' + n + ' leftover search job(s) of this export.');
    } catch (ignore) { /* best effort: leftovers expire by themselves */ }
    return n;
  }

  /**
   * What an export would be: { rows, bytesPerRow, bytes, slices, files, maxBucket, span, range }.
   * One counting search over the range, plus a sample of up to 1,000 rows to measure the row size.
   */
  async function estimateExport(ctx) {
    var api = ctx.api, signal = ctx.signal;
    var cfg = normalizeConfig(ctx.config);
    var rOpts = { signal: signal, log: ctx.log, baseDelay: ctx.retryDelayMs, networkPatienceMs: ctx.networkPatienceMs };
    if (cfg.sid) throw new Error('Estimates need a search, not an existing job.');
    if (looksTransforming(cfg.search)) throw new Error('Estimates work for event searches; this search has a transforming command.');
    var range = await retry(function () { return api.resolveRange(cfg.earliest, cfg.latest, signal); }, rOpts);
    if (!(range.min > 0)) throw new Error('The time range must have a bounded earliest time (got "all time"). Set Earliest, e.g. -30d@d.');
    var pre = await precount(api, cfg, range, { signal: signal, rOpts: rOpts, onTick: ctx.onTick });
    var out = { rows: pre.rows, maxBucket: pre.maxBucket, span: pre.span, range: range, bytesPerRow: 0, bytes: 0, files: 0 };
    out.slices = cfg.autoSlice ? planBoundaries(range.min, range.max, pre.buckets, pre.span, cfg.targetRows).length - 1
      : (cfg.sliceSec > 0 ? Math.ceil((range.max - range.min) / cfg.sliceSec) : 1);
    if (pre.rows) {
      // Sample the busiest bucket: it is the least likely to be empty or unusual.
      var busiest = pre.buckets.reduce(function (a, b) { return b[1] > a[1] ? b : a; });
      var sid = await retry(function () {
        return api.dispatch({ search: cfg.search, earliest: Math.max(range.min, busiest[0]), latest: Math.min(range.max, busiest[0] + pre.span), maxCount: 1000, allFields: cfg.allFields, searchMode: cfg.searchMode, ttl: 600 }, signal);
      }, rOpts);
      try {
        await api.waitForJob(sid, null, signal, ctx.log);
        var page = await retry(function () { return api.fetchPage(sid, 0, 1000, cfg.fieldList, signal); }, rOpts);
        if (page.rows.length) {
          var counter = { open: async function () { return { write: function () {}, close: function () {}, abort: function () {} }; } };
          var pm = new PartManager({ sinkFactory: counter, prefix: 'estimate', format: cfg.format, gzip: false, dropInternal: cfg.dropInternal, fieldList: cfg.fieldList });
          await pm.addPage(page.fields, page.rows, function () { return {}; });
          out.bytesPerRow = pm.lastPageBytes / page.rows.length;
        }
      } finally {
        api.deleteJob(sid).catch(function () {});
      }
    }
    out.bytes = Math.round(out.rows * out.bytesPerRow);
    var bySize = cfg.maxBytes ? Math.ceil(out.bytes / cfg.maxBytes) : 1;
    var byRows = cfg.maxRows ? Math.ceil(out.rows / cfg.maxRows) : 1;
    out.files = out.rows ? Math.max(1, bySize, byRows) : 0;
    return out;
  }

  var DEFAULTS = {
    app: 'search',
    sliceSec: 3600,
    minSliceSec: 60,
    parallel: 2,
    pageSize: 50000,
    pageParallel: 4,
    pageMemoryMB: 400,
    maxCount: 5000000,
    format: 'csv',
    gzip: true,
    maxRows: 0,
    maxBytes: 1024 * 1024 * 1024,
    dropInternal: true,
    allFields: false,
    fieldList: [],
    ttl: 86400,
    order: 'newest',      // 'newest' | 'oldest' (adds | reverse) | 'mixed' (slices oldest first, rows as Splunk returns them)
    searchMode: '',       // adhoc_search_level: '' (Splunk's default) | 'fast' | 'smart' | 'verbose'
    hash: true,           // SHA-256 of every file in the manifest
    auditTag: true,       // append a ```large_export:<id>``` comment so the searches can be found in _audit
    countCheck: false,    // run "<search> | stats count" per slice and compare
    autoSlice: false,     // count events first and size the slices from that
    targetRows: 200000,   // rows per slice aimed for by autoSlice
    bom: false,           // CSV/TSV: start each file with a UTF-8 byte order mark (for Excel)
    timeFormat: 'iso',    // _time as Splunk returns it ('iso') or as epoch seconds ('epoch')
    resumeFile: true,     // keep <prefix>_resume.json in the folder while the export is unfinished
    maxRequestsPerSec: 0, // cap on requests to Splunk per second (0 = no cap)
    exportedBy: ''        // shown in <prefix>_summary.txt
  };

  function normalizeConfig(cfg) {
    var out = {};
    Object.keys(DEFAULTS).forEach(function (k) { out[k] = DEFAULTS[k]; });
    Object.keys(cfg || {}).forEach(function (k) { if (cfg[k] !== undefined) out[k] = cfg[k]; });
    if (!out.sid) out.search = normalizeSearch(out.search);
    if (!out.prefix) out.prefix = 'export_' + new Date().toISOString().replace(/[-:]/g, '').replace(/\..*$/, '').replace('T', '_');
    out.prefix = String(out.prefix).replace(/[^A-Za-z0-9._-]+/g, '_');
    out.parallel = Math.max(1, Math.min(8, out.parallel | 0));
    out.pageSize = Math.max(1, out.pageSize | 0);
    out.pageParallel = Math.max(1, Math.min(6, out.pageParallel | 0));
    if (['newest', 'oldest', 'mixed'].indexOf(out.order) < 0) out.order = 'newest';
    if (['csv', 'tsv', 'jsonl', 'raw'].indexOf(out.format) < 0) out.format = 'csv';
    out.timeFormat = out.timeFormat === 'epoch' ? 'epoch' : 'iso';
    out.targetRows = Math.max(100, out.targetRows | 0);
    return out;
  }

  /**
   * Before an export: who is signed in and what their roles allow.
   * Returns { username, roles, jobs, diskMB, parallel, notes: [[level, text]] };
   * `parallel` is cfg.parallel, lowered if the roles allow fewer concurrent
   * searches. Best effort: anything Splunk will not tell is left null.
   */
  async function preflight(api, cfg, signal) {
    var out = { username: '', roles: [], jobs: null, diskMB: null, parallel: cfg.parallel, notes: [] };
    try {
      var who = await api.currentContext(signal);
      out.username = who.username;
      out.roles = who.roles;
      var limits = await Promise.all(who.roles.map(function (r) { return api.roleLimits(r, signal); }));
      // With several roles Splunk applies the most generous limit.
      limits.forEach(function (l) {
        if (!l) return;
        if (l.jobs !== null) out.jobs = Math.max(out.jobs === null ? 0 : out.jobs, l.jobs);
        if (l.diskMB !== null) out.diskMB = Math.max(out.diskMB === null ? 0 : out.diskMB, l.diskMB);
        if (l.cumulative) out.cumulative = Math.max(out.cumulative || 0, l.cumulative);
      });
    } catch (e) {
      if (isAbort(e)) throw e;
      return out;
    }
    if (out.jobs === null) return out;
    out.notes.push(['info', 'Signed in as ' + out.username + '. Your role allows ' + out.jobs + ' concurrent search(es)' + (out.diskMB !== null ? ' and ' + out.diskMB.toLocaleString() + ' MB of search results on disk' : '') + '.']);
    if (out.cumulative) out.notes.push(['info', 'Your role also has a limit of ' + out.cumulative + ' concurrent search(es) shared by everyone with that role, so searches may have to wait when colleagues are busy; the export waits by itself.']);
    if (out.jobs > 0 && !cfg.sid) {
      var per = cfg.countCheck ? 2 : 1;   // the count check runs a second search per slice
      var allowed = Math.max(1, Math.floor((out.jobs - (out.jobs >= 3 ? 1 : 0)) / per));   // one slot is left for your other searches
      if (cfg.parallel > allowed) {
        out.parallel = allowed;
        out.notes.push(['warn', 'Parallel jobs lowered from ' + cfg.parallel + ' to ' + allowed + ' to stay within that limit' + (cfg.countCheck ? ' (the count check doubles the searches)' : '') + '.']);
      }
    }
    return out;
  }

  /** The fields found in a sample of the search's results: [{ field, count }], most common first. */
  async function sampleFields(api, cfg, o) {
    o = o || {};
    var range = await api.resolveRange(cfg.earliest, cfg.latest, o.signal);
    // 200 results from each fifth of the range, so fields that only occur in
    // older data are found too (one sample of the newest 1,000 would miss them).
    var parts = range.min > 0 && range.max - range.min >= 5 ? SAMPLE_PARTS : 1;
    var step = (range.max - range.min) / parts;
    var per = Math.ceil(SAMPLE_ROWS / parts);
    var counts = {};
    for (var i = 0; i < parts; i++) {
      var lo = range.min > 0 ? range.min + Math.floor(i * step) : undefined;
      var hi = i === parts - 1 ? range.max : range.min + Math.floor((i + 1) * step);
      var t = await runTable(api, {
        search: normalizeSearch(cfg.search) + ' | head ' + per + ' | fieldsummary maxvals=0 | fields field count',
        earliest: lo, latest: hi, maxCount: 10000, signal: o.signal, rOpts: o.rOpts
      });
      var fi = t.fields.indexOf('field'), ci = t.fields.indexOf('count');
      t.rows.forEach(function (r) { var f = String(r[fi]); counts[f] = (counts[f] || 0) + (parseInt(r[ci], 10) || 0); });
    }
    return Object.keys(counts).map(function (f) { return { field: f, count: counts[f] }; })
      .sort(function (a, b) { return b.count - a.count || (a.field < b.field ? -1 : 1); });
  }

  /**
   * Run (or resume) an export.
   * ctx: { api, sinkFactory, config, checkpoints, resumeFrom?, signal?, log?(level,msg),
   *        onProgress?(p), retryDelayMs?, ioTimeoutMs? }
   * Resolves with the manifest object.
   *
   * Slices are generated lazily from a time grid (min, max, step). Only a
   * small window of upcoming slices exists at any time, so memory and the
   * checkpoint stay small even for a year of 1-minute slices. When a job is
   * truncated, the head slice is replaced by its two halves.
   */
  async function runExport(ctx) {
    var api = ctx.api;
    var rateCfg = (ctx.resumeFrom && ctx.resumeFrom.config) || ctx.config || {};
    if (rateCfg.maxRequestsPerSec > 0) api.minGapMs = 1000 / rateCfg.maxRequestsPerSec;
    var userLog = ctx.log || function () {};
    var logLines = ctx.writeLog ? [] : null;
    var runStamp = new Date().toISOString().replace(/[-:]/g, '').replace(/\..*$/, '').replace('T', '_');
    var log = function (level, msg) {
      if (logLines && logLines.length < 50000) logLines.push(new Date().toISOString() + ' ' + String(level).toUpperCase() + ' ' + msg);
      userLog(level, msg);
    };
    var progress = ctx.onProgress || function () {};
    var checkpoints = ctx.checkpoints || memoryCheckpoints();
    var signal = ctx.signal;
    var parallelNow = 0;   // set once the configuration is known
    var rOpts = {
      signal: signal, log: log, baseDelay: ctx.retryDelayMs, networkPatienceMs: ctx.networkPatienceMs,
      // Splunk refused a search because too many are running: ask for fewer at a time from now on.
      onBusy: function () {
        if (parallelNow > 1) {
          parallelNow--;
          log('warn', 'Splunk is at its concurrent search limit, so parallel jobs are lowered to ' + parallelNow + ' for the rest of this run.');
        }
      }
    };
    var state;

    function checkAbort() { if (signal && signal.aborted) throw abortError(); }

    if (ctx.resumeFrom) {
      if (ctx.resumeFrom.version !== CHECKPOINT_VERSION) throw new Error('This checkpoint was written by an incompatible version of the app; discard it and start again.');
      state = JSON.parse(JSON.stringify(ctx.resumeFrom));
      log('info', 'Resuming export "' + state.config.prefix + '": ' + state.slicesDone + ' slice(s) done, row offset ' + state.resume.offset + ', next file #' + (state.parts.length + 1));
    } else {
      var cfg = normalizeConfig(ctx.config);
      state = {
        version: CHECKPOINT_VERSION, tool: 'large_export', toolVersion: VERSION, exportId: newExportId(),
        config: cfg, grid: null, gridNext: 0, window: [],
        resume: { offset: 0, sid: null },
        parts: [], warnings: [], warningCount: 0, slicesDone: 0,
        startedAt: new Date().toISOString()
      };
      if (cfg.sid) {
        state.window = [{ existingSid: cfg.sid }];
        log('info', 'Exporting results of existing job ' + cfg.sid);
      } else {
        var range = await retry(function () { return api.resolveRange(cfg.earliest, cfg.latest, signal); }, rOpts);
        if (!(range.min > 0)) throw new Error('The time range must have a bounded earliest time (got "all time"). Set Earliest, e.g. -30d@d.');
        if (!(range.max > range.min)) throw new Error('Empty time range (earliest >= latest)');
        state.grid = { min: range.min, max: range.max, step: cfg.sliceSec > 0 ? cfg.sliceSec : 0 };
        state.gridNext = cfg.order === 'newest' ? range.max : range.min;
        var n = state.grid.step ? Math.ceil((range.max - range.min) / state.grid.step) : 1;
        if (cfg.autoSlice && !looksTransforming(cfg.search)) {
          log('info', 'Counting events to size the slices...');
          var pre = await precount(api, cfg, range, { signal: signal, rOpts: rOpts, tag: auditComment(cfg, state.exportId), custom: { large_export: state.exportId } });
          state.plan = planBoundaries(range.min, range.max, pre.buckets, pre.span, cfg.targetRows);
          state.planPos = 0;
          state.planned = { rows: pre.rows, maxBucket: pre.maxBucket, span: pre.span };
          n = state.plan.length - 1;
          log('info', 'Found ' + pre.rows.toLocaleString() + ' events; planned slices of about ' + cfg.targetRows.toLocaleString() + ' rows.');
          if (cfg.maxCount > 0 && pre.maxBucket > cfg.maxCount) {
            log('warn', 'At least one ' + formatDuration(pre.span) + ' period holds ' + pre.maxBucket.toLocaleString() + ' events, more than max_count (' + cfg.maxCount.toLocaleString() + '). Raise max_count or narrow the search, or those periods will be truncated.');
          }
        }
        log('info', 'Time range ' + new Date(range.min * 1000).toISOString() + ' -> ' + new Date(range.max * 1000).toISOString() + ' split into ' + n.toLocaleString() + ' slice(s)');
        if (n > 1 && looksTransforming(cfg.search)) {
          log('warn', 'The search looks like it contains a transforming/ordering command. Each time slice is a separate search, so stats/sort/dedup/head results are computed per slice. Set Slice size to 0 if you need one global result.');
        }
      }
    }

    var cfg2 = state.config;
    parallelNow = cfg2.parallel;
    if (cfg2.maxRequestsPerSec > 0) {
      log('info', 'At most ' + cfg2.maxRequestsPerSec + ' request(s) per second are sent to Splunk.');
    }
    // Checkpoints written before 1.4 have no order: they keep the old behaviour.
    var order = cfg2.order || 'mixed';
    var desc = order === 'newest';
    var custom = state.exportId ? { large_export: state.exportId } : null;
    var tag = auditComment(cfg2, state.exportId);
    var eventSearch = cfg2.sid ? null : cfg2.search + (order === 'oldest' ? ' | reverse' : '') + tag;
    var canCount = !!cfg2.countCheck && !cfg2.sid && !looksTransforming(cfg2.search);
    var countChecks = { run: 0, mismatches: 0 };
    var grid = state.grid;
    var win = state.window;          // upcoming slices; win[0] is the current one
    var committedRows = 0, committedBytes = 0;
    state.parts.forEach(function (p) { committedRows += p[0]; committedBytes += p[1]; });
    var startTime = Date.now();
    var rowsThisRun = 0;
    var checkpointBroken = false;
    var startFraction = null;

    function warn(msg) {
      state.warningCount++;
      if (state.warnings.length < 500) state.warnings.push(msg);
      log('warn', msg);
    }
    /** A warning about one slice: the slice is also listed, so it can be exported again on its own. */
    function warnSlice(sl, msg) {
      warn(msg);
      if (!sl || sl.existingSid) return;
      var ws = state.warnSlices || (state.warnSlices = []);
      var last = ws[ws.length - 1];
      if (last && last[0] === sl.earliest && last[1] === sl.latest) return;
      if (ws.length < 1000) ws.push([sl.earliest, sl.latest]);
    }

    function nextGridSlice() {
      if (!grid) return null;
      if (state.plan) {
        var last = state.plan.length - 1;
        if (state.planPos >= last) return null;
        var i = desc ? last - 1 - state.planPos : state.planPos;
        state.planPos++;
        return { earliest: state.plan[i], latest: state.plan[i + 1] };
      }
      if (desc) {
        if (state.gridNext <= grid.min) return null;
        var hi = state.gridNext;
        state.gridNext = grid.step ? Math.max(grid.min, hi - grid.step) : grid.min;
        return { earliest: state.gridNext, latest: hi };
      }
      if (state.gridNext >= grid.max) return null;
      var e = state.gridNext;
      var l = grid.step ? Math.min(grid.max, e + grid.step) : grid.max;
      state.gridNext = l;
      return { earliest: e, latest: l };
    }

    function fill() {
      while (win.length < parallelNow) {
        var s = nextGridSlice();
        if (!s) break;
        win.push(s);
      }
    }

    // The checkpoint is also kept as <prefix>_resume.json in the export folder
    // (folder mode only), so an export can be resumed from another browser or
    // computer, after site data was cleared, or when browser storage is full.
    // It is written at most every RESUME_FILE_MS, and when the export stops.
    var resumeName = cfg2.prefix + '_resume.json';
    var canResumeFile = cfg2.resumeFile !== false && ctx.sinkFactory.kind !== 'download' && ctx.sinkFactory.kind !== 'memory-noresume';
    var resumeFileAt = 0, resumeFileBusy = null, resumeFileBroken = false, resumeFileCost = RESUME_FILE_MS / 20;
    function writeResumeFile(force) {
      if (!canResumeFile || resumeFileBroken) return Promise.resolve();
      var now = Date.now();
      // Written often while that is cheap: the gap is 20 times what the last write took, between 1 and 30 seconds.
      var gap = ctx.resumeFileMs !== undefined ? ctx.resumeFileMs : Math.min(RESUME_FILE_MS, Math.max(RESUME_FILE_MIN_MS, resumeFileCost * 20));
      if (!force && now - resumeFileAt < gap) return Promise.resolve();
      if (resumeFileBusy) return force ? resumeFileBusy.then(function () { return writeResumeFile(true); }) : resumeFileBusy;
      resumeFileAt = now;
      var text = JSON.stringify(state);
      resumeFileBusy = withTimeout((async function () {
        var t0 = Date.now();
        var rs = await ctx.sinkFactory.open(resumeName);
        await rs.write(new TextEncoder().encode(text));
        await rs.close();
        resumeFileCost = Date.now() - t0;
      })(), 30000, 'Writing the resume file').catch(function (e) {
        if (!resumeFileBroken) log('warn', 'Could not write ' + resumeName + ' (' + e.message + '). The export continues; Resume in this browser still works.');
        resumeFileBroken = true;
      }).then(function () { resumeFileBusy = null; });
      return resumeFileBusy;
    }

    function saveCheckpoint() {
      writeResumeFile(false);
      if (checkpointBroken) return;   // storage is full: trying again for every file only costs time
      try {
        checkpoints.save(state);
      } catch (e) {
        if (!checkpointBroken) {
          checkpointBroken = true;
          warn('Could not save the resume checkpoint in the browser (' + e.message + '). The export continues. ' +
            (canResumeFile ? 'If it is interrupted, use "Resume from a folder": ' + resumeName + ' in the export folder is kept up to date.' : 'It cannot be resumed if interrupted.'));
        }
      }
    }

    var pm = new PartManager({
      sinkFactory: ctx.sinkFactory,
      prefix: cfg2.prefix,
      format: cfg2.format,
      gzip: cfg2.gzip,
      maxRows: cfg2.maxRows,
      maxBytes: cfg2.maxBytes,
      dropInternal: cfg2.dropInternal,
      fieldList: cfg2.fieldList,
      ioTimeoutMs: ctx.ioTimeoutMs,
      hash: cfg2.hash,
      bom: cfg2.bom,
      timeFormat: cfg2.timeFormat,
      startIndex: state.parts.length + 1,
      onClose: function (info, pos) {
        state.parts.push(info.sha256 ? [info.rows, info.bytes_uncompressed, info.bytes, info.sha256] : [info.rows, info.bytes_uncompressed]);
        state.resume = { offset: pos.offset, sid: pos.sid };
        committedRows += info.rows;
        committedBytes += info.bytes_uncompressed;
        saveCheckpoint();
        log('info', 'Wrote ' + info.file + ' (' + info.rows.toLocaleString() + ' rows, ' + formatBytes(info.bytes_uncompressed) + ' uncompressed)');
      }
    });

    function emitProgress(extra) {
      var openRows = pm.current ? pm.current.rows : 0;
      var openBytes = pm.current ? pm.current.bytes : 0;
      var elapsed = (Date.now() - startTime) / 1000;
      var cur = win[0];
      var fraction = 1;
      if (grid && cur && !cur.existingSid) {
        var within = extra && extra.sliceTotal ? (extra.sliceRows || 0) / extra.sliceTotal : 0;
        fraction = (desc ? grid.max - cur.latest + within * (cur.latest - cur.earliest)
          : cur.earliest - grid.min + within * (cur.latest - cur.earliest)) / (grid.max - grid.min);
      } else if (cur && extra && extra.sliceTotal) {
        fraction = (extra.sliceRows || 0) / extra.sliceTotal;
      } else if (cur) {
        fraction = 0;
      }
      var remaining = !grid ? 0 : state.plan ? state.plan.length - 1 - state.planPos
        : !grid.step ? 0 : Math.ceil(Math.max(0, desc ? state.gridNext - grid.min : grid.max - state.gridNext) / grid.step);
      var p = {
        fraction: Math.max(0, Math.min(1, fraction)),
        slicesDone: state.slicesDone,
        slicesTotal: state.slicesDone + win.length + remaining,
        rows: committedRows + openRows, bytes: committedBytes + openBytes,
        parts: state.parts.length + (pm.current ? 1 : 0),
        rowsPerSec: elapsed > 0 ? rowsThisRun / elapsed : 0
      };
      if (startFraction === null) startFraction = p.fraction;
      var gained = p.fraction - startFraction;
      p.etaSec = gained > 0.002 && elapsed > 5 ? elapsed * (1 - p.fraction) / gained : null;
      if (extra) Object.keys(extra).forEach(function (k) { p[k] = extra[k]; });
      progress(p);
    }

    async function dispatchSlice(slice) {
      // A job that ends FAILED (search process died, search head restarted) is run again.
      for (var attempt = 1; ; attempt++) {
        try {
          return await dispatchSliceOnce(slice);
        } catch (e) {
          // 404 while waiting: the job is gone (search head restarted, job deleted).
          var gone = e.status === 404 && e.whileWaiting;
          if (!(e.jobFailed || gone) || attempt >= 5) throw e;
          log('warn', (gone ? 'The search job disappeared before it finished (' + e.message + ').' : e.message) + ' Running the slice again (attempt ' + (attempt + 1) + ' of 5).');
          await sleep(ctx.retryDelayMs === undefined ? 2000 : ctx.retryDelayMs, signal);
        }
      }
    }

    async function dispatchSliceOnce(slice) {
      var sid = await retry(function () {
        return api.dispatch({ search: eventSearch, earliest: slice.earliest, latest: slice.latest, maxCount: cfg2.maxCount, allFields: cfg2.allFields, ttl: cfg2.ttl, searchMode: cfg2.searchMode, custom: custom }, signal);
      }, rOpts);
      try {
        var job = await api.waitForJob(sid, function (c) {
          if (slice === win[0]) emitProgress({ phase: 'searching', jobProgress: c.doneProgress });
        }, signal, log);
        return { sid: sid, job: job, owned: true, reused: false };
      } catch (e) {
        if (e.status === 404) e.whileWaiting = true;
        else api.deleteJob(sid).catch(function () {});
        throw e;
      }
    }

    async function acquire(slice, reuseSid) {
      if (slice.existingSid) {
        var j0 = await api.waitForJob(slice.existingSid, null, signal, log);
        return { sid: slice.existingSid, job: j0, owned: false, reused: true };
      }
      if (reuseSid) {
        try {
          var j1 = await api.getJob(reuseSid, signal);
          if (j1.isDone || j1.dispatchState === 'DONE') return { sid: reuseSid, job: j1, owned: true, reused: true };
        } catch (e) {
          if (isAbort(e)) throw e;
        }
      }
      return dispatchSlice(slice);
    }

    var inflight = new Map();
    var inAddPage = false;
    var cursor = { offset: state.resume.offset, sid: state.resume.sid };
    // Checkpoint right away, so a failure before the first file is saved can
    // still be resumed (without re-resolving the time range).
    if (!ctx.resumeFrom) saveCheckpoint();

    function launch(slice, reuseSid) {
      if (inflight.has(slice)) return;
      var p = acquire(slice, reuseSid);
      p.then(function (r) { settled.set(slice, r); }, function () {});
      inflight.set(slice, p);
    }
    var settled = new Map();   // slice -> its finished job, once known (for fetching its first pages early)

    var pages = new Map(); // offset -> promise of a results page of the current job
    var narrowed = false;
    // Rows per request. The first request of a run is a small probe; after
    // every page the size is set so that a page is about PAGE_TARGET_BYTES,
    // never more than the configured "Rows per request". Large events
    // therefore never produce a page too big for the browser to read.
    var pageRows = Math.min(cfg2.pageSize, PROBE_ROWS);
    var pageRowsLogged = false;
    // The page length the server returns for a request of pageRows, once seen
    // (0 = not known yet). It lets the first pages of a slice be requested together.
    var fullLen = 0;
    // Results pages of the next slice's job, requested while the current slice
    // finishes, so the downloads do not stall at every slice boundary.
    var nextPages = { sid: null, pages: new Map(), next: 0 };
    // Requests in flight; lowered for wide rows to keep memory down. Kept for the whole run.
    var aheadLimit = cfg2.pageParallel;
    function requestPage(sid, offset) {
      var count = pageRows;
      var p = retry(function () { return api.fetchPage(sid, offset, count, cfg2.fieldList, signal); }, rOpts);
      p.catch(function () {});
      return p;
    }
    /** Request the first pages of `slice`'s job with the slots the current slice leaves free. */
    function prefetchNext(slice) {
      var r = slice && settled.get(slice);
      if (!r || !r.sid || !fullLen) return;
      var n = parseInt(r.job.resultCount, 10) || 0;
      var fin = r.job.isFinalized === true || r.job.isFinalized === 1 || r.job.isFinalized === '1';
      // A truncated job is split and re-run, so its pages would be wasted.
      if (!slice.existingSid && (fin || (cfg2.maxCount > 0 && n >= cfg2.maxCount))) return;
      if (nextPages.sid !== r.sid) nextPages = { sid: r.sid, pages: new Map(), next: 0 };
      while (nextPages.next < n && pages.size + nextPages.pages.size < aheadLimit) {
        nextPages.pages.set(nextPages.next, requestPage(r.sid, nextPages.next));
        nextPages.next += fullLen;
      }
    }

    /** One log file per run (a resumed export adds another), so nothing is overwritten. */
    async function writeLogFile() {
      if (!logLines) return;
      try {
        await withTimeout((async function () {
          var ls = await ctx.sinkFactory.open(cfg2.prefix + '_log_' + runStamp + '.txt');
          await ls.write(new TextEncoder().encode(logLines.join('\n') + '\n'));
          await ls.close();
        })(), 15000, 'Writing the log file');
      } catch (ignore) { /* the log is a convenience */ }
    }

    function sliceLabel(s) {
      if (s.existingSid) return 'job ' + s.existingSid;
      return 'slice ' + (state.slicesDone + 1) + ' [' + new Date(s.earliest * 1000).toISOString() + ' .. ' + new Date(s.latest * 1000).toISOString() + ')';
    }

    try {
      var skip = cursor.offset;
      var reuseSid = cursor.sid;
      fill();
      while (win.length) {
        checkAbort();
        launch(win[0], reuseSid);
        for (var k = 1; k < Math.min(win.length, parallelNow); k++) launch(win[k], null);

        var s = win[0];
        emitProgress({ phase: 'searching' });
        var res;
        try { res = await inflight.get(s); } finally { inflight.delete(s); settled.delete(s); }
        checkAbort();

        var job = res.job;
        var total = parseInt(job.resultCount, 10) || 0;
        var finalized = job.isFinalized === true || job.isFinalized === 1 || job.isFinalized === '1';
        var truncated = finalized || (cfg2.maxCount > 0 && total >= cfg2.maxCount);
        var label = sliceLabel(s);

        if (truncated && !s.existingSid && skip === 0 && (s.latest - s.earliest) / 2 >= cfg2.minSliceSec) {
          var mid = s.earliest + Math.floor((s.latest - s.earliest) / 2);
          log('warn', label + ' hit the result limit (' + total.toLocaleString() + ' results' + (finalized ? ', finalized' : '') + '); splitting it in two and retrying');
          if (res.owned) api.deleteJob(res.sid).catch(function () {});
          var older = { earliest: s.earliest, latest: mid }, newer = { earliest: mid, latest: s.latest };
          if (desc) win.splice(0, 1, newer, older); else win.splice(0, 1, older, newer);
          reuseSid = null;
          continue;
        }
        if (truncated) warnSlice(s, label + ' may be truncated (' + total.toLocaleString() + ' results, max_count=' + cfg2.maxCount + ', finalized=' + finalized + '). Use a smaller slice or raise max_count.');
        if (skip > 0 && !res.reused) {
          warnSlice(s, label + ': the original job expired, so the slice was re-run and its first ' + skip.toLocaleString() + ' rows skipped. This is exact only if the search returns rows in a stable order.');
        }

        log('info', label + ': ' + total.toLocaleString() + ' results' + (skip ? ' (resuming at row ' + skip.toLocaleString() + ')' : ''));
        // Independent count of the slice, running while its rows download.
        var counting = null;
        if (canCount && !truncated) {
          counting = runTable(api, { search: cfg2.search + ' | stats count' + tag, earliest: s.earliest, latest: s.latest, maxCount: 1, custom: custom, signal: signal, rOpts: rOpts })
            .then(function (t) { return t.rows.length ? parseInt(t.rows[0][t.fields.indexOf('count')], 10) : 0; });
          counting.catch(function () {});
        }
        var complete = true;
        var offset = skip;
        var recoveries = 0, recoveriesTotal = 0;
        cursor = { offset: offset, sid: res.sid };
        // Result pages are requested ahead (up to pageParallel in flight) and
        // consumed in order. The step between requests is the size of the
        // pages actually received, since the server may cap `count`.
        var pageLen = fullLen;
        pages.clear();
        if (nextPages.sid === res.sid) nextPages.pages.forEach(function (v, k) { pages.set(k, v); });
        nextPages = { sid: null, pages: new Map(), next: 0 };
        while (offset < total) {
          checkAbort();
          if (!pages.has(offset)) { pages.clear(); pages.set(offset, requestPage(res.sid, offset)); }
          var lastAhead = offset;
          for (var a = 1; pageLen && a < aheadLimit; a++) {
            var ahead = offset + a * pageLen;
            if (ahead >= total) break;
            lastAhead = ahead;
            if (!pages.has(ahead)) pages.set(ahead, requestPage(res.sid, ahead));
          }
          // The rest of this slice is requested: spare slots go to the next slice's job.
          if (pageLen && lastAhead + pageLen >= total) prefetchNext(win[1]);
          var page;
          try {
            var pending = pages.get(offset);
            pages.delete(offset);
            page = await pending;
          } catch (e) {
            pages.clear();
            // The job disappeared (TTL expiry, deleted by an admin, search head
            // restart). Re-run the slice and carry on from the same row.
            // Gives up after 3 times in a row without a row saved in between, or 20 in all.
            if (e.status !== 404 || !res.owned || recoveries >= 3 || recoveriesTotal >= 20) throw e;
            recoveries++;
            recoveriesTotal++;
            warnSlice(s, label + ': the search job disappeared at row ' + offset.toLocaleString() + ' (' + e.message + '); re-running the slice and skipping the rows already written. This is exact only if the search returns rows in a stable order.');
            res = await dispatchSlice(s);
            var newTotal = parseInt(res.job.resultCount, 10) || 0;
            if (newTotal !== total) warnSlice(s, label + ': the re-run returned ' + newTotal.toLocaleString() + ' results instead of ' + total.toLocaleString() + '.');
            total = newTotal;
            cursor = { offset: offset, sid: res.sid };
            continue;
          }
          if (api.maxPageChanged) {
            api.maxPageChanged = false;
            log('warn', 'A page of results was too large for the browser to read (over about 500 MB), so rows per request are now ' + api.maxPage.toLocaleString() + '. Set a smaller "Rows per request" to avoid the wasted downloads.');
          }
          if (!page.rows.length) {
            warnSlice(s, label + ': Splunk returned no rows at offset ' + offset + ' of ' + total + ' (an empty response; a single event over about 500 MB also causes this); continuing with next slice');
            complete = false;
            break;
          }
          if (page.rows.length !== pageLen) { pageLen = page.rows.length; pages.clear(); }
          else if (offset + page.rows.length < total) fullLen = pageLen;   // a full page, as expected
          var base = offset;
          var sid = res.sid;
          inAddPage = true;
          await pm.addPage(page.fields, page.rows, function (r) { return { offset: base + r, sid: sid }; });
          inAddPage = false;
          recoveries = 0;
          // A page waiting in memory costs several times its output size (JSON
          // text plus parsed values), so wide rows get fewer requests in flight.
          var fit = Math.max(1, Math.floor(cfg2.pageMemoryMB * 1048576 / (PAGE_MEMORY_FACTOR * Math.max(1, pm.lastPageBytes))));
          if (fit < aheadLimit) {
            aheadLimit = fit;
            if (!narrowed) log('info', 'Rows are large (' + formatBytes(pm.lastPageBytes / page.rows.length) + ' each), so result pages in flight are limited to ' + fit + ' to keep memory down.');
            narrowed = true;
          }
          var rowBytes = Math.max(1, pm.lastPageBytes / page.rows.length);
          var want = Math.max(1, Math.min(cfg2.pageSize, Math.floor(PAGE_TARGET_BYTES / rowBytes)));
          // Follow the data up at once, and down as soon as rows get larger; ignore small changes.
          if (want > pageRows * 1.25 || want < pageRows * 0.8 || (want === cfg2.pageSize && pageRows !== want)) {
            if (want < cfg2.pageSize && !pageRowsLogged) {
              pageRowsLogged = true;
              log('info', 'Rows are about ' + formatBytes(rowBytes) + ' each, so ' + want.toLocaleString() + ' rows are requested at a time instead of ' + cfg2.pageSize.toLocaleString() + '.');
            }
            pageRows = want;
            pageLen = 0;     // the next page tells the real length again
            fullLen = 0;
            pages.clear();
            nextPages = { sid: null, pages: new Map(), next: 0 };
          }
          offset += page.rows.length;
          rowsThisRun += page.rows.length;
          cursor = { offset: offset, sid: res.sid };
          emitProgress({ phase: 'downloading', sliceRows: offset, sliceTotal: total });
        }
        pages.clear();
        if (counting) {
          try {
            var counted = await counting;
            countChecks.run++;
            if (complete && counted !== total) {
              countChecks.mismatches++;
              warnSlice(s, label + ': exported ' + total.toLocaleString() + ' rows, but an independent count of the same slice found ' + counted.toLocaleString() + '.');
            }
          } catch (e) {
            if (isAbort(e)) throw e;
            warnSlice(s, label + ': the count check could not run (' + e.message + ').');
          }
        }
        if (res.owned) api.deleteJob(res.sid).catch(function () {});
        // Per-slice record for the manifest: [earliest, latest, rows, flag]. Runs of
        // empty slices are merged, and the list stops growing at SLICE_LOG_MAX entries.
        if (!s.existingSid) {
          var sl = state.sliceLog || (state.sliceLog = []);
          var lastSl = sl[sl.length - 1];
          var flag = !complete ? 'incomplete' : truncated ? 'truncated' : 0;
          var adjoining = lastSl && !lastSl[3] && !flag && lastSl[2] === 0 && offset === 0 && (lastSl[0] === s.latest || lastSl[1] === s.earliest);
          if (adjoining) {
            if (lastSl[0] === s.latest) lastSl[0] = s.earliest; else lastSl[1] = s.latest;
          } else if (sl.length < SLICE_LOG_MAX) {
            sl.push(flag ? [s.earliest, s.latest, offset, flag] : [s.earliest, s.latest, offset]);
          } else {
            state.sliceLogCut = true;
          }
        }
        win.shift();
        state.slicesDone++;
        fill();
        skip = 0;
        reuseSid = null;
        cursor = { offset: 0, sid: null };
      }
      await pm.close(cursor);
    } catch (err) {
      // A full disk (or the browser's storage limit) surfaces as a bare QuotaExceededError.
      if (err && !isAbort(err) && (err.name === 'QuotaExceededError' || /exceed its storage quota|no space left|disk is full|not enough space/i.test(err.message || ''))) {
        err.message = 'The disk is full, or the browser\'s storage limit was reached (' + err.message + '). Free some space or choose another drive, then click Resume: the files already saved are kept.';
      }
      // Delete the jobs dispatched ahead (the current one is kept so a resume can reuse it).
      var pending = [];
      inflight.forEach(function (p) {
        pending.push(p.then(function (r) { if (r.owned) return api.deleteJob(r.sid).catch(function () {}); }, function () {}));
      });
      var cleanup = Promise.all(pending);
      var stoppedClean = false;
      if (inAddPage) {
        await pm.abort();
      } else {
        try {
          if (pm.current) await pm.close(cursor);
          else { state.resume = cursor; saveCheckpoint(); }
          stoppedClean = true;   // the saved position matches the files on disk
        } catch (e2) {
          log('error', 'Could not finalize the open part: ' + e2.message);
          await pm.abort();
        }
      }
      await Promise.race([cleanup, new Promise(function (r) { setTimeout(r, 5000); })]);
      if (stoppedClean) await writeResumeFile(true);
      if (logLines) logLines.push(new Date().toISOString() + (isAbort(err) ? ' WARN Paused.' : ' ERROR Stopped: ' + (err && err.message)));
      await writeLogFile();
      throw err;
    }

    var manifest = {
      tool: 'large_export', version: VERSION, exportId: state.exportId || null,
      search: cfg2.search || null, sid: cfg2.sid || null,
      earliest: cfg2.earliest || null, latest: cfg2.latest || null,
      format: cfg2.format, gzip: cfg2.gzip, order: cfg2.sid ? null : order,
      checksum: cfg2.hash ? 'sha256 of each file as stored on disk' : null,
      planned: state.planned || null,
      countCheck: canCount ? countChecks : null,
      slices: state.slicesDone,
      // The time range as Splunk resolved it (epoch seconds), and what each slice returned.
      range: state.grid ? { earliest: state.grid.min, latest: state.grid.max } : null,
      sliceDetail: (state.sliceLog || []).map(function (e) {
        var d = { earliest: e[0], latest: e[1], rows: e[2] };
        if (e[3]) d.note = e[3];
        return d;
      }),
      sliceDetailComplete: !state.sliceLogCut,
      // Slices that produced a warning, so they can be exported again on their own.
      slicesWithWarnings: (state.warnSlices || []).map(function (w) { return { earliest: w[0], latest: w[1] }; }),
      exportedBy: cfg2.exportedBy || null,
      destination: ctx.sinkFactory.where || null,
      rows: committedRows,
      bytes_uncompressed: committedBytes,
      parts: state.parts.map(function (p, i) {
        var part = { file: pm.fileName(i + 1), rows: p[0], bytes_uncompressed: p[1] };
        if (p[3]) { part.bytes = p[2]; part.sha256 = p[3]; }
        return part;
      }),
      warnings: state.warnings,
      warningCount: state.warningCount,
      startedAt: state.startedAt,
      finishedAt: new Date().toISOString()
    };
    var ms = await ctx.sinkFactory.open(cfg2.prefix + '_manifest.json');
    await ms.write(new TextEncoder().encode(JSON.stringify(manifest, null, 2) + '\n'));
    await ms.close();
    // Files that describe or check the export. Conveniences: if one cannot be
    // saved (some policies block script files) the export still succeeds.
    async function writeAux(name, text, what) {
      try {
        await withTimeout((async function () {
          var f = await ctx.sinkFactory.open(name);
          await f.write(new TextEncoder().encode(text));
          await f.close();
        })(), 30000, 'Writing ' + what);
        return true;
      } catch (e) {
        if (isAbort(e)) throw e;
        log('warn', 'Could not save ' + name + ' (' + e.message + '). The export itself is complete.');
        return false;
      }
    }
    var checkList = manifest.parts.map(function (p, i) {
      return { file: p.file, rows: p.rows, bytes: p.bytes !== undefined ? p.bytes : (state.parts[i][2] || undefined), sha256: p.sha256 };
    });
    var scriptInfo = { exportId: manifest.exportId, finishedAt: manifest.finishedAt, partPattern: cfg2.prefix + '_part*' };
    // PowerShell (Windows) and sh (Linux, macOS, Git Bash): every file present, right size, right SHA-256.
    var ps1 = cfg2.prefix + '_verify.ps1', sh = cfg2.prefix + '_verify.sh';
    var okPs = await writeAux(ps1, buildVerifyScript(ps1, checkList, scriptInfo), 'the verify script');
    var okSh = await writeAux(sh, buildVerifyShScript(sh, checkList, scriptInfo), 'the verify script');
    if (okPs || okSh) log('info', 'Saved ' + [okPs ? ps1 + ' (PowerShell)' : '', okSh ? sh + ' (sh)' : ''].filter(Boolean).join(' and ') + ': run either to check that every file is present and matches its checksum.');
    // The same checksums in the format of "sha256sum -c" / "shasum -a 256 -c".
    if (cfg2.hash && manifest.parts.length) {
      await writeAux(cfg2.prefix + '_sha256.txt', manifest.parts.map(function (p) { return p.sha256 + '  ' + p.file + '\n'; }).join(''), 'the checksum file');
    }
    // A plain-text summary for whoever receives the data.
    await writeAux(cfg2.prefix + '_summary.txt', buildSummary(manifest, cfg2), 'the summary');
    // The export is complete: the resume file must not outlive it.
    if (canResumeFile && resumeFileAt) {
      try {
        if (resumeFileBusy) await resumeFileBusy;
        if (ctx.sinkFactory.remove) await withTimeout(Promise.resolve(ctx.sinkFactory.remove(resumeName)), 15000, 'Removing the resume file');
        else {
          var done = await ctx.sinkFactory.open(resumeName);
          await done.write(new TextEncoder().encode(JSON.stringify({ complete: true, manifest: cfg2.prefix + '_manifest.json' }) + '\n'));
          await done.close();
        }
      } catch (ignore) { /* a leftover resume file is harmless: resuming it finds nothing left to do */ }
    }
    checkpoints.clear();
    await cleanupJobs(api, state.exportId, cfg2.sid || null, log);
    emitProgress({ phase: 'done' });
    log('info', 'Done: ' + manifest.rows.toLocaleString() + ' rows in ' + manifest.parts.length + ' file(s)');
    await writeLogFile();
    return manifest;
  }

  // ------------------------------------------------------------------
  // PowerShell script saved with every export: checks, without the app or
  // Splunk, that every file is present and has the recorded size and SHA-256.
  // (tools/splunk_export.py writes the same script; keep the two in step.)
  // ------------------------------------------------------------------

  /**
   * The same check as a POSIX sh script, for Linux, macOS and Git Bash. Uses
   * sha256sum, or shasum -a 256 on macOS. (tools/splunk_export.py writes the
   * same script; keep the two in step.)
   */
  function buildVerifyShScript(scriptName, parts, info) {
    info = info || {};
    var rows = 0;
    var list = parts.map(function (p) {
      rows += p.rows || 0;
      return [p.file, p.bytes === undefined || p.bytes === null ? '-' : String(p.bytes), p.sha256 || '-', String(p.rows || 0)].join('\t');
    });
    return [
      '#!/bin/sh',
      '# Large Export: verify this export.',
      '#',
      '# Checks that every exported file is in this folder, has the recorded size',
      '# and the recorded SHA-256 checksum. Needs sh and sha256sum (Linux, Git Bash)',
      '# or shasum (macOS).',
      '#',
      '# Run it in the export folder:   sh ' + scriptName,
      '# Exit code: 0 = everything matches, 1 = something is missing or different.',
      '#',
      '# Export:   ' + (info.exportId || '-'),
      '# Finished: ' + (info.finishedAt || '-'),
      '# Files:    ' + parts.length + '   Rows: ' + rows,
      'cd "$(dirname "$0")" || exit 1',
      'if command -v sha256sum >/dev/null 2>&1; then sha() { sha256sum "$1" | cut -d " " -f 1; }',
      'elif command -v shasum >/dev/null 2>&1; then sha() { shasum -a 256 "$1" | cut -d " " -f 1; }',
      'else sha() { echo -; }; echo "sha256sum or shasum not found: checking presence and size only"; fi',
      'tab=$(printf "\\t")',
      'ok=0; missing=0; wrong_size=0; wrong_hash=0; not_hashed=0; extra=0; listed="|"',
      'while IFS="$tab" read -r name size hash rows; do',
      '    [ -n "$name" ] || continue',
      '    listed="$listed$name|"',
      '    if [ ! -f "$name" ]; then echo "MISSING      $name"; missing=$((missing + 1)); continue; fi',
      '    if [ "$size" != "-" ]; then',
      '        len=$(wc -c < "$name" | tr -d " ")',
      '        if [ "$len" != "$size" ]; then echo "WRONG SIZE   $name  ($len bytes, expected $size)"; wrong_size=$((wrong_size + 1)); continue; fi',
      '    fi',
      '    if [ "$hash" != "-" ]; then',
      '        actual=$(sha "$name")',
      '        if [ "$actual" = "-" ]; then not_hashed=$((not_hashed + 1))',
      '        elif [ "$actual" != "$hash" ]; then echo "WRONG HASH   $name  ($actual, expected $hash)"; wrong_hash=$((wrong_hash + 1)); continue; fi',
      '    else',
      '        not_hashed=$((not_hashed + 1))',
      '    fi',
      '    ok=$((ok + 1))',
      "done <<'LX_FILE_LIST'"
    ].concat(list, [
      'LX_FILE_LIST',
      info.partPattern ? 'for f in ' + info.partPattern + '; do' : 'for f in; do',
      '    [ -f "$f" ] || continue',
      '    case "$listed" in *"|$f|"*) ;; *) echo "EXTRA        $f  (not part of this export)"; extra=$((extra + 1)) ;; esac',
      'done',
      'echo',
      'echo "' + parts.length + ' file(s) listed: $ok OK, $missing missing, $wrong_size wrong size, $wrong_hash wrong checksum."',
      'if [ "$not_hashed" -gt 0 ]; then echo "$not_hashed file(s) had no checksum to compare (size checked only)."; fi',
      'if [ "$extra" -gt 0 ]; then echo "$extra other file(s) look like part files but are not in the list."; fi',
      'if [ $((missing + wrong_size + wrong_hash)) -eq 0 ]; then echo "RESULT: OK"; exit 0; fi',
      'echo "RESULT: FAILED"',
      'exit 1',
      ''
    ]).join('\n');
  }

  /** <prefix>_summary.txt: what was exported, when and by whom, in plain text. */
  function buildSummary(m, cfg) {
    var bytes = m.parts.reduce(function (a, p) { return a + (p.bytes || 0); }, 0);
    var secs = (Date.parse(m.finishedAt) - Date.parse(m.startedAt)) / 1000;
    var iso = function (t) { return new Date(t * 1000).toISOString().replace('.000Z', 'Z'); };
    var lines = [
      'Large Export ' + m.version + ': export summary',
      '',
      'Export ID:     ' + (m.exportId || '-'),
      'Exported by:   ' + (m.exportedBy || '(not recorded)'),
      'Started:       ' + m.startedAt,
      'Finished:      ' + m.finishedAt + (isFinite(secs) ? '  (' + formatDuration(secs) + ' in total, pauses included)' : ''),
      m.sid ? 'Search job:    ' + m.sid : 'Search:        ' + String(m.search || '').replace(/\s*\n\s*/g, ' '),
      m.sid ? null : 'App context:   ' + (cfg.app || '-'),
      m.range ? 'Time range:    ' + iso(m.range.earliest) + '  to  ' + iso(m.range.latest) + '  (UTC; earliest included, latest excluded)' : null,
      m.range ? 'As entered:    ' + (m.earliest || '-') + '  to  ' + (m.latest || '-') : null,
      'Rows:          ' + m.rows.toLocaleString('en-US'),
      'Files:         ' + m.parts.length + '  (' + formatBytes(bytes) + ' on disk, ' + formatBytes(m.bytes_uncompressed) + ' uncompressed)',
      'Format:        ' + m.format + (m.gzip ? ', gzip' : '') + (cfg.bom ? ', UTF-8 byte order mark' : '') + (cfg.timeFormat === 'epoch' ? ', _time in epoch seconds' : '') + (m.order ? ', ' + m.order + ' first' : ''),
      m.destination ? 'Uploaded to:   ' + m.destination : null,
      'Warnings:      ' + (m.warningCount || 0) + (m.warningCount ? '  (listed in ' + cfg.prefix + '_manifest.json)' : ''),
      '',
      'Files in this export:'
    ].concat([
      ['_part*', 'the data'],
      ['_manifest.json', 'rows, size and SHA-256 of every file, the settings, any warnings'],
      ['_verify.ps1', 'checks every file (Windows PowerShell)'],
      ['_verify.sh', 'checks every file (Linux, macOS, Git Bash)'],
      m.checksum ? ['_sha256.txt', 'checksums for sha256sum -c'] : null,
      ['_log_*.txt', 'the log of each run']
    ].filter(Boolean).map(function (f) { return '  ' + (cfg.prefix + f[0] + '                ').slice(0, cfg.prefix.length + 16) + f[1]; }), [
      '',
      'To check the files: powershell -ExecutionPolicy Bypass -File .\\' + cfg.prefix + '_verify.ps1   or   sh ' + cfg.prefix + '_verify.sh',
      ''
    ]);
    return lines.filter(function (l) { return l !== null; }).join('\n');
  }

  /** scriptName: the file name it is saved under; parts: [{ file, bytes?, sha256?, rows }]; partPattern: wildcard for "extra file" detection, or ''. */
  function buildVerifyScript(scriptName, parts, info) {
    info = info || {};
    var rows = 0;
    var list = parts.map(function (p) {
      rows += p.rows || 0;
      return [p.file, p.bytes === undefined || p.bytes === null ? '-' : String(p.bytes), p.sha256 || '-', String(p.rows || 0)].join('\t');
    });
    var lines = [
      '<#',
      'Large Export: verify this export.',
      '',
      'Checks that every exported file is in this folder, has the recorded size',
      'and the recorded SHA-256 checksum. Needs nothing but Windows PowerShell.',
      '',
      'Run it from a PowerShell window:',
      '    powershell -ExecutionPolicy Bypass -File ".\\' + scriptName + '"',
      '',
      'Exit code: 0 = everything matches, 1 = something is missing or different.',
      '',
      'Export:   ' + (info.exportId || '-'),
      'Finished: ' + (info.finishedAt || '-'),
      'Files:    ' + parts.length + '   Rows: ' + rows,
      '#>',
      "$ErrorActionPreference = 'Stop'",
      '$dir = Split-Path -Parent $MyInvocation.MyCommand.Path',
      '',
      '# One line per file: name <TAB> size in bytes <TAB> SHA-256 <TAB> rows   ("-" = not recorded)',
      "$list = @'"
    ].concat(list, [
      "'@",
      '',
      "$items = @($list -split \"`r?`n\" | Where-Object { $_.Trim() -ne '' })",
      '$known = @{}',
      '$ok = 0; $missing = 0; $wrongSize = 0; $wrongHash = 0; $notHashed = 0; $n = 0',
      'foreach ($line in $items) {',
      '    $f = $line -split "`t"',
      '    $name = $f[0]; $size = $f[1]; $sha = $f[2]',
      '    $known[$name] = $true',
      '    $n++',
      "    Write-Progress -Activity 'Verifying export' -Status \"$n of $($items.Count): $name\" -PercentComplete ([int](100 * ($n - 1) / $items.Count))",
      '    $path = Join-Path $dir $name',
      '    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {',
      '        Write-Host "MISSING      $name" -ForegroundColor Red',
      '        $missing++',
      '        continue',
      '    }',
      "    if ($size -ne '-') {",
      '        $len = (Get-Item -LiteralPath $path).Length',
      '        if ($len -ne [int64]$size) {',
      '            Write-Host "WRONG SIZE   $name  ($len bytes, expected $size)" -ForegroundColor Red',
      '            $wrongSize++',
      '            continue',
      '        }',
      '    }',
      "    if ($sha -ne '-') {",
      '        $actual = (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash',
      '        if ($actual -ne $sha) {',
      '            Write-Host "WRONG HASH   $name  ($($actual.ToLower()), expected $sha)" -ForegroundColor Red',
      '            $wrongHash++',
      '            continue',
      '        }',
      '    } else {',
      '        $notHashed++',
      '    }',
      '    $ok++',
      '}',
      "Write-Progress -Activity 'Verifying export' -Completed",
      '',
      "$pattern = '" + (info.partPattern || '') + "'",
      '$extra = @()',
      "if ($pattern -ne '') {",
      '    $extra = @(Get-ChildItem -LiteralPath $dir | Where-Object { -not $_.PSIsContainer -and $_.Name -like $pattern -and -not $known.ContainsKey($_.Name) })',
      '    foreach ($e in $extra) { Write-Host "NOT IN LIST  $($e.Name)" -ForegroundColor Yellow }',
      '}',
      '',
      '$problems = $missing + $wrongSize + $wrongHash',
      "Write-Host ''",
      'Write-Host "Files expected: $($items.Count)   OK: $ok   Missing: $missing   Wrong size: $wrongSize   Wrong hash: $wrongHash"',
      'if ($notHashed -gt 0) { Write-Host "$notHashed file(s) have no recorded checksum (the export ran with checksums off): only presence and size were checked." -ForegroundColor Yellow }',
      'if ($extra.Count -gt 0) { Write-Host "$($extra.Count) file(s) look like part of this export but are not in the list." -ForegroundColor Yellow }',
      'if ($problems -eq 0) {',
      "    Write-Host 'RESULT: OK - every file is present and matches.' -ForegroundColor Green",
      '    exit 0',
      '} else {',
      '    Write-Host "RESULT: FAILED - $problems file(s) missing or different." -ForegroundColor Red',
      '    exit 1',
      '}',
      ''
    ]);
    return lines.join('\r\n');
  }

  // ------------------------------------------------------------------
  // Verifying an exported folder against its manifest
  // ------------------------------------------------------------------

  /** Reads a folder picked with showDirectoryPicker(): list() and read(name). */
  function folderReader(dirHandle) {
    return {
      name: dirHandle.name,
      list: async function () {
        var out = [];
        for await (var entry of dirHandle.values()) {
          if (entry.kind !== 'file') continue;
          var f = await entry.getFile();
          out.push({ name: entry.name, size: f.size });
        }
        return out;
      },
      read: async function (name) {
        var f = await (await dirHandle.getFileHandle(name)).getFile();
        return f.stream().getReader();
      }
    };
  }

  async function gunzippedLength(reader) {
    var ds = new DecompressionStream('gzip');
    var w = ds.writable.getWriter();
    var feed = (async function () {
      for (;;) {
        var r = await reader.read();
        if (r.done) break;
        await w.write(r.value);
      }
      await w.close();
    })();
    feed.catch(function () {});
    var out = ds.readable.getReader();
    var n = 0;
    for (;;) {
      var c = await out.read();
      if (c.done) break;
      n += c.value.length;
    }
    await feed;
    return n;
  }

  /**
   * Check every file of every manifest in a folder.
   * With checksums: size and SHA-256 of each file. Without (older exports):
   * the uncompressed size. Also reports missing and leftover files.
   * dir: { list(), read(name) }. Returns { ok, manifests, files, rows, bytes, problems[], extras[] }.
   */
  async function verifyExport(dir, o) {
    o = o || {};
    var log = o.log || function () {};
    var entries = await dir.list();
    var size = {};
    entries.forEach(function (e) { size[e.name] = e.size; });
    var manifests = entries.map(function (e) { return e.name; }).filter(function (n) { return /_manifest\.json$/.test(n); }).sort();
    var res = { ok: false, manifests: manifests.length, files: 0, rows: 0, bytes: 0, problems: [], extras: [] };
    if (!manifests.length) {
      res.problems.push('No manifest file (*_manifest.json) in this folder. An export that did not finish has none; resume it first.');
      return res;
    }
    var known = {};
    var todo = [];
    for (var m = 0; m < manifests.length; m++) {
      known[manifests[m]] = true;
      var man;
      try {
        var mr = await dir.read(manifests[m]);
        var chunks = [];
        for (;;) { var r0 = await mr.read(); if (r0.done) break; chunks.push(r0.value); }
        var total = chunks.reduce(function (a, c) { return a + c.length; }, 0);
        var all = new Uint8Array(total);
        var at = 0;
        chunks.forEach(function (c) { all.set(c, at); at += c.length; });
        man = JSON.parse(new TextDecoder().decode(all));
      } catch (e) {
        res.problems.push(manifests[m] + ': cannot be read (' + e.message + ')');
        continue;
      }
      var sum = 0;
      (man.parts || []).forEach(function (p) { known[p.file] = true; sum += p.rows; todo.push({ manifest: manifests[m], part: p }); });
      if (sum !== man.rows) res.problems.push(manifests[m] + ': the files add up to ' + sum.toLocaleString() + ' rows, but the manifest total is ' + Number(man.rows).toLocaleString());
      if (man.warningCount) log('warn', manifests[m] + ' records ' + man.warningCount + ' warning(s) from the export itself.');
      res.rows += man.rows || 0;
    }
    var totalBytes = todo.reduce(function (a, t) { return a + (size[t.part.file] || 0); }, 0);
    var doneBytes = 0;
    for (var i = 0; i < todo.length; i++) {
      if (o.signal && o.signal.aborted) throw abortError();
      var p = todo[i].part;
      if (size[p.file] === undefined) { res.problems.push(p.file + ': missing'); continue; }
      res.files++;
      res.bytes += size[p.file];
      try {
        var reader = await dir.read(p.file);
        if (p.sha256) {
          var sha = new Sha256();
          for (;;) {
            var r = await reader.read();
            if (r.done) break;
            sha.update(r.value);
            doneBytes += r.value.length;
            if (o.onProgress) o.onProgress(doneBytes, totalBytes);
            if (o.signal && o.signal.aborted) throw abortError();
          }
          if (sha.bytes !== p.bytes) res.problems.push(p.file + ': is ' + sha.bytes.toLocaleString() + ' bytes, expected ' + Number(p.bytes).toLocaleString());
          else if (sha.hex() !== p.sha256) res.problems.push(p.file + ': contents differ from what was exported (SHA-256 mismatch)');
        } else {
          var len = /\.gz$/.test(p.file) ? (typeof DecompressionStream === 'function' ? await gunzippedLength(reader) : null) : size[p.file];
          doneBytes += size[p.file];
          if (o.onProgress) o.onProgress(doneBytes, totalBytes);
          if (len !== null && len !== p.bytes_uncompressed) res.problems.push(p.file + ': holds ' + len.toLocaleString() + ' bytes of data, expected ' + Number(p.bytes_uncompressed).toLocaleString());
        }
      } catch (e) {
        if (isAbort(e)) throw e;
        res.problems.push(p.file + ': cannot be read (' + e.message + ')');
      }
    }
    var prefixes = manifests.map(function (n) { return n.replace(/manifest\.json$/, ''); });
    entries.forEach(function (e) {
      if (known[e.name]) return;
      var ours = prefixes.some(function (pre) { return e.name.indexOf(pre) === 0; });
      if (/\.crswap$/.test(e.name) || (ours && !/_log_[0-9_]+\.txt$/.test(e.name) && !/_(verify\.ps1|verify\.sh|sha256\.txt|summary\.txt|resume\.json)$/.test(e.name))) res.extras.push(e.name);
    });
    res.ok = res.problems.length === 0;
    return res;
  }

  // ------------------------------------------------------------------
  // Background worker
  //
  // The export runs in a dedicated worker when the browser allows it. The
  // page stays responsive, and Chromium browsers (Edge, Chrome) throttle a
  // worker's timers far less than a background tab's. The page keeps the
  // parts only it can do: the form, the checkpoint (localStorage), file
  // downloads and the CSRF cookie.
  // ------------------------------------------------------------------

  /** Worker side: runs when this file is loaded as a worker script. */
  function workerMain(scope) {
    var controller = null;
    var formKey = null;
    function post(m) { scope.postMessage(m); }
    scope.onmessage = function (ev) {
      var m = ev.data || {};
      if (m.type === 'formKey') { formKey = m.formKey; return; }
      if (m.type === 'abort') { if (controller) controller.abort(); return; }
      if (m.type !== 'run' || controller) return;
      formKey = m.api.formKey;
      controller = new AbortController();
      var sinkFactory = m.azure ? azureSinkFactory(m.azure, { signal: controller.signal, log: function (level, msg) { post({ type: 'log', level: level, msg: msg }); } })
        : m.dir ? directorySinkFactory(m.dir) : blobSinkFactory(function (name, blob) { post({ type: 'file', name: name, blob: blob }); });
      runExport({
        api: new SplunkWebApi({ base: m.api.base, app: m.api.app, formKey: function () { return formKey; } }),
        sinkFactory: sinkFactory, config: m.config, resumeFrom: m.resumeFrom, signal: controller.signal, writeLog: true,
        checkpoints: {
          load: function () { return null; },
          save: function (state) { post({ type: 'checkpoint', state: state }); },
          clear: function () { post({ type: 'checkpoint', state: null }); }
        },
        log: function (level, msg) { post({ type: 'log', level: level, msg: msg }); },
        onProgress: function (p) { post({ type: 'progress', p: p }); }
      }).then(
        function (manifest) { post({ type: 'done', manifest: manifest }); },
        function (e) { post({ type: 'failed', message: (e && e.message) || String(e), aborted: isAbort(e) }); }
      );
    };
    // A gap between timer ticks means the tab was frozen or the computer slept.
    var lastTick = Date.now();
    setInterval(function () {
      var now = Date.now();
      var gap = now - lastTick;
      lastTick = now;
      if (controller && gap > 60000) {
        post({ type: 'log', level: 'warn', msg: 'The export was suspended for ' + formatDuration(gap / 1000) + ' (the browser put this tab to sleep, or the computer slept). It carries on from where it was. If this keeps happening in Edge, add this Splunk site under Settings > System and performance > "Never put these sites to sleep".' });
      }
    }, 5000);
    post({ type: 'ready' });
  }

  /** Page side: start the worker; resolves with null if it cannot be used. */
  function startWorker(win, url) {
    return new Promise(function (resolve) {
      var worker;
      var timer = null;
      function finish(w) {
        clearTimeout(timer);
        if (!w && worker) { try { worker.terminate(); } catch (ignore) { /* noop */ } }
        resolve(w);
      }
      try { worker = new win.Worker(url); } catch (e) { return resolve(null); }
      timer = setTimeout(function () { finish(null); }, 8000);
      worker.onerror = function (e) { if (e && e.preventDefault) e.preventDefault(); finish(null); };
      worker.onmessage = function (ev) { if (ev.data && ev.data.type === 'ready') finish(worker); };
    });
  }

  /**
   * Page side: run one export in `worker`. Rejects with err.notStarted = true
   * if the job could not be handed over (then it can still run on the page).
   * h: { checkpoints, log, onProgress, onFile(name, blob), signal, formKey() }
   */
  function runInWorker(worker, job, h) {
    return new Promise(function (resolve, reject) {
      var lastKey = job.api.formKey;
      var keyTimer = setInterval(function () {
        var k = h.formKey();
        if (k !== lastKey) { lastKey = k; worker.postMessage({ type: 'formKey', formKey: k }); }
      }, 15000);
      var checkpointBroken = false;
      function onAbort() { worker.postMessage({ type: 'abort' }); }
      function finish(fn, v) {
        clearInterval(keyTimer);
        if (h.signal) h.signal.removeEventListener('abort', onAbort);
        try { worker.terminate(); } catch (ignore) { /* noop */ }
        fn(v);
      }
      worker.onerror = function (e) {
        if (e && e.preventDefault) e.preventDefault();
        finish(reject, new Error('The export worker stopped unexpectedly' + (e && e.message ? ': ' + e.message : '') + '.'));
      };
      worker.onmessage = function (ev) {
        var m = ev.data || {};
        if (m.type === 'log') h.log(m.level, m.msg);
        else if (m.type === 'progress') h.onProgress(m.p);
        else if (m.type === 'file') h.onFile(m.name, m.blob);
        else if (m.type === 'checkpoint') {
          try {
            if (!m.state) h.checkpoints.clear(); else if (!checkpointBroken) h.checkpoints.save(m.state);
          } catch (e) {
            if (!checkpointBroken) h.log('warn', 'Could not save the resume checkpoint (' + e.message + '). The export continues, but cannot be resumed if interrupted.');
            checkpointBroken = true;
          }
        } else if (m.type === 'done') finish(resolve, m.manifest);
        else if (m.type === 'failed') finish(reject, m.aborted ? abortError() : new Error(m.message));
      };
      if (h.signal) h.signal.addEventListener('abort', onAbort);
      try {
        worker.postMessage({ type: 'run', config: job.config, resumeFrom: job.resumeFrom, api: job.api, dir: job.dir || null, azure: job.azure || null });
      } catch (e) {
        // e.g. the folder handle cannot be passed to a worker
        var err = new Error(e.message);
        err.notStarted = true;
        finish(reject, err);
      }
    });
  }

  // ------------------------------------------------------------------
  // Keeping a long export alive, and folder access
  // ------------------------------------------------------------------

  /**
   * Hold a Web Lock and a screen wake lock while an export runs.
   * - The Web Lock marks the tab as busy (Chromium browsers do not freeze or
   *   put to sleep a tab that holds one) and stops a second tab from running
   *   an export against the same checkpoint.
   * - The wake lock stops the computer from idling to sleep while the tab is
   *   visible. It is dropped by the browser when the tab is hidden, so it is
   *   re-acquired each time the tab becomes visible again.
   * Resolves with { busy: true } if another tab holds the lock, otherwise
   * with { release() }. Both locks are best effort.
   */
  function keepAwake(win, doc) {
    var nav = win.navigator || {};
    var released = false;
    var releaseLock = null;
    var sentinel = null;

    function wake() {
      if (released || !nav.wakeLock || doc.visibilityState !== 'visible') return;
      nav.wakeLock.request('screen').then(function (s) {
        if (released) s.release().catch(function () {});
        else sentinel = s;
      }, function () {});
    }

    function release() {
      released = true;
      doc.removeEventListener('visibilitychange', wake);
      if (releaseLock) releaseLock();
      if (sentinel) sentinel.release().catch(function () {});
      sentinel = null;
    }

    var locked = new Promise(function (resolve) {
      if (!nav.locks || !nav.locks.request) return resolve(true);
      nav.locks.request('large_export:running', { ifAvailable: true }, function (lock) {
        if (!lock) { resolve(false); return undefined; }
        return new Promise(function (done) { releaseLock = done; resolve(true); });
      }).catch(function () { resolve(true); });
    });

    return locked.then(function (ok) {
      if (!ok) return { busy: true };
      doc.addEventListener('visibilitychange', wake);
      wake();
      return { release: release };
    });
  }

  /** Remembers the export folder between page loads (IndexedDB can store folder handles). */
  function folderMemory(win) {
    var KEY = 'folder';
    function tx(mode, fn) {
      return new Promise(function (resolve) {
        try {
          var open = win.indexedDB.open('large_export', 1);
          open.onupgradeneeded = function () { open.result.createObjectStore('kv'); };
          open.onerror = function () { resolve(null); };
          open.onsuccess = function () {
            var db = open.result;
            try {
              var t = db.transaction('kv', mode);
              var req = fn(t.objectStore('kv'));
              t.oncomplete = function () { db.close(); resolve(req && req.result !== undefined ? req.result : null); };
              t.onerror = t.onabort = function () { db.close(); resolve(null); };
            } catch (e) { db.close(); resolve(null); }
          };
        } catch (e) { resolve(null); }
      });
    }
    return {
      get: function () { return tx('readonly', function (st) { return st.get(KEY); }); },
      set: function (handle) { return tx('readwrite', function (st) { return st.put(handle, KEY); }); },
      clear: function () { return tx('readwrite', function (st) { return st.delete(KEY); }); }
    };
  }

  var FOLDER_HELP = 'Pick or create a normal folder (not Downloads, Documents or Desktop themselves, or a system folder). ' +
    'On a managed computer, folder access can be switched off by policy: ask IT to allow file editing for this Splunk site, or use "Start (download parts)".';

  /** Ask for the export folder. Explains the failures Edge/Chrome users actually hit. */
  async function chooseFolder(win) {
    try {
      return await win.showDirectoryPicker({ id: 'large-export', mode: 'readwrite', startIn: 'downloads' });
    } catch (e) {
      if (isAbort(e)) throw e; // the user closed the picker
      throw new Error(folderPickerMessage(e));
    }
  }

  /** What to tell the user when the folder picker fails, by the kind of failure. */
  function folderPickerMessage(e) {
    var head = 'The browser did not allow access to a folder (' + (e.name || 'error') + ': ' + e.message + '). ';
    // The picker never opened: file access is blocked for this site, by a site setting or by company policy.
    if (e.name === 'NotAllowedError') {
      return head + 'The folder window was blocked before it opened, so this is a browser setting and not the folder you chose. ' +
        '1) Click the padlock left of the address, open the permissions for this site, and set "File editing" to Ask or Allow. ' +
        '2) If it is greyed out or missing, it is set by company policy: open edge://policy (or chrome://policy) and look for ' +
        'DefaultFileSystemWriteGuardSetting, DefaultFileSystemReadGuardSetting or FileSystemWriteBlockedForUrls, and ask IT to allow this Splunk site. ' +
        '3) Meanwhile "Start (download parts)" and "Upload to Azure" work without folder access.';
    }
    // The click was too long ago (for example a question was open for a while in between).
    if (e.name === 'SecurityError') return head + 'Click the button again: the browser only opens the folder window right after a click.';
    return head + FOLDER_HELP;
  }

  /** Write and delete a tiny file, so a blocked or read-only folder fails now and not an hour in. */
  async function checkFolderWritable(dir, ioTimeoutMs) {
    var name = '.large_export_write_test';
    try {
      await withTimeout((async function () {
        var fh = await dir.getFileHandle(name, { create: true });
        var w = await fh.createWritable({ keepExistingData: false });
        await w.write(new Uint8Array([111, 107, 10]));
        await w.close();
      })(), ioTimeoutMs || 30000, 'Writing a test file');
    } catch (e) {
      if (isAbort(e)) throw e;
      throw new Error('Cannot write to the folder "' + dir.name + '" (' + e.message + '). ' + FOLDER_HELP);
    }
    try { await dir.removeEntry(name); } catch (ignore) { /* leaving it behind is harmless */ }
  }

  // ------------------------------------------------------------------
  // UI
  // ------------------------------------------------------------------

  var FORM_HTML = [
    '<div class="lx">',
    '  <div class="lx-head"><div class="lx-logo" aria-hidden="true"></div><div class="lx-head-text">',
    '  <div class="lx-title">Large Export <span class="lx-version"></span></div>',
    '  <div class="lx-intro">Export large search results in pieces. The search is split into time slices, each slice runs as its own job, and results are paged and written as split (optionally gzipped) files. In Chrome/Edge files stream straight into a folder you choose; other browsers download each part.</div>',
    '  </div></div>',
    '  <div class="lx-caps"></div>',
    '  <div class="lx-resume" hidden></div>',
    '  <div class="lx-cols"><div class="lx-main">',
    '  <div class="lx-profiles"><label>Saved settings <select class="lx-profile"><option value="">(none)</option></select></label>',
    '    <button class="btn lx-profile-save" title="Save the current form under a name.">Save as...</button>',
    '    <button class="btn lx-profile-delete">Delete</button>',
    '    <button class="btn lx-settings-export" title="Save the saved settings, the queue and the export history to a file, to move them to another browser or computer.">Export settings...</button>',
    '    <button class="btn lx-settings-import" title="Add saved settings, queue entries and export history from a file made with Export settings.">Import settings...</button>',
    '    <input type="file" class="lx-settings-file" accept=".json,application/json" hidden></div>',
    '  <fieldset class="lx-section"><legend>What to export</legend>',
    '    <div class="lx-row"><label><input type="radio" name="lx-mode" value="search" checked> Run a search</label>',
    '      <label><input type="radio" name="lx-mode" value="sid"> Results of an existing job (SID)</label></div>',
    '    <div class="lx-mode-search">',
    '      <div class="lx-row lx-saved-row"><button class="btn lx-saved-load" title="Fill the form from one of your saved searches or reports.">Load a saved search...</button>',
    '        <input class="lx-saved-filter" hidden placeholder="Filter by name or search" aria-label="Filter the saved searches">',
    '        <select class="lx-saved" hidden aria-label="Saved searches"></select></div>',
    '      <label class="lx-block">Search (SPL)<textarea name="search" rows="4" spellcheck="false" placeholder="index=main sourcetype=access_combined | fields _time host status uri"></textarea></label>',
    '      <div class="lx-grid">',
    '        <label title="A relative time such as -7d@d, or pick a date and time.">Earliest<input name="earliest" value="-24h@h"><input type="datetime-local" class="lx-dt" data-for="earliest" aria-label="Pick the earliest date and time"></label>',
    '        <label title="A relative time such as now or @d, or pick a date and time.">Latest<input name="latest" value="now"><input type="datetime-local" class="lx-dt" data-for="latest" aria-label="Pick the latest date and time"></label>',
    '        <label title="Each slice runs as a separate search job. 0 = no slicing (needed for global stats/sort/dedup).">Slice size (0 = none)<input name="slice" value="1h"></label>',
    '      </div>',
    '      <div class="lx-quick">Quick ranges:',
    '        <button class="btn lx-q" data-e="-24h@h" data-l="now">Last 24 hours</button>',
    '        <button class="btn lx-q" data-e="@d" data-l="now">Today</button>',
    '        <button class="btn lx-q" data-e="-1d@d" data-l="@d">Yesterday</button>',
    '        <button class="btn lx-q" data-e="-7d@d" data-l="@d">Last 7 days</button>',
    '        <button class="btn lx-q" data-e="-30d@d" data-l="@d">Last 30 days</button>',
    '        <button class="btn lx-q" data-e="-1mon@mon" data-l="@mon">Previous month</button>',
    '        <button class="btn lx-since-last" hidden title="Earliest = where the last finished export of this search ended; Latest = now."></button>',
    '      </div>',
    '      <div class="lx-timebar">',
    '        <label title="The time zone of the date and time pickers, and of typed dates without an offset.">Time zone for picked times<select name="timeZone"></select></label>',
    '        <div class="lx-utc" aria-live="polite"><div>Earliest in UTC: <b class="lx-utc-earliest"></b></div><div>Latest in UTC: <b class="lx-utc-latest"></b></div><div class="lx-range"></div></div>',
    '      </div>',
    '      <div class="lx-hint lx-time-hint"></div>',
    '      <details class="lx-more" data-more="search"><summary>More search options</summary>',
    '      <div class="lx-grid">',
    '        <label>Parallel jobs<input name="parallel" type="number" min="1" max="8" value="2"></label>',
    '        <label>App context<input name="app" value="search"></label>',
    '        <label>max_count per job<input name="maxCount" type="number" min="0" value="5000000"></label>',
    '        <label title="Leave on Default unless you know the search needs another mode. Fast skips field discovery.">Search mode<select name="searchMode"><option value="">Default</option><option value="fast">Fast</option><option value="smart">Smart</option><option value="verbose">Verbose</option></select></label>',
    '        <label title="Used when slices are sized automatically.">Target rows per slice<input name="targetRows" type="number" min="1000" value="200000"></label>',
    '      </div>',
    '      <label class="lx-check"><input type="checkbox" name="autoSlice"> Size slices automatically: count the events first (one extra search over the whole range), then cut slices of about the target size. Also warns about periods too dense to export.</label>',
    '      <label class="lx-check"><input type="checkbox" name="countCheck"> Count check: also run "| stats count" for every slice and warn if it differs from the rows exported (doubles the number of searches)</label>',
    '      <label class="lx-check"><input type="checkbox" name="auditTag" checked> Tag the searches with a comment (```large_export:id```) so admins can find exports in the audit log</label>',
    '      <label class="lx-check"><input type="checkbox" name="allFields"> Extract all fields (rf=*). Slower; only needed for raw event searches without an explicit field list.</label>',
    '      </details>',
    '    </div>',
    '    <div class="lx-mode-sid" hidden><label>Search job ID (SID)<input name="sid" placeholder="1733300000.12345"></label></div>',
    '  </fieldset>',
    '  <fieldset class="lx-section"><legend>Output</legend>',
    '    <div class="lx-grid">',
    '      <label>Format<select name="format"><option value="csv">CSV</option><option value="tsv">TSV (tab-separated)</option><option value="jsonl">JSON Lines</option><option value="raw">Raw events (_raw only)</option></select></label>',
    '      <label>Split every N MB/GB<input name="maxBytes" value="1GB"></label>',
    '      <label>File name prefix<input name="prefix" value=""></label>',
    '    </div>',
    '    <label class="lx-block">Fields (optional, comma-separated: fixes the column order and drops everything else)<input name="fieldList" placeholder="_time, host, source, _raw"></label>',
    '    <div class="lx-row"><button class="btn lx-fields-pick" title="Runs the search on a sample of 1,000 results and lists the fields found.">Pick fields...</button></div>',
    '    <div class="lx-fields-list" hidden></div>',
    '    <label class="lx-check"><input type="checkbox" name="gzip" checked> gzip-compress each file (.gz)</label>',
    '    <details class="lx-more" data-more="output"><summary>More output options</summary>',
    '    <div class="lx-grid">',
    '      <label title="Newest first costs nothing. Oldest first adds | reverse to every slice, which is slower.">Row order<select name="order"><option value="newest">Newest first</option><option value="oldest">Oldest first</option></select></label>',
    '      <label>Split every N rows<input name="maxRows" value="0"></label>',
    '      <label>Rows per request<input name="pageSize" type="number" min="1" value="50000"></label>',
    '      <label>Requests in flight<input name="pageParallel" type="number" min="1" max="6" value="4"></label>',
    '      <label title="Cap on the requests sent to Splunk per second, to be gentle on a busy search head. 0 = no cap.">Max requests per second<input name="maxRequestsPerSec" type="number" min="0" step="0.5" value="0"></label>',
    '      <label title="How the _time column is written.">_time format<select name="timeFormat"><option value="iso">Date and time (as Splunk returns it)</option><option value="epoch">Epoch seconds</option></select></label>',
    '    </div>',
    '    <label class="lx-check"><input type="checkbox" name="bom"> Excel-friendly CSV/TSV: start each file with a UTF-8 byte order mark, so Excel shows accented and non-Latin text correctly</label>',
    '    <label class="lx-check"><input type="checkbox" name="hash" checked> Record a SHA-256 checksum of every file in the manifest (needed by "Verify a folder")</label>',
    '    <label class="lx-check"><input type="checkbox" name="notify" checked> Show a desktop notification when the export finishes or stops while this tab is in the background</label>',
    '    <label class="lx-check"><input type="checkbox" name="dropInternal" checked> Drop internal fields (_bkt, _cd, _si, ...) except _time and _raw</label>',
    '    </details>',
    '  </fieldset>',
    '  <fieldset class="lx-section lx-azure"><legend>Upload to Azure Blob storage (optional)</legend>',
    '    <details class="lx-more" data-more="azure"><summary>Set up an upload instead of a folder</summary>',
    '    <label class="lx-block" title="Not saved anywhere: paste it again to resume an upload.">Container SAS URL (needs create and write permission)<input class="lx-azure-url" type="password" autocomplete="off" spellcheck="false" placeholder="https://account.blob.core.windows.net/container?sv=...&amp;sig=..."></label>',
    '    <div class="lx-hint">Files go straight to the container instead of a folder. The storage account needs a CORS rule that allows this Splunk site (methods PUT, DELETE, OPTIONS; headers *).</div>',
    '    <div class="lx-row"><button class="btn lx-start-azure">Upload to Azure &amp; start</button></div>',
    '    </details>',
    '  </fieldset>',
    '  </div><div class="lx-side">',
    '  <div class="lx-section lx-run"><div class="lx-legend">Start</div>',
    '  <div class="lx-actions lx-when"><label title="Leave empty to start at once. The tab must stay open until then.">Start at (this computer\'s time, optional) <input type="datetime-local" class="lx-start-at"></label></div>',
    '  <div class="lx-actions">',
    '    <button class="btn btn-primary lx-start-folder">Choose folder &amp; start</button>',
    '    <button class="btn lx-start-dl">Start (download parts)</button>',
    '    <button class="btn lx-stop" disabled>Pause</button>',
    '    <button class="btn lx-estimate" title="Counts the events and samples their size. Runs one search over the whole range.">Estimate</button>',
    '    <button class="btn lx-verify" title="Checks the files of a finished export against its manifest.">Verify a folder</button>',
    '    <button class="btn lx-resume-folder" title="Continue an unfinished export from its resume file (*_resume.json): after clearing browser data, or on another computer.">Resume from a folder</button>',
    '    <input type="file" class="lx-resume-file" accept=".json,application/json" hidden>',
    '  </div>',
    '  <div class="lx-actions lx-queue-actions">',
    '    <button class="btn lx-queue-add" title="Put the current form in the queue. Give each export its own file name prefix.">Add to queue</button>',
    '    <button class="btn lx-queue-run" disabled>Run queue</button>',
    '    <label class="lx-check lx-inline"><input type="checkbox" class="lx-queue-continue"> If one fails, go on with the next</label>',
    '  </div>',
    '  <div class="lx-queue" hidden></div>',
    '  <div class="lx-redo" hidden></div>',
    '  <div class="lx-hint">Keep this tab open while the export runs. It may be in the background, but if Edge puts tabs to sleep, add this Splunk site under Settings &gt; System and performance &gt; "Never put these sites to sleep".</div>',
    '  </div>',
    '  <div class="lx-status" hidden>',
    '    <div class="lx-status-head"><span class="lx-state"></span><span class="lx-pct"></span></div>',
    '    <div class="lx-bar"><div class="lx-bar-fill"></div></div>',
    '    <div class="lx-tiles" hidden>',
    '      <div class="lx-tile"><div class="lx-tile-v" data-k="slices"></div><div class="lx-tile-l">Slices done</div></div>',
    '      <div class="lx-tile"><div class="lx-tile-v" data-k="rows"></div><div class="lx-tile-l">Rows</div></div>',
    '      <div class="lx-tile"><div class="lx-tile-v" data-k="size"></div><div class="lx-tile-l">Uncompressed</div></div>',
    '      <div class="lx-tile"><div class="lx-tile-v" data-k="files"></div><div class="lx-tile-l">Files</div></div>',
    '      <div class="lx-tile"><div class="lx-tile-v" data-k="speed"></div><div class="lx-tile-l">Rows per second</div></div>',
    '      <div class="lx-tile"><div class="lx-tile-v" data-k="eta"></div><div class="lx-tile-l">Time left</div></div>',
    '    </div>',
    '    <div class="lx-stats"></div>',
    '  </div>',
    '  <pre class="lx-log" aria-live="polite"></pre>',
    '  </div></div>',
    '</div>'
  ].join('\n');

  function splunkWebBase(loc) {
    var p = loc.pathname;
    var i = p.indexOf('/app/');
    return i >= 0 ? p.slice(0, i) : '/en-US';
  }

  function mount(rootEl, opts) {
    opts = opts || {};
    var win = opts.window || window;
    var doc = rootEl.ownerDocument;
    rootEl.innerHTML = FORM_HTML;
    var $ = function (sel) { return rootEl.querySelector(sel); };
    var field = function (n) { return rootEl.querySelector('[name="' + n + '"]'); };
    var logEl = $('.lx-log');
    var statusEl = $('.lx-status');
    $('.lx-version').textContent = 'v' + VERSION;
    var statsEl = $('.lx-stats');
    var barEl = $('.lx-bar-fill');
    var btnFolder = $('.lx-start-folder');
    var btnDl = $('.lx-start-dl');
    var btnStop = $('.lx-stop');
    var btnEstimate = $('.lx-estimate');
    var btnVerify = $('.lx-verify');
    var resumeEl = $('.lx-resume');
    var checkpoints = opts.checkpoints || localStorageCheckpoints(win.localStorage);
    var hasFolderApi = typeof win.showDirectoryPicker === 'function' && win.isSecureContext !== false;
    var hasGzip = typeof win.CompressionStream === 'function';
    var controller = null;
    var pageTitle = doc.title || 'Large Export';
    var lastPct = null;
    var folders = folderMemory(win);

    /** Tell the user how it ended: in the tab title always, as a desktop notification if the tab is hidden. */
    function announce(title, body) {
      lastPct = null;
      doc.title = title + ' - ' + pageTitle;
      try {
        if (field('notify').checked && doc.visibilityState !== 'visible' && win.Notification && win.Notification.permission === 'granted') {
          var n = new win.Notification('Large Export: ' + title, { body: body, tag: 'large-export' });
          n.onclick = function () { win.focus(); n.close(); };
        }
      } catch (ignore) { /* notifications are optional */ }
    }

    function prepareBrowser() {
      try {
        win.localStorage.setItem('large_export:notify', field('notify').checked ? '1' : '0');
        if (field('notify').checked && win.Notification && win.Notification.permission === 'default') {
          Promise.resolve(win.Notification.requestPermission()).catch(function () {});
        }
        // Ask the browser not to evict the checkpoint and the remembered folder under storage pressure.
        var st = win.navigator && win.navigator.storage;
        if (st && st.persist) st.persist().catch(function () {});
      } catch (ignore) { /* optional */ }
    }
    // Tests that inject their own API or sink run on the page.
    var canUseWorker = opts.worker !== false && !opts.apiFactory && !opts.downloadSinkFactory && typeof win.Worker === 'function';

    var caps = [];
    if (!hasFolderApi) caps.push('This browser cannot write to a folder directly, so each part is downloaded separately and held in memory until done. Keep parts small (e.g. 250MB) or use Chrome/Edge.');
    if (!hasGzip) caps.push('This browser has no built-in gzip (CompressionStream), so compression is disabled.');
    $('.lx-caps').textContent = caps.join(' ');
    if (!hasFolderApi) { btnFolder.disabled = true; field('maxBytes').value = '250MB'; }
    if (!hasGzip) { field('gzip').checked = false; field('gzip').disabled = true; }

    try { if (win.localStorage.getItem('large_export:notify') === '0') field('notify').checked = false; } catch (ignore) { /* default on */ }

    rootEl.querySelectorAll('input[name="lx-mode"]').forEach(function (r) {
      r.addEventListener('change', function () {
        var sidMode = rootEl.querySelector('input[name="lx-mode"]:checked').value === 'sid';
        $('.lx-mode-search').hidden = sidMode;
        $('.lx-mode-sid').hidden = !sidMode;
      });
    });

    function log(level, msg) {
      var line = doc.createElement('div');
      line.className = 'lx-log-' + level;
      line.textContent = new Date().toLocaleTimeString() + '  ' + msg;
      // Follow the newest line only if the reader has not scrolled up; one scroll per frame.
      if (!logScrollQueued) {
        var atEnd = logEl.scrollHeight - logEl.scrollTop - logEl.clientHeight < 40;
        if (atEnd) {
          logScrollQueued = true;
          nextFrame(function () { logScrollQueued = false; logEl.scrollTop = logEl.scrollHeight; });
        }
      }
      logEl.appendChild(line);
      while (logEl.childNodes.length > 2000) logEl.removeChild(logEl.firstChild);
    }
    var logScrollQueued = false;
    // Runs fn before the next repaint (or soon, where the page is in the background).
    function nextFrame(fn) {
      var done = false;
      var run = function () { if (!done) { done = true; fn(); } };
      if (win.requestAnimationFrame) win.requestAnimationFrame(run);
      win.setTimeout(run, 250);
    }

    // The badge on the status card: run, wait, done, paused or error.
    function setState(kind, text) {
      statusEl.setAttribute('data-state', kind);
      $('.lx-state').textContent = text;
    }
    function setPct(frac) {
      $('.lx-pct').textContent = frac === null ? '' : Math.floor(Math.min(1, Math.max(0, frac)) * 100) + '%';
    }
    var tiles = {};
    Array.prototype.forEach.call(rootEl.querySelectorAll('.lx-tile-v'), function (el) { tiles[el.getAttribute('data-k')] = el; });
    function tile(key, text) { if (tiles[key].textContent !== text) tiles[key].textContent = text; }
    var PHASES = { searching: 'Searching', downloading: 'Downloading', writing: 'Writing', done: 'Finishing' };

    // Progress can arrive many times a second: only the latest is drawn, once per frame.
    var pendingProgress = null;
    function onProgress(p) {
      var queued = pendingProgress !== null;
      pendingProgress = p;
      if (p.phase === 'done') { drawProgress(); return; }
      if (!queued) nextFrame(drawProgress);
    }
    function drawProgress() {
      var p = pendingProgress;
      pendingProgress = null;
      if (!p) return;
      statusEl.hidden = false;
      var frac = p.phase === 'done' ? 1 : p.fraction;
      barEl.style.width = (Math.min(1, frac) * 100).toFixed(1) + '%';
      setState('run', PHASES[p.phase] || 'Exporting');
      setPct(frac);
      $('.lx-tiles').hidden = false;
      tile('slices', p.slicesDone.toLocaleString() + ' / ' + p.slicesTotal.toLocaleString());
      tile('rows', p.rows.toLocaleString());
      tile('size', formatBytes(p.bytes));
      tile('files', String(p.parts));
      tile('speed', Math.round(p.rowsPerSec).toLocaleString());
      tile('eta', p.etaSec ? formatDuration(p.etaSec) : '-');
      statsEl.textContent = [
        'Slices ' + p.slicesDone.toLocaleString() + ' / ' + p.slicesTotal.toLocaleString() + ' done' + (p.phase ? ' (' + p.phase + (p.jobProgress !== undefined && p.phase === 'searching' ? ' ' + Math.round(p.jobProgress * 100) + '%' : '') + ')' : ''),
        p.rows.toLocaleString() + ' rows',
        formatBytes(p.bytes) + ' uncompressed',
        p.parts + ' file(s)',
        Math.round(p.rowsPerSec).toLocaleString() + ' rows/s'
      ].concat(p.etaSec ? ['about ' + formatDuration(p.etaSec) + ' left'] : []).join('  |  ');
      var pct = Math.floor(Math.min(1, frac) * 100) + '%';
      if (pct !== lastPct) { lastPct = pct; doc.title = pct + ' - ' + pageTitle; }
    }

    function readConfig() {
      var sidMode = rootEl.querySelector('input[name="lx-mode"]:checked').value === 'sid';
      var cfg = {
        app: field('app').value.trim() || 'search',
        format: field('format').value,
        gzip: field('gzip').checked,
        dropInternal: field('dropInternal').checked,
        maxBytes: parseSize(field('maxBytes').value),
        maxRows: parseInt(field('maxRows').value, 10) || 0,
        pageSize: parseInt(field('pageSize').value, 10) || 50000,
        pageParallel: parseInt(field('pageParallel').value, 10) || 4,
        prefix: field('prefix').value.trim() || undefined,
        fieldList: field('fieldList').value.split(',').map(function (s) { return s.trim(); }).filter(Boolean),
        hash: field('hash').checked,
        bom: field('bom').checked,
        timeFormat: field('timeFormat').value,
        maxRequestsPerSec: Math.max(0, parseFloat(field('maxRequestsPerSec').value) || 0)
      };
      if (sidMode) {
        cfg.sid = field('sid').value.trim();
        if (!cfg.sid) throw new Error('Enter a search job ID');
      } else {
        cfg.search = field('search').value;
        cfg.earliest = toSplunkTime(field('earliest').value, field('timeZone').value);
        cfg.latest = toSplunkTime(field('latest').value, field('timeZone').value);
        cfg.sliceSec = parseDuration(field('slice').value);
        cfg.parallel = parseInt(field('parallel').value, 10) || 1;
        cfg.maxCount = parseInt(field('maxCount').value, 10) || 0;
        cfg.allFields = field('allFields').checked;
        cfg.order = field('order').value;
        cfg.searchMode = field('searchMode').value;
        cfg.autoSlice = field('autoSlice').checked;
        cfg.targetRows = parseInt(field('targetRows').value, 10) || 200000;
        cfg.countCheck = field('countCheck').checked;
        cfg.auditTag = field('auditTag').checked;
      }
      return cfg;
    }

    function setRunning(running) {
      // Drives the small "working" animation (large_export.css).
      statusEl.classList.toggle('lx-working', !!running);
      if (running) { setState('run', 'Working'); setPct(null); $('.lx-tiles').hidden = true; }
      else if (statusEl.getAttribute('data-state') === 'run') setState('paused', 'Stopped');
      btnFolder.disabled = running || !hasFolderApi;
      btnDl.disabled = running;
      btnStop.disabled = !running;
      btnEstimate.disabled = running;
      btnVerify.disabled = running || !hasFolderApi;
      $('.lx-resume-folder').disabled = running;
      $('.lx-start-azure').disabled = running;
      $('.lx-settings-import').disabled = running;
      $('.lx-queue-add').disabled = running && !queueRunning;
      $('.lx-queue-run').disabled = running || !hasFolderApi || !loadQueue().length;
      $('.lx-fields-pick').disabled = running;
      $('.lx-saved-load').disabled = running;
      rootEl.querySelectorAll('.lx-resume button').forEach(function (b) { b.disabled = running; });
    }

    function showResume() {
      var cp = checkpoints.load();
      if (cp && cp.version !== CHECKPOINT_VERSION) { checkpoints.clear(); cp = null; }
      if (!cp || !cp.config) { resumeEl.hidden = true; resumeEl.innerHTML = ''; return; }
      resumeEl.hidden = false;
      resumeEl.innerHTML = '';
      var txt = doc.createElement('span');
      var rows = cp.parts.reduce(function (a, p) { return a + p[0]; }, 0);
      var at = cp.window && cp.window[0] && cp.window[0].earliest ? ', continuing from ' + new Date(cp.window[0].earliest * 1000).toISOString() : '';
      txt.textContent = 'An unfinished export "' + cp.config.prefix + '" can be resumed: ' + cp.parts.length + ' file(s), ' + rows.toLocaleString() + ' rows saved' + at + '. "Resume into folder" continues in the same folder (the browser may ask you to allow access again, or to choose it). ';
      resumeEl.appendChild(txt);
      if (hasFolderApi) {
        var b1 = doc.createElement('button');
        b1.className = 'btn btn-primary';
        b1.textContent = 'Resume into folder';
        b1.addEventListener('click', function () { start('folder', cp); });
        resumeEl.appendChild(b1);
      }
      if (loadDest() === 'azure') {
        var bz = doc.createElement('button');
        bz.className = 'btn btn-primary';
        bz.textContent = 'Resume upload to Azure';
        bz.title = 'Paste the container SAS URL in "Upload to Azure Blob storage" first.';
        bz.addEventListener('click', function () { start('azure', cp); });
        resumeEl.appendChild(bz);
      }
      var b2 = doc.createElement('button');
      b2.className = 'btn';
      b2.textContent = 'Resume (download parts)';
      b2.addEventListener('click', function () { start('download', cp); });
      resumeEl.appendChild(b2);
      var b3 = doc.createElement('button');
      b3.className = 'btn';
      b3.textContent = 'Discard';
      b3.addEventListener('click', function () {
        // The job of an interrupted slice is kept alive for resuming; free it.
        if (cp.resume && cp.resume.sid) makeApi(cp.config.app).deleteJob(cp.resume.sid).catch(function () {});
        cleanupJobs(makeApi(cp.config.app), cp.exportId, null);
        checkpoints.clear();
        folders.clear();
        showResume();
      });
      resumeEl.appendChild(b3);
    }

    function makeApi(app) {
      return (opts.apiFactory || function (o) { return new SplunkWebApi(o); })({
        base: opts.base || splunkWebBase(win.location), app: app, document: doc
      });
    }

    function workerUrl() {
      if (opts.workerUrl) return opts.workerUrl;
      var scripts = doc.querySelectorAll('script[src]');
      for (var i = 0; i < scripts.length; i++) {
        if (/(^|\/)large_export\.js(\?|$)/.test(scripts[i].src)) return scripts[i].src;
      }
      return (opts.base || splunkWebBase(win.location)) + '/static/app/large_export/large_export.js';
    }

    /** The folder of the unfinished export, if the browser still lets us write to it. */
    async function rememberedFolder() {
      var dir = await folders.get();
      if (!dir || typeof dir.requestPermission !== 'function') return null;
      try {
        return (await dir.requestPermission({ mode: 'readwrite' })) === 'granted' ? dir : null;
      } catch (e) { return null; }
    }

    /** o.dir: write into this folder without asking (queue, resume from a folder). Resolves true when the export finished. */
    async function start(kind, resumeFrom, o) {
      o = o || {};
      var cfg = null;
      var awake = null;
      try {
        prepareBrowser();
        // First, so that a second tab can never touch a running export's checkpoint or jobs.
        awake = await keepAwake(win, doc);
        if (awake.busy) throw new Error('Another tab or window is already running an export on this Splunk site. Wait for it to finish, or pause it first.');
        if (!resumeFrom) {
          cfg = readConfig();
          if (cfg.gzip && !hasGzip) cfg.gzip = false;
          var old = checkpoints.load();
          if (old && !o.noConfirm && !win.confirm('Starting a new export discards the unfinished one. Continue?')) return false;
          if (old && old.resume && old.resume.sid) makeApi(old.config.app).deleteJob(old.resume.sid).catch(function () {});
          if (old) cleanupJobs(makeApi(old.config.app), old.exportId, null);
          saveSettings();
        } else if (resumeFrom.config.gzip && !hasGzip) {
          throw new Error('This export used gzip, which this browser cannot do');
        }
        var dir = null;
        if (kind === 'folder') {
          if (o.dir) dir = o.dir;
          else if (resumeFrom) dir = await rememberedFolder();
          var reused = !!dir && !o.dir;
          if (!dir) dir = await chooseFolder(win);
          setRunning(true);
          await checkFolderWritable(dir);
          folders.set(dir);
        }
        var azureUrl = null, azureSink = null;
        if (kind === 'azure') {
          azureUrl = $('.lx-azure-url').value.trim();
          if (!azureUrl) throw new Error(resumeFrom ? 'Paste the container SAS URL under "Upload to Azure Blob storage" to resume the upload. It is not saved in the browser.' : 'Paste a container SAS URL under "Upload to Azure Blob storage".');
          parseBlobUrl(azureUrl);
        }
        controller = new AbortController();
        setRunning(true);
        logEl.textContent = '';
        hideRedo();
        if (reused) log('info', 'Continuing in the same folder ("' + dir.name + '").');
        await waitForStartTime(controller.signal);
        if (kind === 'azure') {
          azureSink = azureSinkFactory(azureUrl, { signal: controller.signal, log: log });
          log('info', 'Checking that the container accepts files...');
          await azureSink.check((resumeFrom ? resumeFrom.config : cfg).prefix);
          log('info', 'Uploading to ' + azureSink.where + '.');
        }
        saveDest(kind);
        win.onbeforeunload = function () { return 'An export is running.'; };

        var app = resumeFrom ? resumeFrom.config.app : cfg.app;
        // What the signed-in user's roles allow; parallel jobs are lowered to fit.
        if (!resumeFrom && !cfg.sid) {
          try {
            var pf = await preflight(makeApi(app), cfg, controller.signal);
            pf.notes.forEach(function (n) { log(n[0], n[1]); });
            cfg.parallel = pf.parallel;
            if (pf.username) cfg.exportedBy = pf.username;
          } catch (e) { if (isAbort(e)) throw e; }
        }
        var manifest;
        var worker = canUseWorker ? await startWorker(win, workerUrl()) : null;
        if (worker) {
          try {
            log('info', 'Running in a background worker.');
            manifest = await runInWorker(worker, {
              config: cfg, resumeFrom: resumeFrom, dir: dir, azure: azureUrl,
              api: { base: opts.base || splunkWebBase(win.location), app: app, formKey: csrfToken(doc) }
            }, {
              checkpoints: checkpoints, log: log, onProgress: onProgress, signal: controller.signal,
              onFile: function (name, blob) { saveBlob(doc, name, blob); },
              formKey: function () { return csrfToken(doc); }
            });
          } catch (e) {
            if (!e.notStarted) throw e;
            worker = null;
          }
        }
        if (!worker) {
          log('info', 'Running on the page (no background worker available). Keep this tab visible for best speed.');
          manifest = await runExport({
            api: makeApi(app),
            sinkFactory: azureSink || (dir ? directorySinkFactory(dir) : (opts.downloadSinkFactory || downloadSinkFactory)(doc)),
            config: cfg, resumeFrom: resumeFrom, writeLog: true,
            checkpoints: checkpoints, signal: controller.signal, log: log, onProgress: onProgress
          });
        }
        folders.clear();
        saveDest(null);
        rememberLast(resumeFrom ? resumeFrom.config : cfg, manifest, resumeFrom ? '' : profileSel.value);
        showRedo(resumeFrom ? resumeFrom.config : cfg, manifest);
        if (manifest.warnings.length) log('warn', manifest.warnings.length + ' warning(s); see the manifest file.');
        pendingProgress = null;
        setState('done', 'Finished');
        setPct(1);
        tile('eta', '-');
        announce('Done', manifest.rows.toLocaleString() + ' rows in ' + manifest.parts.length + ' file(s)' + (manifest.warnings.length ? ', ' + manifest.warnings.length + ' warning(s)' : '') + '.');
        return true;
      } catch (e) {
        pendingProgress = null;   // a progress update still waiting to be drawn must not overwrite the end state
        setState(isAbort(e) ? 'paused' : 'error', isAbort(e) ? (waitingForStart || !controller ? 'Cancelled' : 'Paused') : 'Stopped with an error');
        if (isAbort(e) && waitingForStart) log('warn', 'Cancelled before the start time.');
        else if (isAbort(e) && !controller) log('warn', 'Cancelled.');
        else if (isAbort(e)) { log('warn', 'Paused. Everything up to the last completed file is saved; use Resume to continue.'); announce('Paused', 'Use Resume to continue.'); }
        else {
          log('error', e.message || String(e));
          var saved = !!checkpoints.load();
          if (saved) log('info', 'Progress saved; you can resume.');
          if (controller) announce('Stopped', (e.message || String(e)).slice(0, 200) + (saved ? ' Progress is saved; use Resume.' : ''));
        }
        // Downloaded parts have no folder to keep a resume file in: download it, so the
        // export can be continued in another browser or after browser data is cleared.
        if (kind === 'download' && !waitingForStart) {
          try {
            var st = checkpoints.load();
            if (st && st.config) {
              saveBlob(doc, st.config.prefix + '_resume.json', new Blob([JSON.stringify(st)], { type: 'application/json' }));
              log('info', 'Downloaded ' + st.config.prefix + '_resume.json. Keep it with the parts: "Resume from a file" continues the export from it, also in another browser.');
            }
          } catch (ignore) { /* optional */ }
        }
      } finally {
        waitingForStart = false;
        if (awake && awake.release) awake.release();
        win.onbeforeunload = null;
        controller = null;
        setRunning(false);
        showResume();
        showSinceLast();
      }
      return false;
    }

    // ---- where the unfinished export is going (folder, download, azure) ----
    var DEST_KEY = 'large_export:dest:v1';
    function loadDest() { try { return win.localStorage.getItem(DEST_KEY) || ''; } catch (e) { return ''; } }
    function saveDest(kind) { try { if (kind) win.localStorage.setItem(DEST_KEY, kind); else win.localStorage.removeItem(DEST_KEY); } catch (ignore) { /* optional */ } }

    // ---- start at a set time ----
    var waitingForStart = false;
    async function waitForStartTime(signal) {
      var v = $('.lx-start-at').value;
      if (!v) return;
      var at = new Date(v).getTime();
      if (!(at > Date.now())) return;
      waitingForStart = true;
      setState('wait', 'Scheduled');
      log('info', 'Waiting until ' + new Date(at).toLocaleString() + ' to start. Keep this tab open (it may be in the background) and the computer awake; Pause cancels.');
      statusEl.hidden = false;
      while (Date.now() < at) {
        statsEl.textContent = 'Starts in ' + formatDuration(Math.ceil((at - Date.now()) / 1000)) + '.';
        // Short steps: timers in a background tab can be late, and the clock may jump after sleep.
        await sleep(Math.min(15000, Math.max(100, at - Date.now())), signal);
      }
      waitingForStart = false;
      statsEl.textContent = '';
      log('info', 'Starting now.');
    }

    // ---- slices with warnings: export them again on their own ----
    var redoEl = $('.lx-redo');
    function hideRedo() { redoEl.hidden = true; redoEl.innerHTML = ''; }
    function redoSnapshot(cfg, w, k) {
      var snap = snapshot();
      snap.sidMode = false;
      snap.search = cfg.search;
      snap.app = cfg.app;
      snap.earliest = String(w.earliest);
      snap.latest = String(w.latest);
      snap.slice = '0';
      snap.autoSlice = false;
      snap.prefix = cfg.prefix + '_redo' + k;
      return snap;
    }
    function queueRedo(snaps) {
      var q = loadQueue();
      var have = {};
      q.forEach(function (it) { have[it.prefix] = true; });
      var added = snaps.filter(function (sn) { return !have[sn.prefix]; });
      saveQueue(q.concat(added));
      log('info', added.length + ' slice(s) added to the queue as separate exports (prefix ' + (added[0] ? added[0].prefix.replace(/\d+$/, 'N') : '-') + '). Run the queue to export them again.');
    }
    function showRedo(cfg, manifest) {
      hideRedo();
      var list = (manifest && manifest.slicesWithWarnings) || [];
      if (!list.length || !cfg || !cfg.search) return;
      redoEl.hidden = false;
      var head = doc.createElement('div');
      head.textContent = list.length + ' slice(s) had warnings. Each can be exported again on its own, into new files:';
      redoEl.appendChild(head);
      list.slice(0, 20).forEach(function (w, i) {
        var row = doc.createElement('div');
        row.className = 'lx-redo-item';
        var t = doc.createElement('span');
        t.textContent = utcText(new Date(w.earliest * 1000)) + ' to ' + utcText(new Date(w.latest * 1000)) + ' ';
        row.appendChild(t);
        var b = doc.createElement('button');
        b.className = 'btn';
        b.textContent = 'Add to queue';
        b.addEventListener('click', function () { queueRedo([redoSnapshot(cfg, w, i + 1)]); b.disabled = true; });
        row.appendChild(b);
        redoEl.appendChild(row);
      });
      if (list.length > 1) {
        var all = doc.createElement('button');
        all.className = 'btn lx-redo-all';
        all.textContent = 'Add all ' + list.length + ' to the queue';
        all.addEventListener('click', function () { queueRedo(list.map(function (w, i) { return redoSnapshot(cfg, w, i + 1); })); all.disabled = true; });
        redoEl.appendChild(all);
      }
    }

    // ---- remembered settings and links from elsewhere -----------------
    var SETTINGS_KEY = 'large_export:settings:v1';
    var SETTING_FIELDS = ['search', 'earliest', 'latest', 'slice', 'parallel', 'app', 'maxCount', 'timeZone', 'searchMode', 'targetRows', 'autoSlice', 'countCheck', 'auditTag',
      'allFields', 'format', 'order', 'maxBytes', 'maxRows', 'pageSize', 'pageParallel', 'fieldList', 'gzip', 'hash', 'dropInternal', 'timeFormat', 'bom', 'maxRequestsPerSec'];

    function setField(name, value) {
      var el = field(name);
      if (!el || value === undefined || value === null) return;
      if (el.type === 'checkbox') el.checked = value === true || value === '1' || value === 'true';
      else if (!el.disabled) el.value = String(value);
    }

    function setMode(sidMode) {
      rootEl.querySelector('input[name="lx-mode"][value="' + (sidMode ? 'sid' : 'search') + '"]').checked = true;
      $('.lx-mode-search').hidden = sidMode;
      $('.lx-mode-sid').hidden = !sidMode;
    }

    function saveSettings() {
      try {
        var out = {};
        SETTING_FIELDS.forEach(function (n) { var el = field(n); out[n] = el.type === 'checkbox' ? el.checked : el.value; });
        win.localStorage.setItem(SETTINGS_KEY, JSON.stringify(out));
      } catch (ignore) { /* optional */ }
    }

    function restoreSettings() {
      try {
        var saved = JSON.parse(win.localStorage.getItem(SETTINGS_KEY) || 'null');
        if (saved) SETTING_FIELDS.forEach(function (n) { if (field(n).type !== 'checkbox' || !field(n).disabled) setField(n, saved[n]); });
      } catch (ignore) { /* start from the defaults */ }
      // A link can prefill the form: ...?search=index%3Dweb&earliest=-7d%40d&latest=%40d  or  ...?sid=<job id>
      try {
        var q = new URLSearchParams(win.location.search);
        var linked = false;
        ['search', 'earliest', 'latest', 'slice', 'app', 'format', 'order', 'prefix', 'sid'].forEach(function (n) {
          var v = q.get(n);
          if (v === null) v = q.get('form.' + n);
          if (v === null) return;
          setField(n, v);
          linked = true;
        });
        var fl = q.get('fields');
        if (fl !== null) { setField('fieldList', fl); linked = true; }
        if (q.get('sid') || q.get('form.sid')) setMode(true);
        else if (linked) setMode(false);
        if (linked) log('info', 'The form was filled in from the link. Check the settings, then start.');
      } catch (ignore) { /* no usable query string */ }
    }

    // ---- estimate ------------------------------------------------------
    async function estimate() {
      var ctl = new AbortController();
      try {
        var cfg = readConfig();
        controller = ctl;
        setRunning(true);
        logEl.textContent = '';
        log('info', 'Estimating: counting the events and sampling their size...');
        var e = await estimateExport({ api: makeApi(cfg.app), config: cfg, signal: ctl.signal, log: log });
        if (!e.rows) { log('warn', 'The search returns no events in this time range.'); return; }
        log('info', 'About ' + e.rows.toLocaleString() + ' rows, ' + formatBytes(e.bytes) + ' uncompressed (' + formatBytes(e.bytesPerRow) + ' per row), in about ' + e.files.toLocaleString() + ' file(s) and ' + e.slices.toLocaleString() + ' search job(s).');
        log('info', 'The busiest ' + formatDuration(e.span) + ' holds ' + e.maxBucket.toLocaleString() + ' events.');
        if (cfg.maxCount > 0 && e.maxBucket > cfg.maxCount) log('warn', 'That is more than max_count (' + cfg.maxCount.toLocaleString() + '): raise max_count or narrow the search, or that period will be truncated.');
        var perSlice = e.rows / Math.max(1, e.slices);
        if (!cfg.autoSlice && cfg.sliceSec > 0 && perSlice > 1000000) log('warn', 'That is about ' + Math.round(perSlice).toLocaleString() + ' rows per slice. Use a smaller slice size, or tick "Size slices automatically".');
      } catch (err) {
        log(isAbort(err) ? 'warn' : 'error', isAbort(err) ? 'Estimate cancelled.' : (err.message || String(err)));
      } finally {
        controller = null;
        setRunning(false);
      }
    }

    // ---- verify --------------------------------------------------------
    async function verify() {
      var ctl = new AbortController();
      try {
        var dir;
        try {
          dir = await win.showDirectoryPicker({ id: 'large-export', mode: 'read' });
        } catch (e) {
          if (isAbort(e)) return;
          throw new Error('The browser did not allow access to a folder (' + (e.name || 'error') + ': ' + e.message + '). ' + FOLDER_HELP);
        }
        controller = ctl;
        setRunning(true);
        logEl.textContent = '';
        statusEl.hidden = false;
        log('info', 'Verifying the folder "' + dir.name + '"...');
        var r = await verifyExport(folderReader(dir), {
          signal: ctl.signal, log: log,
          onProgress: function (done, total) {
            barEl.style.width = (total ? done / total * 100 : 100).toFixed(1) + '%';
            statsEl.textContent = 'Verifying: ' + formatBytes(done) + ' of ' + formatBytes(total);
            setState('run', 'Verifying');
            setPct(total ? done / total : 1);
          }
        });
        r.problems.forEach(function (p) { log('error', p); });
        r.extras.forEach(function (n) { log('warn', 'Leftover file that is not part of the export: ' + n); });
        if (r.ok) log('info', 'Verified: ' + r.files.toLocaleString() + ' file(s), ' + r.rows.toLocaleString() + ' rows, ' + formatBytes(r.bytes) + ' on disk. Everything matches the manifest.');
        else log('error', 'Verification failed: ' + r.problems.length + ' problem(s).');
        setState(r.ok ? 'done' : 'error', r.ok ? 'Verified' : 'Verification failed');
      } catch (err) {
        setState(isAbort(err) ? 'paused' : 'error', isAbort(err) ? 'Cancelled' : 'Stopped with an error');
        log(isAbort(err) ? 'warn' : 'error', isAbort(err) ? 'Verification cancelled.' : (err.message || String(err)));
      } finally {
        controller = null;
        setRunning(false);
      }
    }

    // ---- keep the job of a paused export alive -------------------------
    function touchPausedJob() {
      if (controller) return;
      var cp = checkpoints.load();
      if (cp && cp.config && cp.resume && cp.resume.sid) makeApi(cp.config.app).touchJob(cp.resume.sid).catch(function () {});
    }
    win.setInterval(touchPausedJob, opts.touchIntervalMs || 10 * 60 * 1000);

    // ---- date and time pickers for Earliest / Latest -----------------
    // The text box stays the source of truth: it takes relative times, and a
    // picked date is written into it as local time with its UTC offset.
    var tzSelect = field('timeZone');
    var localZone = '';
    try { localZone = new Intl.DateTimeFormat().resolvedOptions().timeZone || ''; } catch (e) { /* older browser */ }
    (function fillZones() {
      var zones = [];
      try { zones = Intl.supportedValuesOf('timeZone'); } catch (e) { /* older browser: computer's zone and UTC only */ }
      var html = '<option value="">This computer' + (localZone ? ' (' + localZone + ')' : '') + '</option><option value="UTC">UTC</option>';
      zones.forEach(function (z) { if (z !== 'UTC') html += '<option value="' + z + '">' + z + '</option>'; });
      tzSelect.innerHTML = html;
    })();
    function zone() { return tzSelect.value; }
    function showUtc() {
      ['earliest', 'latest'].forEach(function (name) {
        var v = field(name).value.trim();
        var d = parseAbsoluteTime(v, zone());
        var txt;
        if (d) txt = utcText(d);
        else if (/^\d+(\.\d+)?$/.test(v)) txt = utcText(new Date(parseFloat(v) * 1000)) + ' (epoch)';
        else if (!v) txt = name === 'earliest' ? 'not set (all time)' : 'not set (now)';
        else txt = '"' + v + '" is a relative time: Splunk works it out when the export starts';
        $('.lx-utc-' + name).textContent = txt;
      });
      var off = offsetText(zoneOffsetMinutes(parseAbsoluteTime(field('earliest').value, zone()) || new Date(), zone()));
      $('.lx-time-hint').textContent = 'Earliest / Latest: type a relative time (-7d@d, @d, now) or pick a date and time. Picked times are in ' +
        (zone() || 'this computer\'s time zone' + (localZone ? ' (' + localZone + ')' : '')) + ', UTC' + off + '.';
    }
    function syncPicker(picker) {
      var d = parseAbsoluteTime(field(picker.getAttribute('data-for')).value, zone());
      picker.value = d ? zonedIso(d, zone()).slice(0, 16) : '';
    }
    var pickers = rootEl.querySelectorAll('.lx-dt');
    pickers.forEach(function (picker) {
      var text = field(picker.getAttribute('data-for'));
      picker.addEventListener('change', function () {
        var d = parseAbsoluteTime(picker.value, zone());
        if (d) text.value = zonedIso(d, zone());
        showUtc();
      });
      text.addEventListener('input', function () { syncPicker(picker); showUtc(); });
    });
    // Changing the zone keeps the picked clock time and moves the instant.
    tzSelect.addEventListener('change', function () {
      pickers.forEach(function (picker) {
        var d = parseAbsoluteTime(picker.value, zone());
        if (d) field(picker.getAttribute('data-for')).value = zonedIso(d, zone());
      });
      showUtc();
    });

    // ---- range summary: length of the range and number of slices, or what is wrong with it ----
    function epochOf(name) {
      var v = field(name).value.trim();
      var d = parseAbsoluteTime(v, zone());
      if (d) return d.getTime() / 1000;
      return /^\d+(\.\d+)?$/.test(v) ? parseFloat(v) : null;
    }
    function showRange() {
      var el = $('.lx-range');
      var e = epochOf('earliest'), l = epochOf('latest');
      el.className = 'lx-range';
      if (e === null || l === null) { el.textContent = ''; return; }
      if (!(l > e)) { el.textContent = 'Earliest is not before Latest: nothing would be exported.'; el.className = 'lx-range lx-bad'; return; }
      var txt = 'Range: ' + formatDuration(l - e);
      try {
        var step = parseDuration(field('slice').value);
        if (step > 0) {
          var n = Math.ceil((l - e) / step);
          txt += ' = ' + n.toLocaleString() + ' slice' + (n === 1 ? '' : 's') + ' of ' + formatDuration(step);
          if (n > 20000) txt += '. That is a lot of searches: consider a larger slice size.';
        } else txt += ', one search (no slicing)';
      } catch (ignore) { txt += ' (the slice size is not valid)'; }
      el.textContent = txt;
    }
    ['earliest', 'latest', 'slice'].forEach(function (n) { field(n).addEventListener('input', showRange); });
    pickers.forEach(function (pk) { pk.addEventListener('change', showRange); });
    tzSelect.addEventListener('change', showRange);

    function setRange(e, l) {
      field('earliest').value = e;
      field('latest').value = l;
      pickers.forEach(syncPicker);
      showUtc();
      showRange();
      showSinceLast();
    }

    // ---- quick ranges ----
    rootEl.querySelectorAll('.lx-q').forEach(function (b) {
      b.addEventListener('click', function () { setRange(b.getAttribute('data-e'), b.getAttribute('data-l')); });
    });

    // ---- "since the last export" of the same search ----
    var LAST_KEY = 'large_export:last:v1';
    function loadLast() { try { return JSON.parse(win.localStorage.getItem(LAST_KEY) || '{}') || {}; } catch (e) { return {}; } }
    function searchKey(spl) { return String(spl || '').replace(/\s+/g, ' ').trim(); }
    function rememberLast(cfg, manifest, profile) {
      try {
        if (!cfg || !cfg.search || !manifest.range) return;
        var all = loadLast();
        var rec = { latest: manifest.range.latest, finishedAt: manifest.finishedAt, prefix: cfg.prefix || '' };
        all[searchKey(cfg.search)] = rec;
        // Saved settings keep their own record, so editing the search text does not lose it.
        if (profile) all['profile:' + profile] = rec;
        var keys = Object.keys(all);
        // Keep the 50 most recent searches.
        keys.sort(function (a, b) { return all[a].finishedAt < all[b].finishedAt ? -1 : 1; }).slice(0, Math.max(0, keys.length - 50)).forEach(function (k) { delete all[k]; });
        win.localStorage.setItem(LAST_KEY, JSON.stringify(all));
      } catch (ignore) { /* optional */ }
    }
    function lastRecord() {
      var all = loadLast();
      var sel = rootEl.querySelector('.lx-profile');
      return (sel && sel.value && all['profile:' + sel.value]) || all[searchKey(field('search').value)];
    }
    function showSinceLast() {
      var btn = $('.lx-since-last');
      var rec = lastRecord();
      btn.hidden = !rec;
      if (rec) btn.textContent = 'Since the last export (' + utcText(new Date(rec.latest * 1000)) + ')';
    }
    $('.lx-since-last').addEventListener('click', function () {
      var rec = lastRecord();
      if (!rec) return;
      // The exact end of the last export, as epoch seconds: no gap and no overlap.
      setRange(String(rec.latest), 'now');
      log('info', 'Earliest is set to where the last export of this search ended (' + utcText(new Date(rec.latest * 1000)) + '). Events that reached Splunk late, with a time before that, are not picked up.');
    });
    field('search').addEventListener('input', showSinceLast);

    // ---- named sets of settings, and the queue (both are snapshots of the form) ----
    function snapshot() {
      var out = { prefix: field('prefix').value, sid: field('sid').value, sidMode: rootEl.querySelector('input[name="lx-mode"]:checked').value === 'sid' };
      SETTING_FIELDS.forEach(function (n) { var el = field(n); out[n] = el.type === 'checkbox' ? el.checked : el.value; });
      return out;
    }
    // ---- "More options" sections: remembered, and opened when they hold a changed setting ----
    var MORE_KEY = 'large_export:more:v1';
    var moreEls = Array.prototype.slice.call(rootEl.querySelectorAll('details.lx-more'));
    function loadMore() { try { return JSON.parse(win.localStorage.getItem(MORE_KEY) || '{}') || {}; } catch (e) { return {}; } }
    function changedIn(d) {
      return Array.prototype.some.call(d.querySelectorAll('input, select'), function (el) {
        if (el.type === 'checkbox') return el.checked !== el.defaultChecked;
        if (el.tagName === 'SELECT') return Array.prototype.some.call(el.options, function (o) { return o.selected !== o.defaultSelected; }) && el.selectedIndex > 0;
        return el.value !== el.defaultValue;
      });
    }
    function openChangedMore() {
      var saved = loadMore();
      moreEls.forEach(function (d) { if (saved[d.getAttribute('data-more')] || changedIn(d)) d.open = true; });
    }
    moreEls.forEach(function (d) {
      d.addEventListener('toggle', function () {
        var saved = loadMore();
        saved[d.getAttribute('data-more')] = d.open;
        try { win.localStorage.setItem(MORE_KEY, JSON.stringify(saved)); } catch (ignore) { /* optional */ }
      });
    });

    function applySnapshot(snap) {
      SETTING_FIELDS.forEach(function (n) { if (field(n).type !== 'checkbox' || !field(n).disabled) setField(n, snap[n]); });
      setField('prefix', snap.prefix || '');
      setField('sid', snap.sid || '');
      setMode(!!snap.sidMode);
      if (tzSelect.selectedIndex < 0) tzSelect.value = '';
      pickers.forEach(syncPicker);
      showUtc();
      showRange();
      showSinceLast();
      openChangedMore();
    }
    var PROFILES_KEY = 'large_export:profiles:v1';
    var profileSel = $('.lx-profile');
    function loadProfiles() { try { return JSON.parse(win.localStorage.getItem(PROFILES_KEY) || '{}') || {}; } catch (e) { return {}; } }
    function showProfiles(selected) {
      var all = loadProfiles();
      profileSel.innerHTML = '';
      var none = doc.createElement('option');
      none.value = '';
      none.textContent = '(none)';
      profileSel.appendChild(none);
      Object.keys(all).sort().forEach(function (name) {
        var op = doc.createElement('option');
        op.value = name;
        op.textContent = name;
        profileSel.appendChild(op);
      });
      profileSel.value = selected && all[selected] ? selected : '';
    }
    profileSel.addEventListener('change', function () {
      var snap = loadProfiles()[profileSel.value];
      if (snap) { applySnapshot(snap); log('info', 'Loaded the saved settings "' + profileSel.value + '".'); }
      showSinceLast();
    });
    $('.lx-profile-save').addEventListener('click', function () {
      var name = win.prompt('Name for these settings:', profileSel.value || '');
      name = name === null ? '' : String(name).trim().slice(0, 80);
      if (!name) return;
      try {
        var all = loadProfiles();
        all[name] = snapshot();
        win.localStorage.setItem(PROFILES_KEY, JSON.stringify(all));
        showProfiles(name);
        log('info', 'Saved the settings as "' + name + '".');
      } catch (e) { log('error', 'Could not save the settings: ' + e.message); }
    });
    $('.lx-profile-delete').addEventListener('click', function () {
      var name = profileSel.value;
      if (!name || !win.confirm('Delete the saved settings "' + name + '"?')) return;
      var all = loadProfiles();
      delete all[name];
      win.localStorage.setItem(PROFILES_KEY, JSON.stringify(all));
      showProfiles('');
    });

    // ---- settings to and from a file (another browser or computer) ----
    $('.lx-settings-export').addEventListener('click', function () {
      var data = { tool: 'large_export', kind: 'settings', version: 1, savedAt: new Date().toISOString(),
        profiles: loadProfiles(), queue: loadQueue(), last: loadLast() };
      try { data.form = JSON.parse(win.localStorage.getItem(SETTINGS_KEY) || 'null'); } catch (ignore) { /* optional */ }
      saveBlob(doc, 'large_export_settings.json', new Blob([JSON.stringify(data, null, 2) + '\n'], { type: 'application/json' }));
      log('info', 'Saved large_export_settings.json: ' + Object.keys(data.profiles).length + ' saved setting(s), ' + data.queue.length + ' queued export(s), ' + Object.keys(data.last).length + ' export history entr(ies). Import it in the other browser with "Import settings".');
    });
    $('.lx-settings-import').addEventListener('click', function () { $('.lx-settings-file').value = ''; $('.lx-settings-file').click(); });
    $('.lx-settings-file').addEventListener('change', async function () {
      var file = this.files && this.files[0];
      if (!file) return;
      try {
        var data = JSON.parse(await file.text());
        if (!data || data.tool !== 'large_export' || data.kind !== 'settings') throw new Error('This is not a settings file from Large Export.');
        var profiles = loadProfiles(), np = 0;
        Object.keys(data.profiles || {}).forEach(function (k) { if (!profiles[k]) np++; profiles[k] = data.profiles[k]; });
        win.localStorage.setItem(PROFILES_KEY, JSON.stringify(profiles));
        var q = loadQueue(), have = {}, nq = 0;
        q.forEach(function (it) { have[it.prefix] = true; });
        (data.queue || []).forEach(function (it) { if (it && it.prefix && !have[it.prefix]) { q.push(it); have[it.prefix] = true; nq++; } });
        saveQueue(q);
        var last = loadLast(), nl = 0;
        Object.keys(data.last || {}).forEach(function (k) {
          var r = data.last[k];
          if (r && (!last[k] || last[k].finishedAt < r.finishedAt)) { last[k] = r; nl++; }
        });
        win.localStorage.setItem(LAST_KEY, JSON.stringify(last));
        showProfiles(profileSel.value);
        showSinceLast();
        log('info', 'Imported ' + Object.keys(data.profiles || {}).length + ' saved setting(s) (' + np + ' new), ' + nq + ' queued export(s) and ' + nl + ' export history entr(ies).');
      } catch (e) { log('error', 'Could not import the settings: ' + e.message); }
    });

    // ---- queue: several exports, one after another, into one folder ----
    var QUEUE_KEY = 'large_export:queue:v1';
    var queueEl = $('.lx-queue');
    var queueRunning = false;
    function loadQueue() { try { return JSON.parse(win.localStorage.getItem(QUEUE_KEY) || '[]') || []; } catch (e) { return []; } }
    function saveQueue(q) { win.localStorage.setItem(QUEUE_KEY, JSON.stringify(q)); showQueue(); }
    function showQueue() {
      var q = loadQueue();
      queueEl.hidden = !q.length;
      queueEl.innerHTML = '';
      q.forEach(function (item, i) {
        var row = doc.createElement('div');
        row.className = 'lx-queue-item';
        var label = doc.createElement('span');
        label.textContent = (i + 1) + '. ' + (item.prefix || '(no prefix)') + ': ' + (item.sidMode ? 'job ' + item.sid : searchKey(item.search).slice(0, 90) + '  [' + item.earliest + ' to ' + item.latest + ']');
        row.appendChild(label);
        var rm = doc.createElement('button');
        rm.className = 'btn';
        rm.textContent = 'Remove';
        rm.disabled = queueRunning;
        rm.addEventListener('click', function () { var cur = loadQueue(); cur.splice(i, 1); saveQueue(cur); });
        row.appendChild(rm);
        queueEl.appendChild(row);
      });
      $('.lx-queue-run').textContent = 'Run queue' + (q.length ? ' (' + q.length + ')' : '');
      $('.lx-queue-run').disabled = !q.length || !hasFolderApi || !!controller;
    }
    $('.lx-queue-add').addEventListener('click', function () {
      try {
        readConfig();   // refuse a form that could not start
        var snap = snapshot();
        if (!snap.prefix.trim()) throw new Error('Give the export a file name prefix before adding it to the queue: every export in the queue goes into the same folder.');
        var q = loadQueue();
        if (q.some(function (it) { return it.prefix.trim() === snap.prefix.trim(); })) throw new Error('The queue already has an export with the prefix "' + snap.prefix.trim() + '". Use another prefix.');
        q.push(snap);
        saveQueue(q);
        log('info', 'Added to the queue (' + q.length + ' waiting).');
      } catch (e) { log('error', e.message); }
    });
    $('.lx-queue-run').addEventListener('click', async function () {
      if (controller || queueRunning || !loadQueue().length) return;
      var dir;
      try {
        dir = await chooseFolder(win);
      } catch (e) { if (!isAbort(e)) log('error', e.message); return; }
      queueRunning = true;
      var done = 0, total = loadQueue().length;
      var summary = [];
      var tried = {};
      var goOn = $('.lx-queue-continue').checked;
      try {
        for (;;) {
          var q = loadQueue();
          var item = q.filter(function (it) { return !tried[it.prefix]; })[0];
          if (!item) break;
          tried[item.prefix] = true;
          applySnapshot(item);
          var name = item.prefix;
          // A failed export before this one has left its checkpoint behind; it is replaced without asking.
          var ok = await start('folder', null, { dir: dir, noConfirm: goOn });
          if (!ok) {
            if (!goOn) { summary.push('"' + name + '" did not finish; the queue stopped. ' + (total - done) + ' export(s) are still in the queue.'); break; }
            summary.push('"' + name + '" did not finish; it stays in the queue, and "Resume from a folder" can continue it from ' + name + '_resume.json. Going on with the next export.');
            continue;
          }
          done++;
          summary.push('"' + name + '" finished.');
          saveQueue(loadQueue().filter(function (it) { return it.prefix !== name; }));
        }
      } finally {
        queueRunning = false;
        showQueue();
        setRunning(false);
        summary.forEach(function (line) { log('info', 'Queue: ' + line); });
        if (done === total) log('info', 'Queue: all ' + total + ' export(s) finished.');
      }
    });

    // ---- resume from the resume file in a folder ----
    async function resumeFromState(st, name, how) {
      if (st.complete) throw new Error('That export is already finished.');
      if (st.version !== CHECKPOINT_VERSION || !st.config) throw new Error(name + ' was written by an incompatible version of the app.');
      var mine = checkpoints.load();
      if (mine && mine.exportId !== st.exportId && !win.confirm('This browser has another unfinished export ("' + mine.config.prefix + '"). Resuming this one discards it. Continue?')) return;
      await how(st);
    }
    $('.lx-resume-file').addEventListener('change', async function () {
      var file = this.files && this.files[0];
      if (!file) return;
      try {
        var st = JSON.parse(await file.text());
        // The parts were downloaded: carry on downloading the rest.
        await resumeFromState(st, file.name, function (x) { return start('download', x); });
      } catch (e) { if (!isAbort(e)) log('error', e.message || String(e)); }
    });
    $('.lx-resume-folder').addEventListener('click', async function () {
      if (controller) return;
      if (!hasFolderApi) { $('.lx-resume-file').value = ''; $('.lx-resume-file').click(); return; }
      try {
        var dir = await chooseFolder(win);
        var names = [];
        for await (var entry of dir.values()) { if (entry.kind === 'file' && /_resume\.json$/.test(entry.name)) names.push(entry.name); }
        if (!names.length) throw new Error('This folder has no resume file (*_resume.json). A finished export has none; an unfinished one written in "download parts" mode has none either.');
        if (names.length > 1) throw new Error('This folder has ' + names.length + ' unfinished exports (' + names.sort().join(', ') + '). Move the files of the one you want to continue into a folder of their own.');
        var st = JSON.parse(await (await (await dir.getFileHandle(names[0])).getFile()).text());
        await resumeFromState(st, names[0], function (x) { return start('folder', x, { dir: dir }); });
      } catch (e) {
        if (!isAbort(e)) log('error', e.message || String(e));
      }
    });

    // ---- load a saved search ----
    var savedSel = $('.lx-saved');
    var savedList = [];
    $('.lx-saved-load').addEventListener('click', async function () {
      try {
        savedList = await makeApi(field('app').value.trim() || 'search').savedSearches();
        savedFilter.value = '';
        showSaved();
        savedSel.hidden = false;
        savedFilter.hidden = !savedList.length;
      } catch (e) { log('error', 'Could not list the saved searches: ' + e.message); }
    });
    var savedFilter = $('.lx-saved-filter');
    function showSaved() {
      var words = savedFilter.value.toLowerCase().split(/\s+/).filter(Boolean);
      savedSel.innerHTML = '';
      var first = doc.createElement('option');
      first.value = '';
      savedSel.appendChild(first);
      var shown = 0;
      savedList.forEach(function (sv, i) {
        var hay = (sv.name + ' ' + sv.search).toLowerCase();
        if (!words.every(function (w) { return hay.indexOf(w) >= 0; })) return;
        var op = doc.createElement('option');
        op.value = String(i);
        op.textContent = sv.name;
        savedSel.appendChild(op);
        shown++;
      });
      first.textContent = !savedList.length ? 'No saved searches found' : shown === savedList.length ? 'Choose one of ' + savedList.length + ' saved searches...' : shown + ' of ' + savedList.length + ' saved searches match...';
    }
    savedFilter.addEventListener('input', showSaved);
    savedSel.addEventListener('change', function () {
      var sv = savedList[parseInt(savedSel.value, 10)];
      if (!sv) return;
      field('search').value = sv.search;
      setMode(false);
      if (sv.earliest || sv.latest) setRange(sv.earliest || '', sv.latest || 'now');
      showSinceLast();
      log('info', 'Loaded the saved search "' + sv.name + '"' + (sv.earliest || sv.latest ? ' with its time range.' : '. It has no time range of its own: set Earliest and Latest.'));
    });

    // ---- pick the fields from a sample ----
    var fieldsEl = $('.lx-fields-list');
    function chosenFields() { return field('fieldList').value.split(',').map(function (x) { return x.trim(); }).filter(Boolean); }
    $('.lx-fields-pick').addEventListener('click', async function () {
      var ctl = new AbortController();
      try {
        var cfg = readConfig();
        if (cfg.sid) throw new Error('Picking fields needs a search, not an existing job.');
        controller = ctl;
        setRunning(true);
        log('info', 'Sampling 1,000 results, spread over the time range, to list their fields...');
        var found = await sampleFields(makeApi(cfg.app), cfg, { signal: ctl.signal, rOpts: { signal: ctl.signal, log: log } });
        if (!found.length) { log('warn', 'The sample returned no results in this time range.'); return; }
        var chosen = chosenFields();
        fieldsEl.innerHTML = '';
        fieldsEl.hidden = false;
        found.forEach(function (f) {
          var lab = doc.createElement('label');
          lab.className = 'lx-field';
          var cb = doc.createElement('input');
          cb.type = 'checkbox';
          cb.value = f.field;
          cb.checked = chosen.indexOf(f.field) >= 0;
          cb.addEventListener('change', function () {
            var cur = chosenFields().filter(function (x) { return x !== f.field; });
            if (cb.checked) cur.push(f.field);
            field('fieldList').value = cur.join(', ');
          });
          lab.appendChild(cb);
          lab.appendChild(doc.createTextNode(' ' + f.field + ' (' + f.count.toLocaleString() + ')'));
          fieldsEl.appendChild(lab);
        });
        log('info', found.length + ' field(s) found. Tick the ones to export, in the order you want the columns; leave all unticked to export everything.');
      } catch (e) {
        if (isAbort(e)) log('warn', 'Cancelled.'); else log('error', e.message || String(e));
      } finally {
        controller = null;
        setRunning(false);
      }
    });

    // ---- the time zone from the user's Splunk preferences, as a choice ----
    function offerSplunkZone() {
      makeApi(field('app').value.trim() || 'search').userTimeZone().then(function (tz) {
        if (!tz || !isTimeZone(tz) || rootEl.querySelector('.lx-splunk-tz')) return;
        var keep = tzSelect.value;
        var op = doc.createElement('option');
        op.value = tz;
        op.className = 'lx-splunk-tz';
        op.textContent = 'Splunk profile (' + tz + ')';
        tzSelect.insertBefore(op, tzSelect.options[1] || null);
        // Keep whatever was selected (the new entry is the first with that value).
        tzSelect.value = keep;
      }).catch(function () { /* optional */ });
    }

    restoreSettings();
    openChangedMore();
    if (tzSelect.selectedIndex < 0) tzSelect.value = '';
    pickers.forEach(syncPicker);
    showUtc();
    showRange();
    showProfiles('');
    showQueue();
    showSinceLast();
    if (opts.splunkTimeZone !== false) offerSplunkZone();
    setRunning(false);
    btnEstimate.addEventListener('click', estimate);
    btnVerify.addEventListener('click', verify);
    btnFolder.addEventListener('click', function () { start('folder'); });
    btnDl.addEventListener('click', function () { start('download'); });
    $('.lx-start-azure').addEventListener('click', function () { start('azure'); });
    if (!hasFolderApi) $('.lx-resume-folder').textContent = 'Resume from a file';
    btnStop.addEventListener('click', function () { if (controller) controller.abort(); });
    showResume();
    return { start: start };
  }

  function autoMount() {
    var tries = 0;
    function attempt() {
      var el = document.getElementById('lx-root');
      if (el && !el.getAttribute('data-lx-mounted')) {
        el.setAttribute('data-lx-mounted', '1');
        mount(el);
        return;
      }
      if (++tries < 300) setTimeout(attempt, 100);
    }
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', attempt);
    else attempt();
  }

  return {
    VERSION: VERSION,
    parseDuration: parseDuration,
    parseSize: parseSize,
    formatBytes: formatBytes,
    formatDuration: formatDuration,
    localIso: localIso,
    parseAbsoluteTime: parseAbsoluteTime,
    toSplunkTime: toSplunkTime,
    buildVerifyScript: buildVerifyScript, buildVerifyShScript: buildVerifyShScript, buildSummary: buildSummary,
    azureSinkFactory: azureSinkFactory, parseBlobUrl: parseBlobUrl,
    preflight: preflight, normalizeConfig: normalizeConfig,
    sampleFields: sampleFields,
    folderPickerMessage: folderPickerMessage,
    tsvCell: tsvCell,
    zonedIso: zonedIso,
    zoneOffsetMinutes: zoneOffsetMinutes,
    utcText: utcText,
    retry: retry,
    normalizeSearch: normalizeSearch,
    looksTransforming: looksTransforming,
    planSlices: planSlices,
    csvLine: csvLine,
    PartManager: PartManager,
    SplunkWebApi: SplunkWebApi,
    runExport: runExport,
    estimateExport: estimateExport,
    verifyExport: verifyExport,
    folderReader: folderReader,
    planBoundaries: planBoundaries,
    cleanupJobs: cleanupJobs,
    gzipSink: gzipSink,
    hashingSink: hashingSink,
    Sha256: Sha256,
    directorySinkFactory: directorySinkFactory,
    downloadSinkFactory: downloadSinkFactory,
    blobSinkFactory: blobSinkFactory,
    workerMain: workerMain,
    keepAwake: keepAwake,
    checkFolderWritable: checkFolderWritable,
    memorySinkFactory: memorySinkFactory,
    memoryCheckpoints: memoryCheckpoints,
    localStorageCheckpoints: localStorageCheckpoints,
    mount: mount,
    autoMount: autoMount
  };
});
