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

  var VERSION = '1.3.0';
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
  function utf8Length(str, encoder) {
    return NON_ASCII.test(str) ? encoder.encode(str).length : str.length;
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
    for (;;) {
      try {
        return await fn();
      } catch (e) {
        if (isAbort(e) || e.retryable === false) throw e;
        if (e.status) {
          if (++statusFailures >= tries) throw e;
          if (opts.log) opts.log('warn', 'Request failed (' + e.message + '), retrying in ' + Math.round(delay / 1000) + 's (attempt ' + (statusFailures + 1) + '/' + tries + ')');
        } else {
          if (isOffline()) {
            if (opts.log) opts.log('warn', 'The network is offline. Waiting for it to come back; the export continues by itself.');
            while (isOffline()) await sleep(Math.max(base, 2000), opts.signal);
            if (opts.log) opts.log('info', 'The network is back.');
            networkSince = 0;
            delay = base;
            continue;
          }
          var now = Date.now();
          if (!networkSince) networkSince = now;
          if (now - networkSince >= patience) throw e;
          if (opts.log) opts.log('warn', 'Request failed (' + e.message + '), retrying in ' + Math.round(delay / 1000) + 's (giving up after ' + Math.round(patience / 60000) + ' min without a connection)');
        }
        await sleep(delay, opts.signal);
        delay = Math.min(delay * 2, 30000);
      }
    }
  }

  // ------------------------------------------------------------------
  // Sinks: where bytes go. A sink factory has open(name) -> sink, where
  // sink = { write(Uint8Array), close(), abort() } (all may be async).
  // ------------------------------------------------------------------

  /** Wraps a sink so everything written to it is gzip-compressed. */
  function gzipSink(inner) {
    if (typeof CompressionStream === 'undefined') throw new Error('This browser does not support CompressionStream (gzip)');
    var cs = new CompressionStream('gzip');
    var writer = cs.writable.getWriter();
    var reader = cs.readable.getReader();
    var pumpError = null;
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
      write: async function (u8) {
        if (pumpError) throw pumpError;
        await writer.ready;
        await writer.write(u8);
      },
      close: async function () {
        if (pumpError) throw pumpError;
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
      }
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
      }
    };
  }

  // ------------------------------------------------------------------
  // PartManager: turns pages of rows into rolling part files.
  // ------------------------------------------------------------------

  function PartManager(opts) {
    this.sinkFactory = opts.sinkFactory;
    this.prefix = opts.prefix;
    this.format = opts.format === 'jsonl' ? 'jsonl' : 'csv';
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
    var ext = this.format === 'csv' ? '.csv' : '.jsonl';
    return this.prefix + '_part' + pad(index, 5) + ext + (this.gzip ? '.gz' : '');
  };

  PartManager.prototype._open = async function (header) {
    var index = this.nextIndex++;
    var name = this.fileName(index);
    var sink = await this.sinkFactory.open(name);
    if (this.gzip) sink = gzipSink(sink);
    this.current = { index: index, name: name, sink: sink, rows: 0, bytes: 0, header: header, buf: [], bufBytes: 0, first: null };
    if (this.format === 'csv' && header) {
      var line = csvLine(header);
      this._push(line, utf8Length(line, this.encoder));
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
    await withTimeout(Promise.resolve(c.sink.write(merged)), this.ioTimeout, 'Writing to ' + c.name);
  };

  /** Close (commit) the current part. `position` is where the next unwritten row is. */
  PartManager.prototype.close = async function (position) {
    var c = this.current;
    if (!c) return null;
    await this._flush();
    await withTimeout(Promise.resolve(c.sink.close()), this.ioTimeout, 'Saving ' + c.name);
    this.current = null;
    this.uncommittedRows = 0;
    var info = { index: c.index, file: c.name, rows: c.rows, bytes_uncompressed: c.bytes, header: c.header || undefined, first: c.first, next: position };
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

    if (this.format === 'csv') {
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
    var isCsv = this.format === 'csv';
    var n = map.length;
    var keys = isCsv ? null : cols.map(function (c) { return JSON.stringify(c) + ':'; });
    var encoder = this.encoder;
    var cells = new Array(n);
    var pageBytes = 0;

    for (var r = 0; r < rows.length; r++) {
      var row = rows[r];
      var line;
      if (isCsv) {
        for (var k = 0; k < n; k++) cells[k] = map[k] < 0 ? '' : csvCell(row[map[k]]);
        line = cells.join(',') + '\n';
      } else {
        line = '';
        for (var j = 0; j < n; j++) {
          if (map[j] < 0) continue;
          var v = row[map[j]];
          if (v !== null && v !== undefined) line += (line ? ',' : '') + keys[j] + JSON.stringify(v);
        }
        line = '{' + line + '}\n';
      }
      var bytes = NON_ASCII.test(line) ? encoder.encode(line) : line;
      var c = this.current;
      if (c && c.rows > 0 && ((this.maxRows && c.rows >= this.maxRows) || (this.maxBytes && c.bytes + bytes.length > this.maxBytes))) {
        await this.close(posAt(r));
        c = null;
      }
      if (!this.current) await this._open(this.format === 'csv' ? cols.slice() : null);
      c = this.current;
      if (!c.first) c.first = posAt(r);
      this._push(line, bytes.length);
      pageBytes += bytes.length;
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
    try {
      resp = await this.fetch(this._url(path, query), init);
    } catch (e) {
      if (isAbort(e)) throw e;
      var ne = new Error('Network error: ' + e.message);
      ne.retryable = true;
      throw ne;
    }
    var text = await resp.text();
    var data = null;
    try { data = text ? JSON.parse(text) : null; } catch (ignore) { /* non-JSON */ }
    if (!resp.ok) {
      var msg = data && data.messages && data.messages.length ? data.messages.map(function (m) { return m.text; }).join('; ') : (text || '').slice(0, 300);
      var err = new Error('HTTP ' + resp.status + ' ' + method + ' ' + path + ': ' + msg);
      err.status = resp.status;
      err.retryable = resp.status >= 500 || resp.status === 429;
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
        throw new Error('Search job ' + sid + ' failed: ' + (Array.isArray(msgs) ? msgs.join('; ') : String(msgs)));
      }
      if (c.isDone || c.dispatchState === 'DONE') return c;
      if (onTick) onTick(c);
      await sleep(delay, signal);
      delay = Math.min(delay * 1.5, 5000);
    }
  };

  SplunkWebApi.prototype.fetchPage = async function (sid, offset, count, fieldList, signal) {
    var q = new URLSearchParams({ output_mode: 'json_rows', offset: String(offset), count: String(count) });
    if (fieldList && fieldList.length) fieldList.forEach(function (f) { q.append('f', f); });
    var data = await this.request('GET', 'search/jobs/' + encodeURIComponent(sid) + '/results', q, null, signal);
    var fields = ((data && data.fields) || []).map(function (f) { return typeof f === 'string' ? f : f.name; });
    return { fields: fields, rows: (data && data.rows) || [] };
  };

  SplunkWebApi.prototype.deleteJob = async function (sid) {
    await this.request('DELETE', 'search/jobs/' + encodeURIComponent(sid), new URLSearchParams({ output_mode: 'json' }), null);
  };

  // ------------------------------------------------------------------
  // Checkpoint stores
  // ------------------------------------------------------------------

  function localStorageCheckpoints(storage) {
    return {
      load: function () { try { return JSON.parse(storage.getItem(CHECKPOINT_KEY)); } catch (e) { return null; } },
      save: function (s) { storage.setItem(CHECKPOINT_KEY, JSON.stringify(s)); },
      clear: function () { storage.removeItem(CHECKPOINT_KEY); }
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

  var PAGE_MEMORY_FACTOR = 6;

  var DEFAULTS = {
    app: 'search',
    sliceSec: 3600,
    minSliceSec: 60,
    parallel: 2,
    pageSize: 50000,
    pageParallel: 3,
    pageMemoryMB: 400,
    maxCount: 5000000,
    format: 'csv',
    gzip: true,
    maxRows: 0,
    maxBytes: 1024 * 1024 * 1024,
    dropInternal: true,
    allFields: false,
    fieldList: [],
    ttl: 86400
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
    return out;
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
    var log = ctx.log || function () {};
    var progress = ctx.onProgress || function () {};
    var checkpoints = ctx.checkpoints || memoryCheckpoints();
    var signal = ctx.signal;
    var rOpts = { signal: signal, log: log, baseDelay: ctx.retryDelayMs, networkPatienceMs: ctx.networkPatienceMs };
    var state;

    function checkAbort() { if (signal && signal.aborted) throw abortError(); }

    if (ctx.resumeFrom) {
      if (ctx.resumeFrom.version !== CHECKPOINT_VERSION) throw new Error('This checkpoint was written by an incompatible version of the app; discard it and start again.');
      state = JSON.parse(JSON.stringify(ctx.resumeFrom));
      log('info', 'Resuming export "' + state.config.prefix + '": ' + state.slicesDone + ' slice(s) done, row offset ' + state.resume.offset + ', next file #' + (state.parts.length + 1));
    } else {
      var cfg = normalizeConfig(ctx.config);
      state = {
        version: CHECKPOINT_VERSION, tool: 'large_export', toolVersion: VERSION,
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
        state.gridNext = range.min;
        var n = state.grid.step ? Math.ceil((range.max - range.min) / state.grid.step) : 1;
        log('info', 'Time range ' + new Date(range.min * 1000).toISOString() + ' -> ' + new Date(range.max * 1000).toISOString() + ' split into ' + n.toLocaleString() + ' slice(s)');
        if (n > 1 && looksTransforming(cfg.search)) {
          log('warn', 'The search looks like it contains a transforming/ordering command. Each time slice is a separate search, so stats/sort/dedup/head results are computed per slice. Set Slice size to 0 if you need one global result.');
        }
      }
    }

    var cfg2 = state.config;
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

    function nextGridSlice() {
      if (!grid || state.gridNext >= grid.max) return null;
      var e = state.gridNext;
      var l = grid.step ? Math.min(grid.max, e + grid.step) : grid.max;
      state.gridNext = l;
      return { earliest: e, latest: l };
    }

    function fill() {
      while (win.length < cfg2.parallel) {
        var s = nextGridSlice();
        if (!s) break;
        win.push(s);
      }
    }

    function saveCheckpoint() {
      try {
        checkpoints.save(state);
      } catch (e) {
        if (!checkpointBroken) {
          checkpointBroken = true;
          warn('Could not save the resume checkpoint (' + e.message + '). The export continues, but cannot be resumed if interrupted.');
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
      startIndex: state.parts.length + 1,
      onClose: function (info, pos) {
        state.parts.push([info.rows, info.bytes_uncompressed]);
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
        fraction = (cur.earliest - grid.min + within * (cur.latest - cur.earliest)) / (grid.max - grid.min);
      } else if (cur && extra && extra.sliceTotal) {
        fraction = (extra.sliceRows || 0) / extra.sliceTotal;
      } else if (cur) {
        fraction = 0;
      }
      var remaining = grid && grid.step ? Math.ceil(Math.max(0, grid.max - state.gridNext) / grid.step) : 0;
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
      var sid = await retry(function () {
        return api.dispatch({ search: cfg2.search, earliest: slice.earliest, latest: slice.latest, maxCount: cfg2.maxCount, allFields: cfg2.allFields, ttl: cfg2.ttl }, signal);
      }, rOpts);
      try {
        var job = await api.waitForJob(sid, function (c) {
          if (slice === win[0]) emitProgress({ phase: 'searching', jobProgress: c.doneProgress });
        }, signal, log);
        return { sid: sid, job: job, owned: true, reused: false };
      } catch (e) {
        api.deleteJob(sid).catch(function () {});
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
      p.catch(function () {});
      inflight.set(slice, p);
    }

    var pages = new Map(); // offset -> promise of a results page of the current job
    var narrowed = false;
    function requestPage(sid, offset) {
      var p = retry(function () { return api.fetchPage(sid, offset, cfg2.pageSize, cfg2.fieldList, signal); }, rOpts);
      p.catch(function () {});
      return p;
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
        for (var k = 1; k < Math.min(win.length, cfg2.parallel); k++) launch(win[k], null);

        var s = win[0];
        emitProgress({ phase: 'searching' });
        var res;
        try { res = await inflight.get(s); } finally { inflight.delete(s); }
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
          win.splice(0, 1, { earliest: s.earliest, latest: mid }, { earliest: mid, latest: s.latest });
          reuseSid = null;
          continue;
        }
        if (truncated) warn(label + ' may be truncated (' + total.toLocaleString() + ' results, max_count=' + cfg2.maxCount + ', finalized=' + finalized + '). Use a smaller slice or raise max_count.');
        if (skip > 0 && !res.reused) {
          warn(label + ': the original job expired, so the slice was re-run and its first ' + skip.toLocaleString() + ' rows skipped. This is exact only if the search returns rows in a stable order.');
        }

        log('info', label + ': ' + total.toLocaleString() + ' results' + (skip ? ' (resuming at row ' + skip.toLocaleString() + ')' : ''));
        var offset = skip;
        var recoveries = 0;
        cursor = { offset: offset, sid: res.sid };
        // Result pages are requested ahead (up to pageParallel in flight) and
        // consumed in order. The step between requests is the size of the
        // pages actually received, since the server may cap `count`.
        var pageLen = 0;
        var aheadMax = cfg2.pageParallel;
        pages.clear();
        while (offset < total) {
          checkAbort();
          if (!pages.has(offset)) { pages.clear(); pages.set(offset, requestPage(res.sid, offset)); }
          for (var a = 1; pageLen && a < aheadMax; a++) {
            var ahead = offset + a * pageLen;
            if (ahead >= total) break;
            if (!pages.has(ahead)) pages.set(ahead, requestPage(res.sid, ahead));
          }
          var page;
          try {
            var pending = pages.get(offset);
            pages.delete(offset);
            page = await pending;
          } catch (e) {
            pages.clear();
            // The job disappeared (TTL expiry, deleted by an admin, search head
            // restart). Re-run the slice and carry on from the same row.
            if (e.status !== 404 || !res.owned || recoveries >= 3) throw e;
            recoveries++;
            warn(label + ': the search job disappeared at row ' + offset.toLocaleString() + ' (' + e.message + '); re-running the slice and skipping the rows already written. This is exact only if the search returns rows in a stable order.');
            res = await dispatchSlice(s);
            var newTotal = parseInt(res.job.resultCount, 10) || 0;
            if (newTotal !== total) warn(label + ': the re-run returned ' + newTotal.toLocaleString() + ' results instead of ' + total.toLocaleString() + '.');
            total = newTotal;
            cursor = { offset: offset, sid: res.sid };
            continue;
          }
          if (!page.rows.length) {
            warn(label + ': Splunk returned no rows at offset ' + offset + ' of ' + total + '; continuing with next slice');
            break;
          }
          if (page.rows.length !== pageLen) { pageLen = page.rows.length; pages.clear(); }
          var base = offset;
          var sid = res.sid;
          inAddPage = true;
          await pm.addPage(page.fields, page.rows, function (r) { return { offset: base + r, sid: sid }; });
          inAddPage = false;
          // A page waiting in memory costs several times its output size (JSON
          // text plus parsed values), so wide rows get fewer requests in flight.
          var fit = Math.max(1, Math.floor(cfg2.pageMemoryMB * 1048576 / (PAGE_MEMORY_FACTOR * Math.max(1, pm.lastPageBytes))));
          if (fit < aheadMax) {
            aheadMax = fit;
            if (!narrowed) log('info', 'Rows are large (' + formatBytes(pm.lastPageBytes / page.rows.length) + ' each), so result pages in flight are limited to ' + fit + ' to keep memory down.');
            narrowed = true;
          }
          offset += page.rows.length;
          rowsThisRun += page.rows.length;
          cursor = { offset: offset, sid: res.sid };
          emitProgress({ phase: 'downloading', sliceRows: offset, sliceTotal: total });
        }
        pages.clear();
        if (res.owned) api.deleteJob(res.sid).catch(function () {});
        win.shift();
        state.slicesDone++;
        fill();
        skip = 0;
        reuseSid = null;
        cursor = { offset: 0, sid: null };
      }
      await pm.close(cursor);
    } catch (err) {
      // Delete the jobs dispatched ahead (the current one is kept so a resume can reuse it).
      var pending = [];
      inflight.forEach(function (p) {
        pending.push(p.then(function (r) { if (r.owned) return api.deleteJob(r.sid).catch(function () {}); }, function () {}));
      });
      var cleanup = Promise.all(pending);
      if (inAddPage) {
        await pm.abort();
      } else {
        try {
          if (pm.current) await pm.close(cursor);
          else { state.resume = cursor; saveCheckpoint(); }
        } catch (e2) {
          log('error', 'Could not finalize the open part: ' + e2.message);
          await pm.abort();
        }
      }
      await Promise.race([cleanup, new Promise(function (r) { setTimeout(r, 5000); })]);
      throw err;
    }

    var manifest = {
      tool: 'large_export', version: VERSION,
      search: cfg2.search || null, sid: cfg2.sid || null,
      earliest: cfg2.earliest || null, latest: cfg2.latest || null,
      format: cfg2.format, gzip: cfg2.gzip,
      slices: state.slicesDone,
      rows: committedRows,
      bytes_uncompressed: committedBytes,
      parts: state.parts.map(function (p, i) { return { file: pm.fileName(i + 1), rows: p[0], bytes_uncompressed: p[1] }; }),
      warnings: state.warnings,
      warningCount: state.warningCount,
      startedAt: state.startedAt,
      finishedAt: new Date().toISOString()
    };
    var ms = await ctx.sinkFactory.open(cfg2.prefix + '_manifest.json');
    await ms.write(new TextEncoder().encode(JSON.stringify(manifest, null, 2) + '\n'));
    await ms.close();
    checkpoints.clear();
    emitProgress({ phase: 'done' });
    log('info', 'Done: ' + manifest.rows.toLocaleString() + ' rows in ' + manifest.parts.length + ' file(s)');
    return manifest;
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
      var sinkFactory = m.dir ? directorySinkFactory(m.dir) : blobSinkFactory(function (name, blob) { post({ type: 'file', name: name, blob: blob }); });
      runExport({
        api: new SplunkWebApi({ base: m.api.base, app: m.api.app, formKey: function () { return formKey; } }),
        sinkFactory: sinkFactory, config: m.config, resumeFrom: m.resumeFrom, signal: controller.signal,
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
            if (m.state) h.checkpoints.save(m.state); else h.checkpoints.clear();
          } catch (e) {
            if (!checkpointBroken) h.log('warn', 'Could not save the resume checkpoint (' + e.message + '). The export continues, but cannot be resumed if interrupted.');
            checkpointBroken = true;
          }
        } else if (m.type === 'done') finish(resolve, m.manifest);
        else if (m.type === 'failed') finish(reject, m.aborted ? abortError() : new Error(m.message));
      };
      if (h.signal) h.signal.addEventListener('abort', onAbort);
      try {
        worker.postMessage({ type: 'run', config: job.config, resumeFrom: job.resumeFrom, api: job.api, dir: job.dir || null });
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
      throw new Error('The browser did not allow access to a folder (' + (e.name || 'error') + ': ' + e.message + '). ' + FOLDER_HELP);
    }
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
    '  <div class="lx-intro">Export large search results in pieces. The search is split into time slices, each slice runs as its own job, and results are paged and written as split (optionally gzipped) files. In Chrome/Edge files stream straight into a folder you choose; other browsers download each part.</div>',
    '  <div class="lx-caps"></div>',
    '  <div class="lx-resume" hidden></div>',
    '  <fieldset class="lx-section"><legend>What to export</legend>',
    '    <div class="lx-row"><label><input type="radio" name="lx-mode" value="search" checked> Run a search</label>',
    '      <label><input type="radio" name="lx-mode" value="sid"> Results of an existing job (SID)</label></div>',
    '    <div class="lx-mode-search">',
    '      <label class="lx-block">Search (SPL)<textarea name="search" rows="4" spellcheck="false" placeholder="index=main sourcetype=access_combined | fields _time host status uri"></textarea></label>',
    '      <div class="lx-grid">',
    '        <label>Earliest<input name="earliest" value="-24h@h"></label>',
    '        <label>Latest<input name="latest" value="now"></label>',
    '        <label title="Each slice runs as a separate search job. 0 = no slicing (needed for global stats/sort/dedup).">Slice size (0 = none)<input name="slice" value="1h"></label>',
    '        <label>Parallel jobs<input name="parallel" type="number" min="1" max="8" value="2"></label>',
    '        <label>App context<input name="app" value="search"></label>',
    '        <label>max_count per job<input name="maxCount" type="number" min="0" value="5000000"></label>',
    '      </div>',
    '      <label class="lx-check"><input type="checkbox" name="allFields"> Extract all fields (rf=*). Slower; only needed for raw event searches without an explicit field list.</label>',
    '    </div>',
    '    <div class="lx-mode-sid" hidden><label>Search job ID (SID)<input name="sid" placeholder="1733300000.12345"></label></div>',
    '  </fieldset>',
    '  <fieldset class="lx-section"><legend>Output</legend>',
    '    <div class="lx-grid">',
    '      <label>Format<select name="format"><option value="csv">CSV</option><option value="jsonl">JSON Lines</option></select></label>',
    '      <label>Split every N MB/GB<input name="maxBytes" value="1GB"></label>',
    '      <label>Split every N rows<input name="maxRows" value="0"></label>',
    '      <label>Rows per request<input name="pageSize" type="number" min="1" value="50000"></label>',
    '      <label>Requests in flight<input name="pageParallel" type="number" min="1" max="6" value="3"></label>',
    '      <label>File name prefix<input name="prefix" value=""></label>',
    '    </div>',
    '    <label class="lx-block">Fields (optional, comma-separated: fixes the column order and drops everything else)<input name="fieldList" placeholder="_time, host, source, _raw"></label>',
    '    <label class="lx-check"><input type="checkbox" name="gzip" checked> gzip-compress each file (.gz)</label>',
    '    <label class="lx-check"><input type="checkbox" name="notify" checked> Show a desktop notification when the export finishes or stops while this tab is in the background</label>',
    '    <label class="lx-check"><input type="checkbox" name="dropInternal" checked> Drop internal fields (_bkt, _cd, _si, ...) except _time and _raw</label>',
    '  </fieldset>',
    '  <div class="lx-actions">',
    '    <button class="btn btn-primary lx-start-folder">Choose folder &amp; start</button>',
    '    <button class="btn lx-start-dl">Start (download parts)</button>',
    '    <button class="btn lx-stop" disabled>Pause</button>',
    '  </div>',
    '  <div class="lx-hint">Keep this tab open while the export runs. It may be in the background, but if Edge puts tabs to sleep, add this Splunk site under Settings &gt; System and performance &gt; "Never put these sites to sleep".</div>',
    '  <div class="lx-status" hidden>',
    '    <div class="lx-bar"><div class="lx-bar-fill"></div></div>',
    '    <div class="lx-stats"></div>',
    '  </div>',
    '  <pre class="lx-log" aria-live="polite"></pre>',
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
    var statsEl = $('.lx-stats');
    var barEl = $('.lx-bar-fill');
    var btnFolder = $('.lx-start-folder');
    var btnDl = $('.lx-start-dl');
    var btnStop = $('.lx-stop');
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
      logEl.appendChild(line);
      while (logEl.childNodes.length > 2000) logEl.removeChild(logEl.firstChild);
      logEl.scrollTop = logEl.scrollHeight;
    }

    function onProgress(p) {
      statusEl.hidden = false;
      var frac = p.phase === 'done' ? 1 : p.fraction;
      barEl.style.width = (Math.min(1, frac) * 100).toFixed(1) + '%';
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
        pageParallel: parseInt(field('pageParallel').value, 10) || 3,
        prefix: field('prefix').value.trim() || undefined,
        fieldList: field('fieldList').value.split(',').map(function (s) { return s.trim(); }).filter(Boolean)
      };
      if (sidMode) {
        cfg.sid = field('sid').value.trim();
        if (!cfg.sid) throw new Error('Enter a search job ID');
      } else {
        cfg.search = field('search').value;
        cfg.earliest = field('earliest').value.trim();
        cfg.latest = field('latest').value.trim();
        cfg.sliceSec = parseDuration(field('slice').value);
        cfg.parallel = parseInt(field('parallel').value, 10) || 1;
        cfg.maxCount = parseInt(field('maxCount').value, 10) || 0;
        cfg.allFields = field('allFields').checked;
      }
      return cfg;
    }

    function setRunning(running) {
      btnFolder.disabled = running || !hasFolderApi;
      btnDl.disabled = running;
      btnStop.disabled = !running;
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

    async function start(kind, resumeFrom) {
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
          if (old && !win.confirm('Starting a new export discards the unfinished one. Continue?')) return;
          if (old && old.resume && old.resume.sid) makeApi(old.config.app).deleteJob(old.resume.sid).catch(function () {});
        } else if (resumeFrom.config.gzip && !hasGzip) {
          throw new Error('This export used gzip, which this browser cannot do');
        }
        var dir = null;
        if (kind === 'folder') {
          if (resumeFrom) dir = await rememberedFolder();
          var reused = !!dir;
          if (!dir) dir = await chooseFolder(win);
          setRunning(true);
          await checkFolderWritable(dir);
          folders.set(dir);
        }
        controller = new AbortController();
        setRunning(true);
        logEl.textContent = '';
        if (reused) log('info', 'Continuing in the same folder ("' + dir.name + '").');
        win.onbeforeunload = function () { return 'An export is running.'; };

        var app = resumeFrom ? resumeFrom.config.app : cfg.app;
        var manifest;
        var worker = canUseWorker ? await startWorker(win, workerUrl()) : null;
        if (worker) {
          try {
            log('info', 'Running in a background worker.');
            manifest = await runInWorker(worker, {
              config: cfg, resumeFrom: resumeFrom, dir: dir,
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
            sinkFactory: dir ? directorySinkFactory(dir) : (opts.downloadSinkFactory || downloadSinkFactory)(doc),
            config: cfg, resumeFrom: resumeFrom,
            checkpoints: checkpoints, signal: controller.signal, log: log, onProgress: onProgress
          });
        }
        folders.clear();
        if (manifest.warnings.length) log('warn', manifest.warnings.length + ' warning(s); see the manifest file.');
        announce('Done', manifest.rows.toLocaleString() + ' rows in ' + manifest.parts.length + ' file(s)' + (manifest.warnings.length ? ', ' + manifest.warnings.length + ' warning(s)' : '') + '.');
      } catch (e) {
        if (isAbort(e) && !controller) log('warn', 'Cancelled.');
        else if (isAbort(e)) { log('warn', 'Paused. Everything up to the last completed file is saved; use Resume to continue.'); announce('Paused', 'Use Resume to continue.'); }
        else {
          log('error', e.message || String(e));
          var saved = !!checkpoints.load();
          if (saved) log('info', 'Progress saved; you can resume.');
          if (controller) announce('Stopped', (e.message || String(e)).slice(0, 200) + (saved ? ' Progress is saved; use Resume.' : ''));
        }
      } finally {
        if (awake && awake.release) awake.release();
        win.onbeforeunload = null;
        controller = null;
        setRunning(false);
        showResume();
      }
    }

    btnFolder.addEventListener('click', function () { start('folder'); });
    btnDl.addEventListener('click', function () { start('download'); });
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
    retry: retry,
    normalizeSearch: normalizeSearch,
    looksTransforming: looksTransforming,
    planSlices: planSlices,
    csvLine: csvLine,
    PartManager: PartManager,
    SplunkWebApi: SplunkWebApi,
    runExport: runExport,
    gzipSink: gzipSink,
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
