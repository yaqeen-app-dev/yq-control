const http = require('http');
const crypto = require('crypto');
const started = Date.now();
const jobs = new Map();
let queue = [];
let inflight = 0, done = 0, failed = 0;
let lastTick = null, lastError = null, lastPing = null, pingCount = 0, lastPingStatus = null;
let requests = 0;

function json(res, code, obj) {
  const b = JSON.stringify(obj);
  res.writeHead(code, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(b) });
  res.end(b);
}
function body(req) {
  return new Promise((resolve) => {
    let d = '';
    req.on('data', (c) => { if (d.length < 1e6) d += c; });
    req.on('end', () => { try { resolve(d ? JSON.parse(d) : {}); } catch (e) { resolve({}); } });
  });
}
function state() {
  return {
    last_tick: lastTick, queue_depth: queue.length, inflight, done, failed,
    last_error: lastError, last_ping_at: lastPing, ping_count: pingCount, last_ping_status: lastPingStatus,
    started_at: new Date(started).toISOString(), uptime_s: Math.round((Date.now() - started) / 1000),
    pid: process.pid, requests, node: process.version, jobs_seen: jobs.size
  };
}

const server = http.createServer(async (req, res) => {
  requests++;
  const u = new URL(req.url, 'http://x');
  let p = u.pathname || '/';
  while (p.length > 1 && p.endsWith('/')) p = p.slice(0, -1);
  if (!p) p = '/';

  if (p === '/beat' && req.method === 'GET') return json(res, 200, state());

  if (p === '/tick' && req.method === 'POST') {
    lastTick = new Date().toISOString();
    const b = await body(req);
    lastPingStatus = b && b.source ? String(b.source) : 'tick';
    return json(res, 200, { ok: true, at: lastTick, queue_depth: queue.length, inflight });
  }

  if (p === '/job' && req.method === 'POST') {
    const b = await body(req);
    const id = crypto.randomBytes(6).toString('hex');
    const job = { id, type: b.type || 'noop', payload: b.payload || {}, created_at: new Date().toISOString(), state: 'queued' };
    jobs.set(id, job); queue.push(id);
    return json(res, 201, { id, queue_depth: queue.length });
  }

  if (p === '/claim' && req.method === 'GET') {
    const id = queue.shift();
    if (!id) { res.writeHead(204); return res.end(); }
    const job = jobs.get(id);
    if (!job) { res.writeHead(204); return res.end(); }
    job.state = 'running'; job.claimed_at = new Date().toISOString();
    job.runner = u.searchParams.get('runner') || 'unknown';
    inflight++;
    return json(res, 200, job);
  }

  if (p === '/result' && req.method === 'POST') {
    const b = await body(req);
    const job = jobs.get(b.id);
    if (!job) { lastError = 'result for unknown job ' + b.id; return json(res, 404, { ok: false, error: lastError }); }
    job.state = b.ok ? 'done' : 'failed';
    job.finished_at = new Date().toISOString();
    job.out = String(b.out === undefined ? '' : b.out).slice(0, 2000);
    inflight = Math.max(0, inflight - 1);
    if (b.ok) done++; else { failed++; lastError = job.out.slice(0, 300) || 'job failed'; }
    return json(res, 200, { ok: true, queue_depth: queue.length, inflight });
  }

  if (p === '/') {
    res.writeHead(200, { 'content-type': 'text/plain' });
    return res.end('yq-control ok');
  }
  return json(res, 404, { error: 'not found' });
});

server.listen(process.env.PORT || 10000, '0.0.0.0', () => {
  console.log('yq-control listening on ' + (process.env.PORT || 10000));
});
const http = require('http');
const crypto = require('crypto');
const started = Date.now();
const jobs = new Map();
let queue = [];
let inflight = 0, done = 0, failed = 0;
let lastTick = null, lastError = null, lastPing = null, pingCount = 0, lastPingStatus = null;
let requests = 0;

function json(res, code, obj) {
  const b = JSON.stringify(obj);
  res.writeHead(code, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(b) });
  res.end(b);
}
function body(req) {
  return new Promise((resolve) => {
    let d = '';
    req.on('data', (c) => { if (d.length < 1e6) d += c; });
    req.on('end', () => { try { resolve(d ? JSON.parse(d) : {}); } catch (e) { resolve({}); } });
  });
}
function state() {
  return {
    last_tick: lastTick, queue_depth: queue.length, inflight, done, failed,
    last_error: lastError, last_ping_at: lastPing, ping_count: pingCount, last_ping_status: lastPingStatus,
    started_at: new Date(started).toISOString(), uptime_s: Math.round((Date.now() - started) / 1000),
    pid: process.pid, requests, node: process.version, jobs_seen: jobs.size
  };
}

const server = http.createServer(async (req, res) => {
  requests++;
  const u = new URL(req.url, 'http://x');
  const p = u.pathname.replace(//+$/, '') || '/';

  if (p === '/beat' && req.method === 'GET') return json(res, 200, state());

  if (p === '/tick' && req.method === 'POST') {
    lastTick = new Date().toISOString();
    const b = await body(req);
    lastPingStatus = b && b.source ? String(b.source) : 'tick';
    return json(res, 200, { ok: true, at: lastTick, queue_depth: queue.length, inflight });
  }

  if (p === '/job' && req.method === 'POST') {
    const b = await body(req);
    const id = crypto.randomBytes(6).toString('hex');
    const job = { id, type: b.type || 'noop', payload: b.payload || {}, created_at: new Date().toISOString(), state: 'queued' };
    jobs.set(id, job); queue.push(id);
    return json(res, 201, { id, queue_depth: queue.length });
  }

  if (p === '/claim' && req.method === 'GET') {
    const id = queue.shift();
    if (!id) { res.writeHead(204); return res.end(); }
    const job = jobs.get(id);
    if (!job) { res.writeHead(204); return res.end(); }
    job.state = 'running'; job.claimed_at = new Date().toISOString();
    job.runner = u.searchParams.get('runner') || 'unknown';
    inflight++;
    return json(res, 200, job);
  }

  if (p === '/result' && req.method === 'POST') {
    const b = await body(req);
    const job = jobs.get(b.id);
    if (!job) { lastError = 'result for unknown job ' + b.id; return json(res, 404, { ok: false, error: lastError }); }
    job.state = b.ok ? 'done' : 'failed';
    job.finished_at = new Date().toISOString();
    job.out = String(b.out === undefined ? '' : b.out).slice(0, 2000);
    inflight = Math.max(0, inflight - 1);
    if (b.ok) done++; else { failed++; lastError = job.out.slice(0, 300) || 'job failed'; }
    return json(res, 200, { ok: true, queue_depth: queue.length, inflight });
  }

  if (p === '/') {
    res.writeHead(200, { 'content-type': 'text/plain' });
    return res.end('yq-control ok
');
  }
  return json(res, 404, { error: 'not found' });
});

server.listen(process.env.PORT || 10000, '0.0.0.0', () => {
  console.log('yq-control listening on ' + (process.env.PORT || 10000));
});
