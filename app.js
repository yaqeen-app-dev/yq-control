const http = require('http');
const crypto = require('crypto');
const started = Date.now();
const jobs = new Map();
let queue = [];
let lastTick = null, lastError = null, lastPingStatus = null, pingCount = 0, requests = 0;
const DEFAULT_LEASE = Math.max(5, Math.min(3600, Number(process.env.LEASE_SECONDS || 300)));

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
function counts() {
  let queued = 0, running = 0, done = 0, failed = 0;
  for (const j of jobs.values()) {
    if (j.state === 'queued') queued++;
    else if (j.state === 'running') running++;
    else if (j.state === 'done') done++;
    else if (j.state === 'failed') failed++;
  }
  return { queued, running, done, failed };
}
function recent(n) {
  return [...jobs.values()].sort((a, b) => b.created_ms - a.created_ms).slice(0, n || 6).map((j) => ({
    id: j.id, type: j.type, state: j.state, attempts: j.attempts,
    claimed_by: j.claimed_by || null, lease_expires_at: j.lease_expires_at || null,
    finished_at: j.finished_at || null
  }));
}
function reap() {
  const t = Date.now();
  let requeued = 0;
  for (const j of jobs.values()) {
    if (j.state === 'running' && j.lease_ms && Date.parse(j.lease_expires_at) <= t) {
      j.state = 'queued';
      j.lease_expires_at = null;
      j.claimed_by = null;
      j.claimed_at = null;
      j.last_error = 'lease expired on attempt ' + j.attempts;
      queue.unshift(j.id);
      lastError = 'lease expired: ' + j.id;
      requeued++;
    }
  }
  return requeued;
}
function hasEvidence(ev) {
  if (!ev || typeof ev !== 'object') return false;
  if (typeof ev.bytes === 'number' && ev.bytes > 0) return true;
  if (typeof ev.exit_code === 'number') return true;
  if (typeof ev.artifact === 'string' && ev.artifact.length > 0) return true;
  return false;
}

const server = http.createServer(async (req, res) => {
  requests++;
  const u = new URL(req.url, 'http://x');
  let p = u.pathname || '/';
  while (p.length > 1 && p.endsWith('/')) p = p.slice(0, -1);

  if (p === '/beat' && req.method === 'GET') {
    reap();
    const c = counts();
    return json(res, 200, {
      last_tick: lastTick, queue_depth: c.queued, running: c.running, inflight: c.running,
      done: c.done, failed: c.failed, last_error: lastError,
      last_ping_status: lastPingStatus, ping_count: pingCount,
      started_at: new Date(started).toISOString(), uptime_s: Math.round((Date.now() - started) / 1000),
      pid: process.pid, requests, node: process.version, jobs_seen: jobs.size,
      lease_default_s: DEFAULT_LEASE, recent: recent(6)
    });
  }

  if (p === '/jobs' && req.method === 'GET') {
    return json(res, 200, { count: jobs.size, jobs: [...jobs.values()] });
  }

  if (p === '/job' && req.method === 'GET') {
    const j = jobs.get(u.searchParams.get('id'));
    if (!j) return json(res, 404, { error: 'no such job' });
    return json(res, 200, j);
  }

  if (p === '/tick' && req.method === 'POST') {
    lastTick = new Date().toISOString();
    pingCount++;
    const b = await body(req);
    lastPingStatus = b && b.source ? String(b.source) : 'tick';
    const c = counts();
    return json(res, 200, { ok: true, at: lastTick, queue_depth: c.queued, running: c.running });
  }

  if (p === '/job' && req.method === 'POST') {
    const b = await body(req);
    const id = crypto.randomBytes(6).toString('hex');
    const job = {
      id, type: b.type || 'noop', payload: b.payload || {}, state: 'queued', attempts: 0,
      created_at: new Date().toISOString(), created_ms: Date.now(),
      claimed_by: null, claimed_at: null, lease_expires_at: null, lease_ms: null,
      finished_at: null, evidence: null, out: null, last_error: null
    };
    jobs.set(id, job);
    queue.push(id);
    return json(res, 201, { id, queue_depth: counts().queued });
  }

  if (p === '/claim' && req.method === 'GET') {
    reap();
    let leaseMs = Number(u.searchParams.get('lease') || DEFAULT_LEASE);
    if (!Number.isFinite(leaseMs)) leaseMs = DEFAULT_LEASE;
    leaseMs = Math.max(5, Math.min(3600, Math.round(leaseMs)));
    let job = null;
    while (queue.length && !job) {
      const id = queue.shift();
      const j = jobs.get(id);
      if (j && j.state === 'queued') job = j;
    }
    if (!job) { res.writeHead(204); return res.end(); }
    job.state = 'running';
    job.attempts++;
    job.claimed_by = u.searchParams.get('runner') || 'unknown';
    job.claimed_at = new Date().toISOString();
    job.lease_ms = leaseMs;
    job.lease_expires_at = new Date(Date.now() + leaseMs * 1000).toISOString();
    const c = counts();
    return json(res, 200, {
      id: job.id, type: job.type, payload: job.payload, attempts: job.attempts,
      lease_expires_at: job.lease_expires_at, queue_depth: c.queued, running: c.running
    });
  }

  if (p === '/result' && req.method === 'POST') {
    const b = await body(req);
    const job = jobs.get(b.id);
    if (!job) { lastError = 'result for unknown job ' + b.id; return json(res, 404, { ok: false, error: lastError }); }
    if (job.state !== 'running') { lastError = 'result for job not running: ' + b.id + ' (' + job.state + ')'; return json(res, 409, { ok: false, error: lastError }); }
    const ev = b.evidence;
    const ok = !!b.ok && hasEvidence(ev);
    job.state = ok ? 'done' : 'failed';
    job.finished_at = new Date().toISOString();
    job.evidence = ev || null;
    job.out = String(b.out === undefined ? '' : b.out).slice(0, 2000);
    job.lease_expires_at = null;
    job.last_error = ok ? null : (hasEvidence(ev) ? (job.out.slice(0, 200) || 'runner reported failure') : 'no evidence attached');
    if (!ok) lastError = job.id + ': ' + job.last_error;
    const c = counts();
    return json(res, 200, { ok: true, state: job.state, queue_depth: c.queued, running: c.running });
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
