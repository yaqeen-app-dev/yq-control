# yq-control

A thin control plane for the workshop. No product code, no skills, no keys.

- `app.js` - one Node file, no dependencies
- `package.json` - start script

Endpoints:

| Method | Path | Purpose |
| --- | --- | --- |
| GET | /beat | last_tick, queue_depth, inflight, done, failed, last_error, last_ping_status, started_at, uptime_s |
| POST | /job | queue a job: {"type","payload"} -> {"id","queue_depth"} |
| GET | /claim?runner=NAME | claim the next job (200 with the job, 204 when empty) |
| POST | /result | post a result: {"id","ok","out"} |
| POST | /tick | heartbeat target for an external scheduler |

State is in memory. This service holds the queue and the status; the work runs on a machine that has a shell and pulls jobs from here.
