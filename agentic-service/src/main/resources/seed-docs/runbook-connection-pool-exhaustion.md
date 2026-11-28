# Runbook: Database connection pool exhaustion

## Symptoms
- p99 latency climbs sharply while CPU stays flat.
- Logs show `Connection is not available, request timed out after 2000ms` from HikariCP.
- The `hikaricp_connections_pending` metric is above zero for more than one minute.

## Immediate mitigation
1. Check for a slow query: compare `pg_stat_statements` mean time against the last 24 hours.
2. If a deploy shipped in the last hour, roll it back first and investigate second.
3. Do **not** raise `maximum-pool-size` as a first response. A bigger pool against a saturated
   database adds lock contention and makes the outage worse. Total connections across all
   instances must stay below the Cloud SQL `max_connections` limit minus admin headroom.
4. If the database is healthy but the pool is pinned, look for leaked connections: the
   `leak-detection-threshold` warning names the stack trace that borrowed the connection.

## Root causes seen before
- A missing index after a migration turned a 2 ms lookup into a 900 ms sequential scan.
- A transaction held open across a remote HTTP call (never do I/O to other services inside a
  database transaction).
- Virtual threads raised request concurrency 50x without a matching bulkhead, so thousands of
  requests queued on 20 connections.

## Prevention
- Keep `connection-timeout` short (about 2 s) so exhaustion becomes fast errors, not latency.
- Use a fixed-size pool (`minimum-idle` equal to `maximum-pool-size`).
- Put a semaphore bulkhead in front of expensive query paths.
