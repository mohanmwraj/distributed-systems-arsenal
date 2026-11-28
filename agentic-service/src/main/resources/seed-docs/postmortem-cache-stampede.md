# Postmortem: Search API cache stampede (INC-9004)

## Summary
After a deploy flushed the product cache, every search node missed at once and sent
identical queries to the catalog database. Database CPU hit 100% for 18 minutes and search
returned errors for 22% of requests.

## Timeline
- 14:02 deploy completes; caches start cold.
- 14:03 cache miss rate reaches 97%; database connections saturate.
- 14:09 on-call rolls back, which does not help because the cache is still cold.
- 14:20 traffic is shed at the load balancer and the cache warms gradually.

## Root cause
1. All cache entries shared the same 10 minute TTL, so they expired together.
2. There was no request coalescing: 400 concurrent misses for the same key produced 400
   identical database queries.

## Fixes
- Add TTL jitter (plus or minus 20%) so expirations spread out.
- Single-flight request coalescing: one in-flight load per key, other callers wait for it.
- Pre-warm the top 10,000 keys before a node takes traffic.
- Serve stale data on origin errors (stale-while-revalidate) instead of failing the request.

## Lessons
A cache that protects the database must be designed for the moment it is empty, because that
is exactly when the database is most at risk.
