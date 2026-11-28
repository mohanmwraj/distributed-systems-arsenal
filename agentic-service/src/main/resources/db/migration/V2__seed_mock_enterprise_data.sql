-- =====================================================================================
-- V2: Deterministic mock data. Values derive from generate_series arithmetic instead of
-- random() so every environment (laptop, CI, staging) sees identical rows, which keeps
-- agent transcripts and evals reproducible.
-- =====================================================================================

INSERT INTO customers (customer_id, full_name, tier, region, lifetime_value, created_at)
SELECT 'CUST-' || (1000 + g),
       (ARRAY['Avery', 'Jordan', 'Riley', 'Morgan', 'Quinn', 'Harper', 'Rowan', 'Emerson'])[1 + g % 8]
           || ' ' ||
       (ARRAY['Patel', 'Garcia', 'Kim', 'Okafor', 'Nguyen', 'Schmidt', 'Rossi', 'Silva'])[1 + (g / 8) % 8],
       (ARRAY['STANDARD', 'PRO', 'ENTERPRISE'])[1 + g % 3],
       (ARRAY['us-central1', 'us-east4', 'europe-west1', 'asia-south1'])[1 + g % 4],
       ((g * 7919) % 250000)::NUMERIC(14,2) + 0.99,
       TIMESTAMPTZ '2024-01-01 00:00:00+00' + make_interval(days => g * 9)
FROM generate_series(1, 60) AS g;

INSERT INTO orders (order_id, customer_id, status, total_amount, currency, placed_at)
SELECT 'ORD-' || (500000 + o),
       'CUST-' || (1001 + o % 60),
       (ARRAY['PENDING', 'PAID', 'SHIPPED', 'DELIVERED', 'CANCELLED', 'REFUNDED'])[1 + o % 6],
       ((o * 37) % 2000)::NUMERIC(12,2) + 19.99,
       (ARRAY['USD', 'USD', 'USD', 'EUR', 'INR'])[1 + o % 5],
       TIMESTAMPTZ '2026-01-01 00:00:00+00' + make_interval(hours => o * 13)
FROM generate_series(1, 600) AS o;

INSERT INTO service_incidents (incident_id, service_name, severity, status, title, summary, opened_at, resolved_at)
SELECT 'INC-' || (9000 + i),
       svc,
       (1 + i % 4)::SMALLINT,
       CASE WHEN i % 7 = 0 THEN 'OPEN' WHEN i % 5 = 0 THEN 'MITIGATED' ELSE 'RESOLVED' END,
       (ARRAY['Elevated p99 latency', 'Connection pool exhaustion', 'Elevated 5xx rate',
              'Consumer lag growing', 'Cache stampede after deploy', 'Certificate expiry warning'])[1 + i % 6]
           || ' on ' || svc,
       (ARRAY[
           'Hikari pool saturated after a slow query plan regression; requests queued behind connection-timeout.',
           'A hot partition key concentrated writes on one shard; rebalancing restored throughput.',
           'Retry storm from clients without jitter amplified a brief upstream brownout into a 20 minute outage.',
           'Cache entries with identical TTLs expired together; origin received a thundering herd.',
           'Unbounded in-memory queue grew until GC pauses exceeded the liveness probe timeout.',
           'A config push disabled circuit breakers; a downstream dependency failure cascaded.'])[1 + i % 6],
       TIMESTAMPTZ '2026-06-01 00:00:00+00' + make_interval(hours => i * 31),
       CASE WHEN i % 7 = 0 THEN NULL
            ELSE TIMESTAMPTZ '2026-06-01 00:00:00+00' + make_interval(hours => i * 31 + 2 + i % 5) END
FROM generate_series(1, 48) AS i
CROSS JOIN LATERAL (
    SELECT (ARRAY['checkout-api', 'inventory-service', 'payments-gateway',
                  'search-api', 'notification-worker', 'order-orchestrator'])[1 + i % 6] AS svc
) AS s;
