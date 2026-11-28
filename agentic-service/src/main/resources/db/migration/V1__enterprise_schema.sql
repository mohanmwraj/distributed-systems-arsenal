-- =====================================================================================
-- V1: Mock enterprise system of record (stands in for a Cloud SQL for PostgreSQL DB).
--
-- The agent only ever READS this schema through allow-listed, parameterized queries
-- (see EnterpriseRepository). In production the service connects as a role that has
-- SELECT-only grants on these tables; the read-only transaction in the repository is a
-- second, independent guard (defense in depth against prompt-injected tool arguments).
-- =====================================================================================

CREATE TABLE customers (
    customer_id     VARCHAR(32)   PRIMARY KEY,
    full_name       VARCHAR(200)  NOT NULL,
    tier            VARCHAR(16)   NOT NULL CHECK (tier IN ('STANDARD', 'PRO', 'ENTERPRISE')),
    region          VARCHAR(32)   NOT NULL,
    lifetime_value  NUMERIC(14,2) NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    order_id      VARCHAR(32)   PRIMARY KEY,
    customer_id   VARCHAR(32)   NOT NULL REFERENCES customers (customer_id),
    status        VARCHAR(16)   NOT NULL
                  CHECK (status IN ('PENDING', 'PAID', 'SHIPPED', 'DELIVERED', 'CANCELLED', 'REFUNDED')),
    total_amount  NUMERIC(12,2) NOT NULL CHECK (total_amount >= 0),
    currency      CHAR(3)       NOT NULL DEFAULT 'USD',
    placed_at     TIMESTAMPTZ   NOT NULL
);

-- Serves "latest N orders for a customer [with status]" as an index range scan, no sort.
CREATE INDEX idx_orders_customer_placed ON orders (customer_id, placed_at DESC);

CREATE TABLE service_incidents (
    incident_id   VARCHAR(32)   PRIMARY KEY,
    service_name  VARCHAR(64)   NOT NULL,
    severity      SMALLINT      NOT NULL CHECK (severity BETWEEN 1 AND 4),  -- 1 = SEV1 (worst)
    status        VARCHAR(16)   NOT NULL CHECK (status IN ('OPEN', 'MITIGATED', 'RESOLVED')),
    title         VARCHAR(200)  NOT NULL,
    summary       TEXT          NOT NULL,
    opened_at     TIMESTAMPTZ   NOT NULL,
    resolved_at   TIMESTAMPTZ
);

CREATE INDEX idx_incidents_service_opened ON service_incidents (service_name, opened_at DESC);
