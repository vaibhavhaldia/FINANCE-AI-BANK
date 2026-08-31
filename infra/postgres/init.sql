-- ─────────────────────────────────────────────
-- FinAI Bank — Postgres Schema
-- Auto-runs on first container boot.
-- Designed for append-first audit compliance.
-- ─────────────────────────────────────────────

-- Enable UUID generation
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ─────────────────────────────────────────────
-- TRANSACTIONS — System of record for UPI payments
-- txn_ref_id is the idempotency key.
-- ON CONFLICT (txn_ref_id) DO NOTHING = safe Kafka replay.
-- ─────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS transactions (
    id             UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    txn_ref_id     VARCHAR(50) UNIQUE NOT NULL,    -- your idempotency key
    upi_txn_id     VARCHAR(50),                    -- NPCI-assigned (arrives post-processing)
    payer_vpa      VARCHAR(100) NOT NULL,           -- e.g. user@oksbi
    payee_vpa      VARCHAR(100) NOT NULL,           -- e.g. merchant@ybl
    amount         NUMERIC(15, 2) NOT NULL,
    currency       VARCHAR(3)   NOT NULL DEFAULT 'INR',
    state          VARCHAR(20)  NOT NULL DEFAULT 'INITIATED',
    -- Valid states: INITIATED | PENDING | DEEMED | SETTLED | REVERSED
    initiated_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    settled_at     TIMESTAMPTZ,                    -- NULL until SETTLED
    npci_rrn       VARCHAR(50),                    -- NPCI Retrieval Reference Number
    iso_message_id VARCHAR(50),                    -- ISO 20022 MsgId
    metadata       JSONB        NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_txn_state
    ON transactions(state);

CREATE INDEX IF NOT EXISTS idx_txn_payer_vpa
    ON transactions(payer_vpa, initiated_at DESC);

CREATE INDEX IF NOT EXISTS idx_txn_payee_vpa
    ON transactions(payee_vpa, initiated_at DESC);

-- Deemed-state query: find PENDING txns older than 30 min
CREATE INDEX IF NOT EXISTS idx_txn_pending_age
    ON transactions(state, initiated_at)
    WHERE state = 'PENDING';


-- ─────────────────────────────────────────────
-- ALERTS — Financial crime engine output
-- One row per alert event. Alerts are never updated
-- in place — status changes are new rows in audit_log.
-- ─────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS alerts (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    txn_ref_id   VARCHAR(50) NOT NULL REFERENCES transactions(txn_ref_id),
    alert_type   VARCHAR(50) NOT NULL,
    -- FRAUD | AML_STRUCTURING | VELOCITY | SANCTIONS | UNUSUAL_PATTERN
    risk_score   NUMERIC(5, 4) NOT NULL CHECK (risk_score BETWEEN 0 AND 1),
    shap_values  JSONB,                          -- feature → SHAP contribution map
    status       VARCHAR(20)   NOT NULL DEFAULT 'OPEN',
    -- OPEN | UNDER_REVIEW | CLOSED_SAR | CLOSED_FALSE_POSITIVE
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    reviewed_at  TIMESTAMPTZ,
    reviewed_by  VARCHAR(100),                   -- analyst ID or system
    notes        TEXT
);

CREATE INDEX IF NOT EXISTS idx_alerts_status
    ON alerts(status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_alerts_txn_ref
    ON alerts(txn_ref_id);

CREATE INDEX IF NOT EXISTS idx_alerts_risk_score
    ON alerts(risk_score DESC)
    WHERE status = 'OPEN';


-- ─────────────────────────────────────────────
-- KYC_PROFILES — One row per UPI VPA
-- Upserted by kyc-service on each KYC event.
-- ─────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS kyc_profiles (
    id                UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    vpa               VARCHAR(100) UNIQUE NOT NULL,
    risk_tier         VARCHAR(10)  NOT NULL DEFAULT 'LOW',
    -- LOW | MEDIUM | HIGH | BLOCKED
    kyc_status        VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    -- PENDING | VERIFIED | EXPIRED | REJECTED
    risk_score        NUMERIC(5, 4) CHECK (risk_score BETWEEN 0 AND 1),
    psi_baseline      JSONB,       -- feature distribution snapshot for drift detection
    txn_count_30d     INTEGER      DEFAULT 0,
    txn_volume_30d    NUMERIC(15, 2) DEFAULT 0,
    alert_count_90d   INTEGER      DEFAULT 0,
    last_reviewed_at  TIMESTAMPTZ,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_kyc_risk_tier
    ON kyc_profiles(risk_tier);

CREATE INDEX IF NOT EXISTS idx_kyc_status
    ON kyc_profiles(kyc_status);


-- ─────────────────────────────────────────────
-- AUDIT_LOG — Append-only compliance trail
-- NEVER UPDATE or DELETE rows here.
-- Every state change, alert, and KYC event writes here.
-- Retention: 90 days minimum (RBI requirement for UPI).
-- ─────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS audit_log (
    id           BIGSERIAL    PRIMARY KEY,
    entity_type  VARCHAR(50)  NOT NULL,
    -- transaction | alert | kyc_profile
    entity_id    VARCHAR(50)  NOT NULL,
    action       VARCHAR(80)  NOT NULL,
    -- TXN_STATE_CHANGE | ALERT_CREATED | ALERT_REVIEWED
    -- KYC_UPDATED | KYC_RISK_TIER_CHANGE | DEEMED_STATE_RECONCILED
    old_value    JSONB,
    new_value    JSONB,
    actor        VARCHAR(100),              -- service: payment-engine | crime-engine | system
    correlation_id VARCHAR(50),            -- Kafka message offset or request ID for tracing
    timestamp    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Queries: "show all events for transaction X" — use entity composite index
CREATE INDEX IF NOT EXISTS idx_audit_entity
    ON audit_log(entity_type, entity_id, timestamp DESC);

-- Queries: "show all events in last 24h" — for operational dashboards
CREATE INDEX IF NOT EXISTS idx_audit_timestamp
    ON audit_log(timestamp DESC);


-- ─────────────────────────────────────────────
-- Auto-update updated_at on transactions and kyc_profiles
-- ─────────────────────────────────────────────
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_transactions_updated_at
    BEFORE UPDATE ON transactions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER trg_kyc_profiles_updated_at
    BEFORE UPDATE ON kyc_profiles
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();


-- ─────────────────────────────────────────────
-- Seed: a test VPA for local development
-- ─────────────────────────────────────────────
INSERT INTO kyc_profiles (vpa, risk_tier, kyc_status, risk_score)
VALUES ('testuser@oksbi', 'LOW', 'VERIFIED', 0.05)
ON CONFLICT (vpa) DO NOTHING;

-- Confirm schema loaded
DO $$
BEGIN
    RAISE NOTICE '✅  FinAI Bank schema initialised successfully.';
END $$;