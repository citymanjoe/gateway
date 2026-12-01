-- 1. Tenants & Wallet Balances
CREATE TABLE tenants (
                         tenant_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                         name            VARCHAR(120) NOT NULL,
                         api_key_hash    CHAR(64) NOT NULL UNIQUE,
                         status          VARCHAR(20) NOT NULL DEFAULT 'ACTIVE', -- ACTIVE, SUSPENDED
                         rate_limit_tps  INT NOT NULL DEFAULT 1000,
                         created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Sender IDs & Telco Whitelisting (Crucial for MTN/GLO/AIRTEL compliance)
CREATE TABLE sender_ids (
                            id              BIGSERIAL PRIMARY KEY,
                            tenant_id       UUID NOT NULL REFERENCES tenants(tenant_id),
                            sender_name     VARCHAR(11) NOT NULL, -- Max 11 alphanumeric chars for SMPP
                            route_type      VARCHAR(20) NOT NULL, -- TRANSACTIONAL, PROMOTIONAL
                            mtn_approved    BOOLEAN NOT NULL DEFAULT FALSE,
                            glo_approved    BOOLEAN NOT NULL DEFAULT FALSE,
                            airtel_approved BOOLEAN NOT NULL DEFAULT FALSE,
                            status          VARCHAR(20) NOT NULL DEFAULT 'PENDING',
                            UNIQUE (tenant_id, sender_name, route_type)
);

-- 3. Carrier SMPP Binds & ESP Endpoints
CREATE TABLE carrier_binds (
                               bind_id         VARCHAR(50) PRIMARY KEY, -- e.g., 'mtn_ng_trx_01'
                               carrier_code    VARCHAR(20) NOT NULL,    -- MTN, GLO, AIRTEL, AWS_SES, SENDGRID
                               channel         VARCHAR(10) NOT NULL,    -- SMS, EMAIL
                               host            VARCHAR(255) NOT NULL,
                               port            INT NOT NULL,
                               system_id       VARCHAR(64) NOT NULL,
                               password_enc    TEXT NOT NULL,
                               max_tps         INT NOT NULL DEFAULT 500,
                               window_size     INT NOT NULL DEFAULT 100,
                               is_active       BOOLEAN NOT NULL DEFAULT TRUE
);

-- 4. Prefix & MNP Routing Rules
CREATE TABLE routing_rules (
                               prefix          VARCHAR(10) PRIMARY KEY, -- e.g., '234803', '234805', '234802'
                               default_carrier VARCHAR(20) NOT NULL,
                               fallback_carrier VARCHAR(20),
                               cost_per_unit   NUMERIC(10, 4) NOT NULL
);

-- 5. Billing Ledger (Append-only reconciliation synced from Redis every 5s)
CREATE TABLE wallet_ledger (
                               ledger_id       BIGSERIAL PRIMARY KEY,
                               tenant_id       UUID NOT NULL REFERENCES tenants(tenant_id),
                               batch_id        UUID,
                               delta_amount    NUMERIC(14, 4) NOT NULL,
                               reason          VARCHAR(50) NOT NULL, -- TOPUP, BATCH_DEDUCTION, REFUND
                               created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_wallet_tenant ON wallet_ledger(tenant_id, created_at DESC);