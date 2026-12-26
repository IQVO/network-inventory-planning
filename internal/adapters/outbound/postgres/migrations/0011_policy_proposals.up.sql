-- 0011_policy_proposals.up.sql: ADR 0028 — computed policy proposals.
-- Additive: two new tables and one index. A row here is a draft; only an
-- approval writes rebalance_policies.

CREATE TABLE policy_proposal_runs (
    id                 TEXT             NOT NULL PRIMARY KEY,
    site_id            TEXT             NOT NULL, -- '' = every site
    service_target     DOUBLE PRECISION NOT NULL,
    review_period_days INTEGER          NOT NULL,
    unit_priority      INTEGER          NOT NULL,
    created_at         TIMESTAMPTZ      NOT NULL,
    expires_at         TIMESTAMPTZ      NOT NULL,
    proposal_count     INTEGER          NOT NULL,
    skipped_count      INTEGER          NOT NULL
);

-- One row per (run, site, SKU): a proposal (proposal_id set) or a skip.
CREATE TABLE policy_proposals (
    run_id              TEXT             NOT NULL REFERENCES policy_proposal_runs (id) ON DELETE CASCADE,
    site_id             TEXT             NOT NULL,
    sku                 TEXT             NOT NULL,
    proposal_id         TEXT             UNIQUE,
    skip_reason         TEXT             NOT NULL, -- '' = proposal
    days                INTEGER          NOT NULL,
    demand_days         INTEGER          NOT NULL,
    mean_daily_demand   DOUBLE PRECISION NOT NULL,
    stddev_daily_demand DOUBLE PRECISION NOT NULL,
    lead_time_days      DOUBLE PRECISION NOT NULL,
    review_period_days  INTEGER          NOT NULL,
    z                   DOUBLE PRECISION NOT NULL,
    safety_stock        INTEGER          NOT NULL,
    target_stock        INTEGER          NOT NULL,
    current_policy      JSONB,
    current_revision    BIGINT           NOT NULL,
    unit_priority       INTEGER          NOT NULL,
    expires_at          TIMESTAMPTZ      NOT NULL,
    approved_at         TIMESTAMPTZ,
    approved_revision   BIGINT,
    PRIMARY KEY (run_id, site_id, sku),
    CHECK ((proposal_id IS NULL) = (skip_reason <> ''))
);

CREATE INDEX idx_site_sku_demand_site_sku_due ON site_sku_demand (site_id, sku, due_at);
