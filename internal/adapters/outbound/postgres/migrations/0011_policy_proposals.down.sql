-- 0011_policy_proposals.down.sql: drop what 0011 created (rollback only).

DROP INDEX IF EXISTS idx_site_sku_demand_site_sku_due;
DROP TABLE IF EXISTS policy_proposals;
DROP TABLE IF EXISTS policy_proposal_runs;
