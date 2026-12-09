-- Policies enriched with the governance state of their customer. Left join: a policy whose customer is unknown stays visible (orphan).
CREATE TABLE IF NOT EXISTS `insurance.silver.policies_enriched` (
  `contract_id` BIGINT,
  `cust_id` BIGINT,
  `policy_type` STRING,
  `policy_status` STRING,
  `premium_amount` DOUBLE,
  `coverage_amount` DOUBLE,
  `claim_count` INT,
  `policy_start_date` DATE,
  `policy_end_date` DATE,
  `customer_age` INT,
  `customer_compliant` BOOLEAN,
  `orphan` BOOLEAN,
  `change_type` STRING,
  `changed_at` BIGINT,
  PRIMARY KEY (`contract_id`) NOT ENFORCED
) DISTRIBUTED INTO 3 BUCKETS
WITH ('changelog.mode' = 'upsert', 'kafka.replication-factor' = '3', 'kafka.cleanup-policy' = 'compact')
