-- Governed customer view merged from PostgreSQL CDC and the direct Kafka feed. One row per (source_system, cust_id), latest change wins.
-- No names, e-mail, phone or address: only what governance and analytics need (has_email, email_domain, age).
CREATE TABLE IF NOT EXISTS `insurance.silver.customers` (
  `source_system` STRING,
  `cust_id` BIGINT,
  `has_email` BOOLEAN,
  `email_domain` STRING,
  `marital_status` STRING,
  `date_of_birth` DATE,
  `age` INT,
  `annual_income` DOUBLE,
  `governance_generator` STRING,
  `governance_computed` STRING,
  `governance_match` BOOLEAN,
  `is_compliant` BOOLEAN,
  `change_type` STRING,
  `changed_at` BIGINT,
  PRIMARY KEY (`source_system`, `cust_id`) NOT ENFORCED
) DISTRIBUTED INTO 3 BUCKETS
WITH ('changelog.mode' = 'upsert', 'kafka.replication-factor' = '3', 'kafka.cleanup-policy' = 'compact')
