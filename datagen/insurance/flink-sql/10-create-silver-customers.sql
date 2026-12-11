-- Silver: only correct customers, merged from PostgreSQL CDC and the direct Kafka feed. One row per (source_system, cust_id), latest change wins.
-- A customer that breaks a rule is not in this topic (it is in insurance.silver.violations, with the reason). If a customer becomes wrong, the row is removed.
-- No names, e-mail, phone or address: only what analytics needs (email_domain, age, income).
CREATE TABLE IF NOT EXISTS `insurance.silver.customers` (
  `source_system` STRING,
  `cust_id` BIGINT,
  `email_domain` STRING,
  `marital_status` STRING,
  `date_of_birth` DATE,
  `age` INT,
  `annual_income` DOUBLE,
  `change_type` STRING,
  `changed_at` BIGINT,
  `locale` STRING,
  PRIMARY KEY (`source_system`, `cust_id`) NOT ENFORCED
) DISTRIBUTED INTO 3 BUCKETS
WITH ('changelog.mode' = 'upsert', 'kafka.replication-factor' = '3', 'kafka.cleanup-policy' = 'compact')
