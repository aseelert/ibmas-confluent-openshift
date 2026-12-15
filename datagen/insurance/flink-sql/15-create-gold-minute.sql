-- Gold: customers per source and minute (the history), aggregated from silver.
-- cleanup policy delete,compact: every minute is a new key, so old minutes must be deleted after the retention (compact alone never deletes).
CREATE TABLE IF NOT EXISTS `insurance.gold.customers_per_minute` (
  `source_system` STRING,
  `window_start` BIGINT,
  `new_customers` BIGINT,
  `avg_age` DOUBLE,
  `avg_income` DOUBLE,
  `total_income` DOUBLE,
  PRIMARY KEY (`source_system`, `window_start`) NOT ENFORCED
) DISTRIBUTED INTO 3 BUCKETS
WITH ('changelog.mode' = 'upsert', 'kafka.replication-factor' = '3', 'kafka.cleanup-policy' = 'delete,compact', 'kafka.retention.time' = '4 d')
