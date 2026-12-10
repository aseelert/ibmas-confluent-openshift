-- Gold: customer KPIs per source system, aggregated from silver (so only correct customers count).
CREATE TABLE IF NOT EXISTS `insurance.gold.customer_kpis` (
  `source_system` STRING,
  `customers` BIGINT,
  `avg_age` DOUBLE,
  `avg_income` DOUBLE,
  `total_income` DOUBLE,
  `updated_at` BIGINT,
  PRIMARY KEY (`source_system`) NOT ENFORCED
) DISTRIBUTED INTO 3 BUCKETS
WITH ('changelog.mode' = 'upsert', 'kafka.replication-factor' = '3', 'kafka.cleanup-policy' = 'compact')
