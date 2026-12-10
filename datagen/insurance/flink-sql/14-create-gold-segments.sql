-- Gold: average income per marital status and per age group, aggregated from silver.
CREATE TABLE IF NOT EXISTS `insurance.gold.income_by_segment` (
  `segment_type` STRING,
  `segment` STRING,
  `customers` BIGINT,
  `avg_income` DOUBLE,
  PRIMARY KEY (`segment_type`, `segment`) NOT ENFORCED
) DISTRIBUTED INTO 3 BUCKETS
WITH ('changelog.mode' = 'upsert', 'kafka.replication-factor' = '3', 'kafka.cleanup-policy' = 'compact')
