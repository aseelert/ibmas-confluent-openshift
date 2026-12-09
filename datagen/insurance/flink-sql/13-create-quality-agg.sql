CREATE TABLE IF NOT EXISTS `insurance.gold.quality_by_source` (
  `source_system` STRING,
  `customers` BIGINT,
  `compliant` BIGINT,
  `missing_email` BIGINT,
  `malformed_email` BIGINT,
  `missing_marital` BIGINT,
  `out_of_range_age` BIGINT,
  `flag_mismatch` BIGINT,
  `avg_age` DOUBLE,
  PRIMARY KEY (`source_system`) NOT ENFORCED
) DISTRIBUTED INTO 3 BUCKETS
WITH ('changelog.mode' = 'upsert', 'kafka.replication-factor' = '3', 'kafka.cleanup-policy' = 'compact')
