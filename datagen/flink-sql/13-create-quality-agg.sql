CREATE TABLE IF NOT EXISTS `insurance.agg.quality-by-source` (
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
) WITH ('changelog.mode' = 'upsert')
