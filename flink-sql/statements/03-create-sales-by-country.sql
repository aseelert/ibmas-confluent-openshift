CREATE TABLE IF NOT EXISTS `retail.agg.sales-by-country` (
  `country` STRING,
  `orders` BIGINT,
  `revenue` DOUBLE,
  PRIMARY KEY (`country`) NOT ENFORCED
) DISTRIBUTED INTO 3 BUCKETS
WITH ('changelog.mode' = 'upsert', 'kafka.replication-factor' = '3')
