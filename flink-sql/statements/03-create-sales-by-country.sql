CREATE TABLE IF NOT EXISTS `retail.gold.sales_by_country` (
  `country` STRING,
  `orders` BIGINT,
  `revenue` DOUBLE,
  PRIMARY KEY (`country`) NOT ENFORCED
) DISTRIBUTED INTO 3 BUCKETS
WITH ('changelog.mode' = 'upsert', 'kafka.replication-factor' = '3')
