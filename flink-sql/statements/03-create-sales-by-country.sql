CREATE TABLE IF NOT EXISTS `retail.agg.sales-by-country` (
  `country` STRING,
  `orders` BIGINT,
  `revenue` DOUBLE,
  PRIMARY KEY (`country`) NOT ENFORCED
) WITH ('changelog.mode' = 'upsert')
