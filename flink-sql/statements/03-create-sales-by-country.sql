CREATE TABLE `sales_by_country` (
  `country` STRING,
  `orders` BIGINT,
  `revenue` DOUBLE,
  PRIMARY KEY (`country`) NOT ENFORCED
) WITH ('changelog.mode' = 'upsert')
