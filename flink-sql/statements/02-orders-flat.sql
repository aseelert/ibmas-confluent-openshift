INSERT INTO `retail.silver.orders_flat`
SELECT
  `after`.`id`, `after`.`customer_id`, `after`.`product`, `after`.`quantity`, `after`.`amount`, `after`.`status`,
  CASE WHEN `after`.`amount` >= 1000 THEN 'LARGE' WHEN `after`.`amount` >= 300 THEN 'MEDIUM' ELSE 'SMALL' END,
  CASE `op` WHEN 'c' THEN 'INSERT' WHEN 'u' THEN 'UPDATE' ELSE 'SNAPSHOT' END,
  `ts_ms`
FROM `retail.bronze.orders`
WHERE `op` IN ('c', 'u', 'r')
