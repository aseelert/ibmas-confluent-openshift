INSERT INTO `sales_by_country`
SELECT c.`country`, COUNT(*) AS `orders`, SUM(o.`amount`) AS `revenue`
FROM (SELECT `after`.`customer_id` AS `customer_id`, `after`.`amount` AS `amount` FROM `pg.public.orders` WHERE `op` = 'c') AS o
JOIN (SELECT `after`.`id` AS `id`, `after`.`country` AS `country` FROM `pg.public.customers` WHERE `op` IN ('r', 'c')) AS c
  ON o.`customer_id` = c.`id`
GROUP BY c.`country`
