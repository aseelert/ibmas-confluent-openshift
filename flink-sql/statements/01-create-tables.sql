CREATE TABLE IF NOT EXISTS `retail.curated.orders-flat` (
  `id` INT,
  `customer_id` INT,
  `product` STRING,
  `quantity` INT,
  `amount` DOUBLE,
  `status` STRING,
  `order_size` STRING,
  `change_type` STRING,
  `changed_at` BIGINT
)
DISTRIBUTED INTO 3 BUCKETS
WITH ('kafka.replication-factor' = '3')
