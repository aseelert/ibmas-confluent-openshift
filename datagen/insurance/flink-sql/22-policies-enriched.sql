-- Enrich the latest live policy with its customer from silver (customer_clean = false when the customer is not in silver).
INSERT INTO `insurance.silver.policies_enriched`
WITH images AS (
  SELECT CASE WHEN image_number = 0 THEN `before` ELSE `after` END AS row_data,
         CASE
           WHEN `op` = 'd' THEN 'DELETE'
           WHEN `op` = 'u' AND image_number = 0 THEN 'UPDATE_BEFORE'
           WHEN `op` = 'u' THEN 'UPDATE_AFTER'
           ELSE 'INSERT'
         END AS event_kind
  FROM `insurance.bronze.policies`
  CROSS JOIN UNNEST(CASE `op` WHEN 'u' THEN ARRAY[0, 1] WHEN 'd' THEN ARRAY[0] ELSE ARRAY[1] END) AS i(image_number)
  WHERE `op` IN ('c', 'u', 'r', 'd')
), changes AS (
  SELECT row_data.`contract_id` AS contract_id, row_data.`cust_id` AS cust_id,
         row_data.`policy_type` AS policy_type, row_data.`policy_status` AS policy_status,
         row_data.`premium_amount` AS premium_amount, row_data.`coverage_amount` AS coverage_amount,
         row_data.`claim_count` AS claim_count,
         CAST(TIMESTAMPADD(DAY, row_data.`policy_start_date`, TIMESTAMP '1970-01-01 00:00:00') AS DATE) AS policy_start_date,
         CAST(TIMESTAMPADD(DAY, row_data.`policy_end_date`, TIMESTAMP '1970-01-01 00:00:00') AS DATE) AS policy_end_date,
         'UPSERT' AS change_type,
         UNIX_TIMESTAMP(REPLACE(SUBSTRING(CAST(row_data.`updated_at` AS STRING) FROM 1 FOR 19), 'T', ' ')) * 1000 AS ts,
         event_kind
  FROM images
), policies AS (
  SELECT * FROM FROM_CHANGELOG(input => TABLE changes, op => DESCRIPTOR(event_kind))
)
SELECT p.contract_id, p.cust_id, p.policy_type, p.policy_status, p.premium_amount, p.coverage_amount, p.claim_count,
       p.policy_start_date, p.policy_end_date, c.`age`, c.`cust_id` IS NOT NULL, p.change_type, p.ts
FROM policies AS p
LEFT JOIN (SELECT * FROM `insurance.silver.customers` WHERE `source_system` = 'postgres') AS c ON p.cust_id = c.`cust_id`
