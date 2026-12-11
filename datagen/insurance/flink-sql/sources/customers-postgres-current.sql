WITH images AS (
  SELECT CASE WHEN image_number = 0 THEN `before` ELSE `after` END AS row_data,
         CASE
           WHEN `op` = 'd' THEN 'DELETE'
           WHEN `op` = 'u' AND image_number = 0 THEN 'UPDATE_BEFORE'
           WHEN `op` = 'u' THEN 'UPDATE_AFTER'
           ELSE 'INSERT'
         END AS event_kind
  FROM `insurance.bronze.customers`
  CROSS JOIN UNNEST(CASE `op` WHEN 'u' THEN ARRAY[0, 1] WHEN 'd' THEN ARRAY[0] ELSE ARRAY[1] END) AS i(image_number)
  WHERE `op` IN ('c', 'u', 'r', 'd')
), changes AS (
  SELECT row_data.`cust_id` AS cust_id, row_data.`email_address` AS email, row_data.`marital_status` AS marital,
         CAST(TIMESTAMPADD(DAY, row_data.`date_of_birth`, TIMESTAMP '1970-01-01 00:00:00') AS DATE) AS dob,
         row_data.`annual_income` AS income, row_data.`governance` AS gov_gen, 'UPSERT' AS change_type,
         UNIX_TIMESTAMP(REPLACE(SUBSTRING(CAST(row_data.`updated_at` AS STRING) FROM 1 FOR 19), 'T', ' ')) * 1000 AS ts,
         LOWER(SPLIT_INDEX(row_data.`locale`, '_', 0)) AS locale, event_kind
  FROM images
)
SELECT * FROM FROM_CHANGELOG(input => TABLE changes, op => DESCRIPTOR(event_kind))
