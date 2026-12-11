SELECT `after`.`cust_id` AS cust_id, `after`.`email_address` AS email, `after`.`marital_status` AS marital,
       CAST(TIMESTAMPADD(DAY, `after`.`date_of_birth`, TIMESTAMP '1970-01-01 00:00:00') AS DATE) AS dob,
       `after`.`annual_income` AS income, `after`.`governance` AS gov_gen,
       CASE `op` WHEN 'c' THEN 'INSERT' WHEN 'u' THEN 'UPDATE' ELSE 'SNAPSHOT' END AS change_type, `ts_ms` AS ts,
       LOWER(SPLIT_INDEX(`after`.`locale`, '_', 0)) AS locale
FROM `insurance.bronze.customers`
WHERE `op` IN ('c', 'u', 'r')
