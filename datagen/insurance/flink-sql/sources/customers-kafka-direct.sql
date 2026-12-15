SELECT CAST(`CustID` AS BIGINT) AS cust_id, `EmailAddress` AS email, `MaritalStatus` AS marital,
       CAST(`DateOfBirth` AS DATE) AS dob, `AnnualIncome` AS income, `Governance` AS gov_gen,
       'INSERT' AS change_type, UNIX_TIMESTAMP(SUBSTRING(CAST(`$rowtime` AS STRING) FROM 1 FOR 19)) * 1000 AS ts,
       LOWER(SPLIT_INDEX(`Locale`, '_', 0)) AS locale
FROM `insurance.bronze.customers_direct`
