SELECT CAST(`CustID` AS BIGINT) AS cust_id, `EmailAddress` AS email, `MaritalStatus` AS marital,
       CAST(`DateOfBirth` AS DATE) AS dob, `AnnualIncome` AS income, `Governance` AS gov_gen,
       'INSERT' AS change_type, UNIX_TIMESTAMP() * 1000 AS ts,
       `Locale` AS locale
FROM `insurance.bronze.customers_direct`
