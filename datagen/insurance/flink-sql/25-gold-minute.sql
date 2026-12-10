-- Gold: per source and minute, how many customers were last changed in that minute, with their average age and income.
INSERT INTO `insurance.gold.customers_per_minute`
SELECT `source_system`, CAST(FLOOR(CAST(`changed_at` AS DOUBLE) / 60000) AS BIGINT) * 60000, COUNT(*), AVG(CAST(`age` AS DOUBLE)), AVG(`annual_income`), SUM(`annual_income`)
FROM `insurance.silver.customers`
GROUP BY `source_system`, CAST(FLOOR(CAST(`changed_at` AS DOUBLE) / 60000) AS BIGINT) * 60000
