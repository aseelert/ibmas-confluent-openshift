-- Gold: one row per source system, updated with every change in silver.
INSERT INTO `insurance.gold.customer_kpis`
SELECT `source_system`, COUNT(*), AVG(CAST(`age` AS DOUBLE)), AVG(`annual_income`), SUM(`annual_income`), MAX(`changed_at`)
FROM `insurance.silver.customers`
GROUP BY `source_system`
