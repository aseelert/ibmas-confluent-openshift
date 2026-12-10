-- Gold: average income per marital status and per age group.
INSERT INTO `insurance.gold.income_by_segment`
SELECT `segment_type`, `segment`, COUNT(*), AVG(`annual_income`) FROM (
  SELECT 'marital_status' AS `segment_type`, `marital_status` AS `segment`, `annual_income` FROM `insurance.silver.customers`
  UNION ALL
  SELECT 'age_group', CASE WHEN `age` < 30 THEN '18-29' WHEN `age` < 40 THEN '30-39' WHEN `age` < 50 THEN '40-49'
                           WHEN `age` < 60 THEN '50-59' WHEN `age` < 70 THEN '60-69' ELSE '70+' END, `annual_income`
  FROM `insurance.silver.customers`
) AS s
GROUP BY `segment_type`, `segment`
