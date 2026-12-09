-- Data quality per source system, continuously updated: the governance dashboard in one topic.
INSERT INTO `insurance.gold.quality_by_source`
SELECT `source_system`, COUNT(*),
       CAST(SUM(CASE WHEN `is_compliant` THEN 1 ELSE 0 END) AS BIGINT),
       CAST(SUM(CASE WHEN `governance_computed` LIKE '%missingmail%' THEN 1 ELSE 0 END) AS BIGINT),
       CAST(SUM(CASE WHEN `governance_computed` LIKE '%wrongmail%' THEN 1 ELSE 0 END) AS BIGINT),
       CAST(SUM(CASE WHEN `governance_computed` LIKE '%missingmarital%' THEN 1 ELSE 0 END) AS BIGINT),
       CAST(SUM(CASE WHEN `governance_computed` LIKE '%outofrangeage%' THEN 1 ELSE 0 END) AS BIGINT),
       CAST(SUM(CASE WHEN `governance_match` THEN 0 ELSE 1 END) AS BIGINT),
       AVG(CAST(`age` AS DOUBLE))
FROM `insurance.silver.customers`
GROUP BY `source_system`
