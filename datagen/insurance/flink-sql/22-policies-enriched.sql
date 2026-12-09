-- Postgres policies (CDC) joined with the governance state of their customer. LEFT join: a policy without a known customer stays visible
-- as orphan = TRUE instead of disappearing. Needs table.exec.state.ttl (set by flink-setup.sh) because the join keeps state per customer.
INSERT INTO `insurance.silver.policies_enriched`
SELECT p.contract_id, p.cust_id, p.policy_type, p.policy_status, p.premium_amount, p.coverage_amount, p.claim_count,
       p.policy_start_date, p.policy_end_date, c.`age`, c.`is_compliant`, c.`cust_id` IS NULL, p.change_type, p.ts
FROM (
  SELECT `after`.`contract_id` AS contract_id, `after`.`cust_id` AS cust_id, `after`.`policy_type` AS policy_type,
         `after`.`policy_status` AS policy_status, `after`.`premium_amount` AS premium_amount,
         `after`.`coverage_amount` AS coverage_amount, `after`.`claim_count` AS claim_count,
         CAST(TIMESTAMPADD(DAY, `after`.`policy_start_date`, TIMESTAMP '1970-01-01 00:00:00') AS DATE) AS policy_start_date,
         CAST(TIMESTAMPADD(DAY, `after`.`policy_end_date`, TIMESTAMP '1970-01-01 00:00:00') AS DATE) AS policy_end_date,
         CASE `op` WHEN 'c' THEN 'INSERT' WHEN 'u' THEN 'UPDATE' ELSE 'SNAPSHOT' END AS change_type, `ts_ms` AS ts
  FROM `insurance.bronze.policies` WHERE `op` IN ('c', 'u', 'r')
) AS p
LEFT JOIN (SELECT * FROM `insurance.silver.customers` WHERE `source_system` = 'postgres') AS c ON p.cust_id = c.`cust_id`
