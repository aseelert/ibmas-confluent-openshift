-- One row per violated rule per change event of a __SOURCE__ customer (append-only audit trail).
INSERT INTO `insurance.governance.violations`
SELECT 'customer', '__SOURCE__', cust_id, rule, detail, ts FROM (
  SELECT cust_id, ts, 'missingmail' AS rule, 'e-mail is missing' AS detail FROM (__BASE__) AS a WHERE email IS NULL
  UNION ALL
  SELECT cust_id, ts, 'wrongmail', CONCAT('e-mail without valid domain: ', email) FROM (__BASE__) AS b
    WHERE email IS NOT NULL AND NOT REGEXP(email, '^[^@ ]+@[^@ ]+\.[^@ ]+$')
  UNION ALL
  SELECT cust_id, ts, 'missingmarital', 'marital status is missing' FROM (__BASE__) AS c WHERE marital IS NULL
  UNION ALL
  SELECT cust_id, ts, 'outofrangeage', CONCAT('age ', CAST(TIMESTAMPDIFF(YEAR, dob, CURRENT_DATE) AS STRING), ' outside 18..90') FROM (__BASE__) AS d
    WHERE TIMESTAMPDIFF(YEAR, dob, CURRENT_DATE) NOT BETWEEN 18 AND 90
) AS v
