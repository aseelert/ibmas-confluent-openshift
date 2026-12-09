-- Merge: __SOURCE__ customers -> insurance.curated.customers. The governance rules are evaluated here, independent of the generator,
-- and compared with the flag the generator wrote (governance_match). The same rules as the generator: missing / malformed e-mail,
-- missing marital status, age outside 18..90. __SRC__ is replaced by sources/customers-<source>.sql.
INSERT INTO `insurance.curated.customers`
SELECT '__SOURCE__', cust_id, email IS NOT NULL,
       CASE WHEN email LIKE '%@%' THEN SUBSTRING(email FROM POSITION('@' IN email) + 1) END,
       marital, dob, age, income, gov_gen, gov_calc,
       gov_calc = COALESCE(gov_gen, ''), gov_calc = '', change_type, ts
FROM (
  SELECT *, CONCAT_WS(',',
           CASE WHEN email IS NULL THEN 'missingmail' WHEN NOT REGEXP(email, '^[^@ ]+@[^@ ]+\.[^@ ]+$') THEN 'wrongmail' END,
           CASE WHEN marital IS NULL THEN 'missingmarital' END,
           CASE WHEN age NOT BETWEEN 18 AND 90 THEN 'outofrangeage' END) AS gov_calc
  FROM (SELECT *, TIMESTAMPDIFF(YEAR, dob, CURRENT_DATE) AS age FROM (
__SRC__
  ) AS src) AS aged
) AS g
