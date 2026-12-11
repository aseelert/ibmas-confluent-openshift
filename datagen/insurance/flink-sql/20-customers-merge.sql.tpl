-- Silver: __SOURCE__ customers -> insurance.silver.customers. The four rules are evaluated here, from the real columns (the generator's own
-- governance column is never read): e-mail present and valid, marital status present, age 18..90. Only rows that pass all four are written;
-- from the change stream (PostgreSQL) a customer who stops passing is removed from the topic again. The rows that fail are written, with the reason, by 21-violations.
INSERT INTO `insurance.silver.customers`
WITH events AS (
__SRC__
)
SELECT '__SOURCE__', cust_id,
       SUBSTRING(email FROM POSITION('@' IN email) + 1) AS email_domain,
       marital, dob, age, income, change_type, ts, locale
FROM (
  SELECT *, CONCAT_WS(',',
           CASE WHEN email IS NULL THEN 'missingmail' WHEN NOT REGEXP(email, '^[^@ ]+@[^@ ]+\.[^@ ]+$') THEN 'wrongmail' END,
           CASE WHEN marital IS NULL THEN 'missingmarital' END,
           CASE WHEN age NOT BETWEEN 18 AND 90 THEN 'outofrangeage' END) AS gov_calc
  FROM (SELECT *, TIMESTAMPDIFF(YEAR, dob, CURRENT_DATE) AS age FROM events) AS aged
) AS g
WHERE gov_calc = ''
