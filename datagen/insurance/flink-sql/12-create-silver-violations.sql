-- One row per detected violation per change event (append-only audit trail).
CREATE TABLE IF NOT EXISTS `insurance.silver.violations` (
  `entity` STRING,
  `source_system` STRING,
  `entity_id` BIGINT,
  `rule` STRING,
  `detail` STRING,
  `detected_at` BIGINT
) DISTRIBUTED INTO 3 BUCKETS
WITH ('kafka.replication-factor' = '3', 'kafka.retention.time' = '4 d')
