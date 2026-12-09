-- One row per detected violation per change event (append-only audit trail).
CREATE TABLE IF NOT EXISTS `insurance.governance.violations` (
  `entity` STRING,
  `source_system` STRING,
  `entity_id` BIGINT,
  `rule` STRING,
  `detail` STRING,
  `detected_at` BIGINT
)
