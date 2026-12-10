-- Pawprints schema v1 for future MySQL integration. Not used at runtime.
CREATE TABLE pawprints_schema_version (
  singleton_id TINYINT PRIMARY KEY,
  version INTEGER NOT NULL,
  CHECK (singleton_id = 1)
) ENGINE=InnoDB;
INSERT INTO pawprints_schema_version (singleton_id, version) VALUES (1, 1);

CREATE TABLE pawprints_events (
  event_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  occurred_at_ms BIGINT NOT NULL,
  severity VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  error_code VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  reporter_component VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  affected_component VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  fingerprint CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  PRIMARY KEY (event_id),
  KEY events_by_time (occurred_at_ms, event_id),
  KEY events_by_fingerprint (fingerprint, occurred_at_ms, event_id),
  CONSTRAINT pawprints_severity CHECK (severity IN ('info','warning','error','critical'))
) ENGINE=InnoDB;
