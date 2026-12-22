-- SQLite cannot alter a CHECK constraint, so rebuild queue to admit source 8
-- (war_killmails). sqlx runs this file in one transaction.
CREATE TABLE queue_new (
  id INTEGER PRIMARY KEY,
  lane INTEGER NOT NULL CHECK (lane BETWEEN 0 AND 3),
  not_before_ms INTEGER NOT NULL,
  hash BLOB NOT NULL CHECK (length(hash) = 20),
  attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  source INTEGER NOT NULL CHECK (source BETWEEN 1 AND 8),
  principal TEXT,
  enqueued_at_ms INTEGER NOT NULL,
  lease_until_ms INTEGER NOT NULL DEFAULT 0,
  claim INTEGER NOT NULL DEFAULT 0
);
INSERT INTO queue_new
  (id, lane, not_before_ms, hash, attempts, source, principal, enqueued_at_ms, lease_until_ms, claim)
SELECT id, lane, not_before_ms, hash, attempts, source, principal, enqueued_at_ms, lease_until_ms, claim
FROM queue;
DROP TABLE queue;
ALTER TABLE queue_new RENAME TO queue;
CREATE INDEX queue_due ON queue (lane, not_before_ms);
CREATE INDEX queue_lease ON queue (lease_until_ms);
CREATE INDEX queue_enqueued ON queue (lane, enqueued_at_ms);
