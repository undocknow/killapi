CREATE TABLE queue (
  id INTEGER PRIMARY KEY,
  lane INTEGER NOT NULL CHECK (lane BETWEEN 0 AND 3),
  not_before_ms INTEGER NOT NULL,
  hash BLOB NOT NULL CHECK (length(hash) = 20),
  attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  source INTEGER NOT NULL CHECK (source BETWEEN 1 AND 7),
  principal TEXT,
  enqueued_at_ms INTEGER NOT NULL,
  lease_until_ms INTEGER NOT NULL DEFAULT 0,
  claim INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX queue_due ON queue (lane, not_before_ms);
CREATE INDEX queue_lease ON queue (lease_until_ms);

CREATE TABLE failed (
  id INTEGER PRIMARY KEY,
  reason INTEGER NOT NULL CHECK (reason BETWEEN 1 AND 3),
  at INTEGER NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0)
);
CREATE INDEX failed_at ON failed (at);

CREATE TABLE api_keys (
  key_hash BLOB PRIMARY KEY CHECK (length(key_hash) = 32),
  name TEXT NOT NULL,
  rate_per_hour INTEGER NOT NULL CHECK (rate_per_hour > 0),
  burst INTEGER NOT NULL CHECK (burst > 0),
  created_at INTEGER NOT NULL,
  suspended_until INTEGER NOT NULL DEFAULT 0,
  recent_outcomes INTEGER NOT NULL DEFAULT 0,
  quota_tokens REAL NOT NULL,
  quota_updated_ms INTEGER NOT NULL
);

CREATE TABLE peers (
  name TEXT PRIMARY KEY,
  suspended_until INTEGER NOT NULL DEFAULT 0,
  recent_outcomes INTEGER NOT NULL DEFAULT 0
);
