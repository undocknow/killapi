CREATE TABLE auth (
  character_id INTEGER PRIMARY KEY CHECK (character_id > 0),
  token_blob BLOB NOT NULL CHECK (length(token_blob) >= 41),
  scopes TEXT NOT NULL,
  corporation_id INTEGER CHECK (corporation_id IS NULL OR corporation_id > 0),
  added_at INTEGER NOT NULL,
  access_token TEXT NOT NULL,
  access_expires_at INTEGER NOT NULL,
  character_name TEXT NOT NULL,
  corporation_resolved_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE feed (
  kind INTEGER NOT NULL CHECK (kind IN (1, 2)),
  entity_id INTEGER NOT NULL CHECK (entity_id > 0),
  character_id INTEGER NOT NULL REFERENCES auth(character_id) ON DELETE CASCADE,
  etag TEXT,
  last_modified TEXT,
  next_poll_at INTEGER NOT NULL,
  highest_seen_id INTEGER NOT NULL DEFAULT 0 CHECK (highest_seen_id >= 0),
  failures INTEGER NOT NULL DEFAULT 0 CHECK (failures >= 0),
  status TEXT NOT NULL CHECK (status IN ('active', 'needs_reauth', 'forbidden_role', 'disabled')),
  last_new_kills INTEGER NOT NULL DEFAULT 0 CHECK (last_new_kills >= 0),
  last_poll_at INTEGER,
  leased INTEGER NOT NULL DEFAULT 0 CHECK (leased IN (0, 1)),
  PRIMARY KEY (kind, entity_id)
);
CREATE INDEX feed_due ON feed (status, leased, next_poll_at);
