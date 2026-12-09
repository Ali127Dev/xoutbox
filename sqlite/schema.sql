CREATE TABLE IF NOT EXISTS {t} (
    seq           INTEGER PRIMARY KEY AUTOINCREMENT,
    id            TEXT    NOT NULL UNIQUE,
    topic         TEXT    NOT NULL,
    partition_key TEXT    NOT NULL DEFAULT '',
    event_type    TEXT    NOT NULL DEFAULT '',
    payload       BLOB    NOT NULL,
    headers       TEXT,
    status        TEXT    NOT NULL DEFAULT 'pending',
    attempts      INTEGER NOT NULL DEFAULT 0,
    max_attempts  INTEGER NOT NULL DEFAULT 10,
    last_error    TEXT,
    locked_by     TEXT,
    locked_until  INTEGER,
    available_at  INTEGER NOT NULL,
    created_at    INTEGER NOT NULL DEFAULT (CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER)),
    published_at  INTEGER
);
CREATE INDEX IF NOT EXISTS {n}_claim_idx ON {t} (seq) WHERE status IN ('pending', 'processing');
CREATE INDEX IF NOT EXISTS {n}_key_idx ON {t} (partition_key, seq) WHERE status IN ('pending', 'processing');
CREATE INDEX IF NOT EXISTS {n}_published_idx ON {t} (published_at) WHERE status = 'published'
