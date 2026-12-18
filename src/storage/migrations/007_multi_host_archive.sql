-- Multi-host archive identity. Rebuilds `conversations` only, keeping every
-- id so child rows (messages, usage_events, embeddings, conversation_links)
-- need no rewrite. The runner applies this with foreign_keys OFF and
-- legacy_alter_table ON, then requires an empty foreign_key_check.

CREATE TABLE conversations_v7 (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    host               TEXT NOT NULL DEFAULT 'local',
    agent              TEXT NOT NULL,
    external_id        TEXT,
    title              TEXT,
    workspace          TEXT,
    source_path        TEXT NOT NULL,       -- where this host's copy was read
    logical_source_key TEXT NOT NULL,       -- host-stable source identity
    started_at         INTEGER,
    ended_at           INTEGER,
    indexed_at         INTEGER NOT NULL,
    source_mtime_max   INTEGER NOT NULL,
    source_fingerprint TEXT NOT NULL,
    logical_session_id TEXT,
    parent_external_id TEXT,
    record_kind        TEXT NOT NULL DEFAULT 'top_level',
    is_synthetic       INTEGER NOT NULL DEFAULT 0,
    UNIQUE (host, agent, logical_source_key)
);

INSERT INTO conversations_v7
    (id, host, agent, external_id, title, workspace, source_path, logical_source_key,
     started_at, ended_at, indexed_at, source_mtime_max, source_fingerprint,
     logical_session_id, parent_external_id, record_kind, is_synthetic)
SELECT id, 'local', agent, external_id, title, workspace, source_path, source_path,
       started_at, ended_at, indexed_at, source_mtime_max, source_fingerprint,
       logical_session_id, parent_external_id, record_kind, is_synthetic
FROM conversations
ORDER BY id;

-- Keep the AUTOINCREMENT high-water mark, which can exceed MAX(id) after
-- deletions, so a rebuilt table never reuses an id.
INSERT INTO sqlite_sequence (name, seq)
SELECT 'conversations_v7', 0
WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = 'conversations_v7')
  AND EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = 'conversations');

UPDATE sqlite_sequence
SET seq = max(
    seq,
    COALESCE((SELECT MAX(old.seq) FROM sqlite_sequence AS old WHERE old.name = 'conversations'), 0),
    COALESCE((SELECT MAX(id) FROM conversations_v7), 0)
)
WHERE name = 'conversations_v7';

DROP TABLE conversations;
ALTER TABLE conversations_v7 RENAME TO conversations;

CREATE INDEX idx_conv_agent ON conversations(agent);
CREATE INDEX idx_conv_workspace ON conversations(workspace);
CREATE INDEX idx_conv_started ON conversations(started_at);
CREATE INDEX idx_conv_fingerprint ON conversations(source_fingerprint);
CREATE INDEX idx_conv_logical_session ON conversations(agent, logical_session_id);
CREATE INDEX idx_conv_record_kind ON conversations(record_kind);
CREATE INDEX idx_conv_synthetic ON conversations(is_synthetic);
CREATE INDEX idx_conv_agent_external_id ON conversations(agent, external_id);
CREATE INDEX idx_conv_source_path ON conversations(source_path);
CREATE INDEX idx_conv_host ON conversations(host);
CREATE INDEX idx_conv_host_agent ON conversations(host, agent);
CREATE INDEX idx_conv_host_source_path ON conversations(host, source_path);
CREATE INDEX idx_conv_host_source_key ON conversations(host, logical_source_key);
CREATE INDEX idx_conv_host_agent_external_id ON conversations(host, agent, external_id);
CREATE INDEX idx_conv_host_logical_session ON conversations(host, agent, logical_session_id);

-- Content digests of the files that produced each indexed conversation.
CREATE TABLE conversation_source_digests (
    conversation_id INTEGER NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    host            TEXT NOT NULL,
    logical_path    TEXT NOT NULL,
    sha256          TEXT NOT NULL,
    PRIMARY KEY (conversation_id, logical_path)
);

CREATE INDEX idx_conv_digests_lookup ON conversation_source_digests(host, logical_path, sha256);

-- Per-(host, agent) scan cursors. Seeded for the local host from the flat
-- per-agent meta keys written by earlier schemas.
CREATE TABLE host_scan_state (
    host                 TEXT NOT NULL,
    agent                TEXT NOT NULL,
    parser_revision      TEXT,
    redactor_fingerprint TEXT,
    root_fingerprint     TEXT,
    last_scan_ts         INTEGER,
    complete             INTEGER NOT NULL DEFAULT 0,
    updated_at           INTEGER NOT NULL,
    PRIMARY KEY (host, agent)
);

WITH prefixes(prefix) AS (
    VALUES ('connector_parser_revision_'),
           ('connector_redactor_fingerprint_'),
           ('connector_root_fingerprint_')
),
agents(agent) AS (
    SELECT DISTINCT substr(meta.key, length(prefixes.prefix) + 1)
    FROM meta
    JOIN prefixes ON substr(meta.key, 1, length(prefixes.prefix)) = prefixes.prefix
    WHERE length(meta.key) > length(prefixes.prefix)
)
INSERT INTO host_scan_state
    (host, agent, parser_revision, redactor_fingerprint, root_fingerprint,
     last_scan_ts, complete, updated_at)
SELECT 'local',
       agents.agent,
       (SELECT value FROM meta WHERE key = 'connector_parser_revision_' || agents.agent),
       (SELECT value FROM meta WHERE key = 'connector_redactor_fingerprint_' || agents.agent),
       (SELECT value FROM meta WHERE key = 'connector_root_fingerprint_' || agents.agent),
       (SELECT CAST(value AS INTEGER) FROM meta
        WHERE key = 'last_scan_ts' AND value GLOB '[0-9]*'),
       COALESCE((SELECT value NOT IN ('', '__incomplete__') FROM meta
                 WHERE key = 'connector_root_fingerprint_' || agents.agent), 0),
       CAST(unixepoch('subsec') * 1000 AS INTEGER)
FROM agents;

-- Where each host's receipt log has been consumed up to.
CREATE TABLE receipt_cursors (
    host          TEXT PRIMARY KEY,
    receipts_path TEXT NOT NULL,
    file_inode    INTEGER,
    file_offset   INTEGER NOT NULL DEFAULT 0,
    last_seq      INTEGER,
    updated_at    INTEGER NOT NULL
);

INSERT OR IGNORE INTO meta (key, value) VALUES ('archive_mode', 'off');
INSERT OR IGNORE INTO meta (key, value) VALUES ('default_host', 'local');
