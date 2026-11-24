CREATE TABLE IF NOT EXISTS qr_auth_store_identity (
    singleton integer PRIMARY KEY CHECK (singleton = 1),
    store_id text NOT NULL CHECK (typeof(store_id) = 'text' AND length(store_id) = 36 AND instr(store_id, char(0)) = 0
        AND substr(store_id, 9, 1) = '-' AND substr(store_id, 14, 1) = '-'
        AND substr(store_id, 19, 1) = '-' AND substr(store_id, 24, 1) = '-'
        AND length(replace(store_id, '-', '')) = 32 AND replace(store_id, '-', '') NOT GLOB '*[^0-9a-f]*'),
    generation text NOT NULL CHECK (typeof(generation) = 'text' AND length(generation) = 36 AND instr(generation, char(0)) = 0
        AND substr(generation, 9, 1) = '-' AND substr(generation, 14, 1) = '-'
        AND substr(generation, 19, 1) = '-' AND substr(generation, 24, 1) = '-'
        AND length(replace(generation, '-', '')) = 32 AND replace(generation, '-', '') NOT GLOB '*[^0-9a-f]*')
);

CREATE TABLE IF NOT EXISTS qr_auth_pairing_attempts (
    attempt_id text NOT NULL PRIMARY KEY CHECK (typeof(attempt_id) = 'text' AND length(attempt_id) = 36 AND instr(attempt_id, char(0)) = 0
        AND substr(attempt_id, 9, 1) = '-' AND substr(attempt_id, 14, 1) = '-'
        AND substr(attempt_id, 19, 1) = '-' AND substr(attempt_id, 24, 1) = '-'
        AND length(replace(attempt_id, '-', '')) = 32 AND replace(attempt_id, '-', '') NOT GLOB '*[^0-9a-f]*'),
    generation text NOT NULL CHECK (typeof(generation) = 'text' AND length(generation) = 36 AND instr(generation, char(0)) = 0
        AND substr(generation, 9, 1) = '-' AND substr(generation, 14, 1) = '-'
        AND substr(generation, 19, 1) = '-' AND substr(generation, 24, 1) = '-'
        AND length(replace(generation, '-', '')) = 32 AND replace(generation, '-', '') NOT GLOB '*[^0-9a-f]*'),
    jid text NOT NULL,
    credential_fingerprint text NOT NULL,
    status text NOT NULL CHECK (status IN ('reserved', 'committed', 'abandoned'))
);
