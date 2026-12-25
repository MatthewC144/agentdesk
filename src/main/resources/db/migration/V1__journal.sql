CREATE OR REPLACE FUNCTION ad_manifest(id text, plan jsonb) RETURNS text
LANGUAGE SQL STABLE
RETURN encode(sha256(convert_to(jsonb_build_array('manifest-v1', id, plan)::text, 'UTF8')), 'hex');

CREATE OR REPLACE FUNCTION ad_projection(id text, state jsonb, saved jsonb) RETURNS text
LANGUAGE SQL STABLE
RETURN encode(sha256(convert_to(jsonb_build_array('projection-v1', id, state, saved IS NULL, saved)::text, 'UTF8')), 'hex');

CREATE TABLE IF NOT EXISTS ad_run (
    run_id text PRIMARY KEY CHECK (run_id ~ '^[A-Za-z0-9_-]{1,64}$'),
    tasks jsonb NOT NULL,
    snapshot jsonb NOT NULL,
    checkpoint jsonb,
    committed_cursor integer NOT NULL CHECK (committed_cursor BETWEEN 0 AND 4096),
    manifest_digest text NOT NULL,
    projection_digest text NOT NULL,
    journal_digest text NOT NULL
);

CREATE TABLE IF NOT EXISTS ad_event (
    run_id text NOT NULL REFERENCES ad_run (run_id),
    cursor integer NOT NULL CHECK (cursor BETWEEN 1 AND 4096),
    event_id text NOT NULL CHECK (event_id ~ '^[A-Za-z0-9_-]{1,64}$'),
    task_id text NOT NULL CHECK (task_id ~ '^[A-Za-z0-9_-]{1,64}$'),
    attempt integer NOT NULL CHECK (attempt BETWEEN 1 AND 16),
    seq integer NOT NULL CHECK (seq BETWEEN 1 AND 256),
    kind text NOT NULL,
    tokens bigint NOT NULL,
    previous_digest text NOT NULL,
    PRIMARY KEY (run_id, cursor),
    UNIQUE (run_id, event_id),
    UNIQUE (run_id, task_id, attempt, seq),
    CHECK (
        (kind = 'START' AND seq = 1 AND tokens = 0) OR
        (kind = 'USAGE' AND seq BETWEEN 2 AND 255 AND tokens BETWEEN 1 AND 1000000000) OR
        (kind IN ('USAGE_ZERO','USAGE_UNKNOWN') AND seq = 2 AND tokens = 0) OR
        (kind IN ('SUCCEEDED','FAILED') AND seq > 1 AND tokens = 0)
    )
);
