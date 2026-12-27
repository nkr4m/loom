--liquibase formatted sql

--changeset loom-saga:001-create-saga-nodes-and-events
CREATE TABLE IF NOT EXISTS saga_nodes (
    path_key         VARCHAR(512) PRIMARY KEY,
    root_path_key    VARCHAR(512) NOT NULL,
    node_type        VARCHAR(128) NOT NULL,
    depth            INT          NOT NULL,
    sequence_order   INT          NOT NULL,
    state            VARCHAR(32)  NOT NULL,
    failure_policy   VARCHAR(64)  NOT NULL,
    max_retries      INT          NOT NULL,
    locked_by        VARCHAR(128),
    lease_expires_at TIMESTAMPTZ,
    input_json       TEXT,
    output_json      TEXT,
    metadata_json    TEXT,
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS saga_node_events (
    id            BIGSERIAL    PRIMARY KEY,
    path_key      VARCHAR(512) NOT NULL,
    root_path_key VARCHAR(512) NOT NULL,
    event_type    VARCHAR(64)  NOT NULL,
    details_json  TEXT,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_saga_nodes_active_lease_expiry
    ON saga_nodes (state, lease_expires_at)
    WHERE state IN ('RUNNING', 'COMPENSATING');

CREATE INDEX IF NOT EXISTS idx_saga_nodes_locked_by
    ON saga_nodes (locked_by)
    WHERE locked_by IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_saga_nodes_root_path_key
    ON saga_nodes (root_path_key);

CREATE INDEX IF NOT EXISTS idx_saga_node_events_path_created
    ON saga_node_events (path_key, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_saga_node_events_root_created
    ON saga_node_events (root_path_key, created_at ASC);
--rollback DROP TABLE IF EXISTS saga_node_events; DROP TABLE IF EXISTS saga_nodes;