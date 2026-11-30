CREATE TABLE process_connector_catalog (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    workspace_id BIGINT UNSIGNED NOT NULL,
    process_key VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    connector_key VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    source_key VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    target_url VARCHAR(512) NOT NULL,
    credential_ref VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    owner VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    operations JSON NOT NULL,
    token_digest BINARY(32) NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    UNIQUE KEY catalog_scope (workspace_id,process_key,connector_key),
    UNIQUE KEY catalog_identity (workspace_id,id),
    UNIQUE KEY intake_credential (token_digest),
    FOREIGN KEY (workspace_id) REFERENCES workspaces(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

ALTER TABLE console_identities MODIFY role ENUM('author','operator','viewer','admin') NOT NULL;

CREATE TABLE process_connector_events (
    workspace_id BIGINT UNSIGNED NOT NULL,
    connector_id BIGINT UNSIGNED NOT NULL,
    event_key VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    source_key VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    event_type VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    digest BINARY(32) NOT NULL,
    state ENUM('unmatched','invalid','blocked','triggered','signaled') NOT NULL,
    detail VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    revision INT UNSIGNED NULL,
    run_id BIGINT UNSIGNED NULL,
    signal_event VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NULL,
    mapped_fields JSON NOT NULL,
    deliveries INT UNSIGNED NOT NULL DEFAULT 1,
    conflicts INT UNSIGNED NOT NULL DEFAULT 0,
    received_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (workspace_id,connector_id,event_key),
    KEY connector_event_filter (workspace_id,state,received_at),
    FOREIGN KEY (workspace_id,connector_id) REFERENCES process_connector_catalog(workspace_id,id),
    FOREIGN KEY (workspace_id,run_id) REFERENCES process_runs(workspace_id,id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

ALTER TABLE process_actions
    ADD COLUMN connector_id BIGINT UNSIGNED NULL,
    ADD COLUMN connector_binding JSON NULL,
    ADD COLUMN connector_attempts SMALLINT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN connector_due DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    ADD COLUMN connector_hold VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    ADD KEY managed_action_due (status,connector_due,id),
    ADD FOREIGN KEY (workspace_id,connector_id) REFERENCES process_connector_catalog(workspace_id,id);
