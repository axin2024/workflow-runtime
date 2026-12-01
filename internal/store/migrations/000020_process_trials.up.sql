CREATE TABLE process_trial_sets (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    workspace_id BIGINT UNSIGNED NOT NULL,
    process_id BIGINT UNSIGNED NOT NULL,
    source_rev INT UNSIGNED NOT NULL,
    target_rev INT UNSIGNED NOT NULL,
    request_key VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    spec_hash BINARY(32) NOT NULL,
    selected_by VARCHAR(64) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    UNIQUE KEY trial_request (workspace_id,request_key),
    UNIQUE KEY trial_workspace (workspace_id,id),
    FOREIGN KEY (workspace_id,process_id,source_rev) REFERENCES process_definitions(workspace_id,process_id,revision),
    FOREIGN KEY (workspace_id,process_id,target_rev) REFERENCES process_definitions(workspace_id,process_id,revision)
) ENGINE=InnoDB;

ALTER TABLE process_runs ADD COLUMN migration_input JSON NULL;

CREATE TABLE process_trial_samples (
    workspace_id BIGINT UNSIGNED NOT NULL,
    set_id BIGINT UNSIGNED NOT NULL,
    run_id BIGINT UNSIGNED NOT NULL,
    snapshot JSON NOT NULL,
    PRIMARY KEY (workspace_id,set_id,run_id),
    FOREIGN KEY (workspace_id,set_id) REFERENCES process_trial_sets(workspace_id,id),
    FOREIGN KEY (workspace_id,run_id) REFERENCES process_runs(workspace_id,id)
) ENGINE=InnoDB;

ALTER TABLE process_migration_batches
    ADD COLUMN staged BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN wave_state ENUM('open','paused','stopped','done') NOT NULL DEFAULT 'open',
    ADD COLUMN policy JSON NULL;

ALTER TABLE process_migration_targets
    MODIFY COLUMN reason VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    ADD COLUMN before_input JSON NULL,
    ADD COLUMN original_deadline DATETIME(6) NULL,
    ADD COLUMN after_transition BIGINT UNSIGNED NULL,
    ADD COLUMN reversed_at DATETIME(6) NULL;

CREATE TABLE process_migration_waves (
    workspace_id BIGINT UNSIGNED NOT NULL,
    migration_id BIGINT UNSIGNED NOT NULL,
    request_key VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    actor VARCHAR(64) NOT NULL,
    command VARCHAR(20) NOT NULL,
    targets JSON NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (workspace_id,migration_id,request_key),
    FOREIGN KEY (workspace_id,migration_id) REFERENCES process_migration_batches(workspace_id,id)
) ENGINE=InnoDB;
