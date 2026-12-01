-- Apply to each independent domain write database with MySQL 8.0+.
-- Domain tables intentionally remain undefined until business implementation.

CREATE TABLE IF NOT EXISTS platform_outbox (
    id BIGINT NOT NULL AUTO_INCREMENT,
    event_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    aggregate_key VARCHAR(257) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    aggregate_sequence BIGINT UNSIGNED NOT NULL,
    event_type VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    payload JSON NOT NULL,
    occurred_at DATETIME(6) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    available_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    attempts INT UNSIGNED NOT NULL DEFAULT 0,
    lease_token CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL,
    lease_until DATETIME(6) NULL,
    delivered_at DATETIME(6) NULL,
    failed_at DATETIME(6) NULL,
    last_error VARCHAR(64) CHARACTER SET ascii NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_outbox_event (event_id),
    KEY ix_outbox_claim (delivered_at, failed_at, available_at, id),
    KEY ix_outbox_aggregate (aggregate_key, aggregate_sequence)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS platform_event_receipts (
    consumer_name VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    event_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    event_hash BINARY(32) NOT NULL,
    processed_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (consumer_name, event_id),
    KEY ix_receipts_retention (processed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
