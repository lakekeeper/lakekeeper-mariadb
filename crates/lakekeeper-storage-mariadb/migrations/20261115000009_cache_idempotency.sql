-- Changes to cached entities, read by other replicas to evict their caches. MariaDB exposes no
-- transaction ids or snapshots, so readers poll by `id` and `changed_at` instead.
CREATE TABLE cache_change_log (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    domain VARCHAR(255) NOT NULL,
    `keys` JSON NOT NULL CHECK (JSON_VALID(`keys`) AND JSON_TYPE(`keys`) = 'ARRAY'),
    changed_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    INDEX cache_change_log_changed_at (changed_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE PROCEDURE lakekeeper_record_cache_change(p_domain VARCHAR(255), p_keys JSON)
    INSERT INTO cache_change_log (domain, `keys`) VALUES (p_domain, p_keys);

CREATE TABLE idempotency_record (
    idempotency_key UUID NOT NULL,
    warehouse_id UUID NOT NULL,
    operation VARCHAR(255) NOT NULL,
    http_status INT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (warehouse_id, idempotency_key),
    CONSTRAINT idempotency_record_warehouse_id_fkey FOREIGN KEY (warehouse_id)
        REFERENCES warehouse (warehouse_id) ON DELETE CASCADE,
    INDEX idx_idempotency_created_at (created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE SEQUENCE table_metadata_log_sequence_number_seq START WITH 1 INCREMENT BY 1 NOCACHE;

CREATE SEQUENCE table_snapshot_log_sequence_number_seq START WITH 1 INCREMENT BY 1 NOCACHE;
