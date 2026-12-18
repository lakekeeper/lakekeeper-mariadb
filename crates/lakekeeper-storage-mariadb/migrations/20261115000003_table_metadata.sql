CREATE TABLE table_schema (
    schema_id INT NOT NULL,
    table_id UUID NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id, schema_id),
    CONSTRAINT table_schema_table_id_fkey FOREIGN KEY (warehouse_id, table_id)
        REFERENCES `table` (warehouse_id, table_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_current_schema (
    table_id UUID NOT NULL,
    schema_id INT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id),
    CONSTRAINT table_current_schema_table_id_schema_id_fkey FOREIGN KEY (warehouse_id, table_id, schema_id)
        REFERENCES table_schema (warehouse_id, table_id, schema_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_partition_spec (
    partition_spec_id INT NOT NULL,
    table_id UUID NOT NULL,
    partition_spec JSON NOT NULL CHECK (JSON_VALID(partition_spec)),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id, partition_spec_id),
    CONSTRAINT table_partition_spec_table_id_fkey FOREIGN KEY (warehouse_id, table_id)
        REFERENCES `table` (warehouse_id, table_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_default_partition_spec (
    table_id UUID NOT NULL,
    partition_spec_id INT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id),
    CONSTRAINT table_default_partition_spec_table_id_partition_spec_id_fkey
        FOREIGN KEY (warehouse_id, table_id, partition_spec_id)
        REFERENCES table_partition_spec (warehouse_id, table_id, partition_spec_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_sort_order (
    sort_order_id BIGINT NOT NULL,
    table_id UUID NOT NULL,
    sort_order JSON NOT NULL CHECK (JSON_VALID(sort_order)),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id, sort_order_id),
    CONSTRAINT table_sort_order_table_id_fkey FOREIGN KEY (warehouse_id, table_id)
        REFERENCES `table` (warehouse_id, table_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_default_sort_order (
    table_id UUID NOT NULL,
    sort_order_id BIGINT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id),
    CONSTRAINT table_default_sort_order_table_id_sort_order_id_fkey
        FOREIGN KEY (warehouse_id, table_id, sort_order_id)
        REFERENCES table_sort_order (warehouse_id, table_id, sort_order_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_snapshot (
    snapshot_id BIGINT NOT NULL,
    table_id UUID NOT NULL,
    parent_snapshot_id BIGINT NULL,
    sequence_number BIGINT NOT NULL,
    manifest_list TEXT NOT NULL,
    summary JSON NOT NULL CHECK (JSON_VALID(summary)),
    schema_id INT NULL,
    timestamp_ms BIGINT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    first_row_id BIGINT NULL,
    assigned_rows BIGINT NULL,
    key_id VARCHAR(255) NULL,
    PRIMARY KEY (warehouse_id, table_id, snapshot_id),
    CONSTRAINT table_snapshot_table_id_fkey FOREIGN KEY (warehouse_id, table_id)
        REFERENCES `table` (warehouse_id, table_id) ON DELETE CASCADE,
    CONSTRAINT table_snapshot_table_id_schema_id_fkey FOREIGN KEY (warehouse_id, table_id, schema_id)
        REFERENCES table_schema (warehouse_id, table_id, schema_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_refs (
    table_id UUID NOT NULL,
    table_ref_name VARCHAR(255) NOT NULL,
    snapshot_id BIGINT NOT NULL,
    retention JSON NOT NULL CHECK (JSON_VALID(retention)),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id, table_ref_name),
    CONSTRAINT table_refs_table_id_fkey FOREIGN KEY (warehouse_id, table_id)
        REFERENCES `table` (warehouse_id, table_id) ON DELETE CASCADE,
    CONSTRAINT table_refs_table_id_snapshot_id_fkey FOREIGN KEY (warehouse_id, table_id, snapshot_id)
        REFERENCES table_snapshot (warehouse_id, table_id, snapshot_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_snapshot_log (
    sequence_number BIGINT NOT NULL AUTO_INCREMENT,
    table_id UUID NOT NULL,
    snapshot_id BIGINT NOT NULL,
    `timestamp` BIGINT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id, sequence_number),
    -- InnoDB requires an index led by the AUTO_INCREMENT column.
    INDEX table_snapshot_log_sequence_number_idx (sequence_number),
    CONSTRAINT table_snapshot_log_table_id_fkey FOREIGN KEY (warehouse_id, table_id)
        REFERENCES `table` (warehouse_id, table_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_metadata_log (
    sequence_number BIGINT NOT NULL AUTO_INCREMENT,
    table_id UUID NOT NULL,
    `timestamp` BIGINT NOT NULL,
    metadata_file TEXT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id, sequence_number),
    -- InnoDB requires an index led by the AUTO_INCREMENT column.
    INDEX table_metadata_log_sequence_number_idx (sequence_number),
    CONSTRAINT table_metadata_log_table_id_fkey FOREIGN KEY (warehouse_id, table_id)
        REFERENCES `table` (warehouse_id, table_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_statistics (
    snapshot_id BIGINT NOT NULL,
    table_id UUID NOT NULL,
    statistics_path TEXT NOT NULL,
    file_size_in_bytes BIGINT NOT NULL,
    file_footer_size_in_bytes BIGINT NOT NULL,
    key_metadata TEXT NULL,
    blob_metadata JSON NOT NULL CHECK (JSON_VALID(blob_metadata)),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id, snapshot_id),
    CONSTRAINT table_statistics_table_id_snapshot_id_fkey FOREIGN KEY (warehouse_id, table_id, snapshot_id)
        REFERENCES table_snapshot (warehouse_id, table_id, snapshot_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE partition_statistics (
    snapshot_id BIGINT NOT NULL,
    table_id UUID NOT NULL,
    statistics_path TEXT NOT NULL,
    file_size_in_bytes BIGINT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id, snapshot_id),
    CONSTRAINT partition_statistics_table_id_fkey FOREIGN KEY (warehouse_id, table_id)
        REFERENCES `table` (warehouse_id, table_id) ON DELETE CASCADE,
    CONSTRAINT partition_statistics_table_id_snapshot_id_fkey FOREIGN KEY (warehouse_id, table_id, snapshot_id)
        REFERENCES table_snapshot (warehouse_id, table_id, snapshot_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_encryption_keys (
    warehouse_id UUID NOT NULL,
    table_id UUID NOT NULL,
    key_id VARCHAR(255) NOT NULL,
    encrypted_key_metadata LONGBLOB NOT NULL,
    encrypted_by_id VARCHAR(255) NULL,
    properties JSON NULL CHECK (properties IS NULL OR JSON_VALID(properties)),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (warehouse_id, table_id, key_id),
    CONSTRAINT table_encryption_keys_table_id_fkey FOREIGN KEY (warehouse_id, table_id)
        REFERENCES `table` (warehouse_id, table_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;
