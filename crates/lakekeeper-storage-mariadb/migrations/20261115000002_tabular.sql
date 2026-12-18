CREATE TABLE tabular (
    tabular_id UUID NOT NULL,
    namespace_id UUID NOT NULL,
    name VARCHAR(255) NOT NULL COLLATE utf8mb4_0900_as_ci,
    typ ENUM('table', 'view', 'generic-table') NOT NULL,
    metadata_location TEXT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    deleted_at DATETIME(6) NULL,
    -- `deleted_at` with NULL mapped to a fixed value, so live tabulars are unique by name
    -- (Postgres: UNIQUE NULLS NOT DISTINCT).
    deleted_at_key DATETIME(6) AS (COALESCE(deleted_at, '1000-01-01 00:00:00')) STORED,
    fs_protocol VARCHAR(64) NOT NULL,
    fs_location TEXT NOT NULL,
    protected BOOLEAN NOT NULL DEFAULT FALSE,
    warehouse_id UUID NOT NULL,
    -- Compact JSON of the namespace name; follows namespace renames through the foreign key.
    -- Nullable because MariaDB allows neither NOT NULL nor a CHECK on a column that an
    -- ON UPDATE CASCADE foreign key writes; inserts always set it.
    tabular_namespace_name VARCHAR(700) NULL COLLATE utf8mb4_0900_as_ci,
    PRIMARY KEY (warehouse_id, tabular_id),
    CONSTRAINT tabular_metadata_location_check CHECK (
        (typ = 'view' AND metadata_location IS NOT NULL) OR typ IN ('table', 'generic-table')
    ),
    CONSTRAINT tabular_fs_location_no_trailing_slash CHECK (fs_location NOT LIKE '%/'),
    CONSTRAINT unique_name_per_namespace_id UNIQUE (warehouse_id, namespace_id, name, deleted_at_key),
    CONSTRAINT tabular_warehouse_id_tabular_id_namespace_name_key UNIQUE (warehouse_id, tabular_id, tabular_namespace_name),
    CONSTRAINT tabular_warehouse_id_namespace_id_fkey FOREIGN KEY (warehouse_id, namespace_id)
        REFERENCES namespace (warehouse_id, namespace_id) ON DELETE CASCADE,
    CONSTRAINT tabular_warehouse_id_namespace_id_namespace_name_fkey
        FOREIGN KEY (warehouse_id, namespace_id, tabular_namespace_name)
        REFERENCES namespace (warehouse_id, namespace_id, namespace_path) ON UPDATE CASCADE,
    INDEX tabular_warehouse_id_location_idx (warehouse_id, fs_location(255)),
    INDEX tabular_warehouse_namespace_created_at_idx (warehouse_id, namespace_id, created_at, tabular_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

-- One row per location lock key (see `ensure_location_available`). A create upserts the keys of
-- its location and holds their row locks until it commits, so creates at colliding locations
-- serialize.
CREATE TABLE tabular_location_lock (
    warehouse_id UUID NOT NULL,
    lock_key BIGINT NOT NULL,
    PRIMARY KEY (warehouse_id, lock_key),
    CONSTRAINT tabular_location_lock_warehouse_id_fkey FOREIGN KEY (warehouse_id)
        REFERENCES warehouse (warehouse_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE `table` (
    table_id UUID NOT NULL DEFAULT (UUID_V7()),
    metadata JSON NULL CHECK (metadata IS NULL),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    table_format_version ENUM('1', '2', '3') NOT NULL,
    last_column_id INT NOT NULL,
    last_sequence_number BIGINT NOT NULL,
    last_updated_ms BIGINT NOT NULL,
    last_partition_id INT NOT NULL,
    warehouse_id UUID NOT NULL,
    next_row_id BIGINT NOT NULL CHECK (next_row_id >= 0),
    PRIMARY KEY (warehouse_id, table_id),
    CONSTRAINT table_tabular_ident_fk FOREIGN KEY (warehouse_id, table_id)
        REFERENCES tabular (warehouse_id, tabular_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE table_properties (
    table_id UUID NOT NULL,
    `key` VARCHAR(255) NOT NULL,
    value TEXT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, table_id, `key`),
    CONSTRAINT table_properties_table_id_fkey FOREIGN KEY (warehouse_id, table_id)
        REFERENCES `table` (warehouse_id, table_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE view (
    view_id UUID NOT NULL DEFAULT (UUID_V7()),
    view_format_version ENUM('v1') NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, view_id),
    CONSTRAINT view_tabular_ident_fk FOREIGN KEY (warehouse_id, view_id)
        REFERENCES tabular (warehouse_id, tabular_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE view_properties (
    view_id UUID NOT NULL,
    `key` VARCHAR(255) NOT NULL,
    value TEXT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, view_id, `key`),
    CONSTRAINT view_properties_view_id_fkey FOREIGN KEY (warehouse_id, view_id)
        REFERENCES view (warehouse_id, view_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE generic_table (
    warehouse_id UUID NOT NULL,
    generic_table_id UUID NOT NULL,
    format VARCHAR(64) NOT NULL,
    doc TEXT NULL,
    schema_info JSON NULL,
    statistics JSON NULL,
    version BIGINT NOT NULL DEFAULT 0,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (warehouse_id, generic_table_id),
    CONSTRAINT generic_table_format_check CHECK ((format COLLATE utf8mb4_nopad_bin) REGEXP '^[a-z][a-z0-9_-]{0,63}$'),
    CONSTRAINT generic_table_schema_info_check CHECK (
        schema_info IS NULL OR (JSON_VALID(schema_info) AND LENGTH(schema_info) <= 1048576)
    ),
    CONSTRAINT generic_table_statistics_check CHECK (
        statistics IS NULL OR (JSON_VALID(statistics) AND LENGTH(statistics) <= 1048576)
    ),
    CONSTRAINT generic_table_warehouse_id_generic_table_id_fkey FOREIGN KEY (warehouse_id, generic_table_id)
        REFERENCES tabular (warehouse_id, tabular_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TRIGGER generic_table_increment_version BEFORE UPDATE ON generic_table FOR EACH ROW
    SET NEW.version = IF(
        NEW.format <=> OLD.format AND NEW.doc <=> OLD.doc
            AND NEW.schema_info <=> OLD.schema_info AND NEW.statistics <=> OLD.statistics,
        OLD.version,
        OLD.version + 1
    );

CREATE TABLE generic_table_properties (
    warehouse_id UUID NOT NULL,
    generic_table_id UUID NOT NULL,
    `key` VARCHAR(255) NOT NULL,
    value TEXT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (warehouse_id, generic_table_id, `key`),
    CONSTRAINT generic_table_properties_warehouse_id_generic_table_id_fkey
        FOREIGN KEY (warehouse_id, generic_table_id)
        REFERENCES generic_table (warehouse_id, generic_table_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE tabular_field (
    warehouse_id UUID NOT NULL,
    tabular_id UUID NOT NULL,
    field_id INT NOT NULL,
    PRIMARY KEY (warehouse_id, tabular_id, field_id),
    CONSTRAINT tabular_field_warehouse_id_tabular_id_fkey FOREIGN KEY (warehouse_id, tabular_id)
        REFERENCES tabular (warehouse_id, tabular_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE schema_field (
    warehouse_id UUID NOT NULL,
    tabular_id UUID NOT NULL,
    schema_id INT NOT NULL,
    field_id INT NOT NULL,
    parent_field_id INT NULL,
    ordinal INT NOT NULL,
    name TEXT NOT NULL,
    required BOOLEAN NOT NULL,
    doc TEXT NULL,
    type_kind ENUM(
        'boolean', 'int', 'long', 'float', 'double', 'decimal', 'date', 'time', 'timestamp',
        'timestamptz', 'timestamp_ns', 'timestamptz_ns', 'string', 'uuid', 'fixed', 'binary',
        'geometry', 'geography', 'unknown', 'variant', 'struct', 'list', 'map'
    ) NOT NULL,
    type_params JSON NULL,
    initial_default JSON NULL,
    write_default JSON NULL,
    is_identifier BOOLEAN NOT NULL,
    PRIMARY KEY (warehouse_id, tabular_id, schema_id, field_id),
    CONSTRAINT schema_field_warehouse_id_tabular_id_field_id_fkey FOREIGN KEY (warehouse_id, tabular_id, field_id)
        REFERENCES tabular_field (warehouse_id, tabular_id, field_id),
    CONSTRAINT schema_field_warehouse_id_tabular_id_fkey FOREIGN KEY (warehouse_id, tabular_id)
        REFERENCES tabular (warehouse_id, tabular_id) ON DELETE CASCADE,
    INDEX schema_field_assembly (warehouse_id, tabular_id, schema_id, parent_field_id, ordinal),
    INDEX schema_field_by_field (warehouse_id, tabular_id, field_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

-- Removes a column once no schema references it (Postgres: statement-level trigger).
CREATE TRIGGER schema_field_gc AFTER DELETE ON schema_field FOR EACH ROW
    DELETE FROM tabular_field
    WHERE warehouse_id = OLD.warehouse_id AND tabular_id = OLD.tabular_id AND field_id = OLD.field_id
        AND NOT EXISTS (
            SELECT 1 FROM schema_field f
            WHERE f.warehouse_id = OLD.warehouse_id AND f.tabular_id = OLD.tabular_id
                AND f.field_id = OLD.field_id
        );
