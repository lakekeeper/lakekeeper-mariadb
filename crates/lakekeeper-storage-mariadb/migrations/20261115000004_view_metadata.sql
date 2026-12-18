CREATE TABLE view_schema (
    schema_id INT NOT NULL,
    view_id UUID NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    CONSTRAINT unique_schema_per_view PRIMARY KEY (warehouse_id, view_id, schema_id),
    CONSTRAINT view_schema_view_id_fkey FOREIGN KEY (warehouse_id, view_id)
        REFERENCES view (warehouse_id, view_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE view_version (
    view_id UUID NOT NULL,
    version_id INT NOT NULL,
    schema_id INT NOT NULL,
    `timestamp` DATETIME(6) NOT NULL,
    default_namespace_id UUID NULL,
    default_catalog TEXT NULL,
    summary JSON NOT NULL CHECK (JSON_VALID(summary)),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    CONSTRAINT unique_version_per_metadata PRIMARY KEY (warehouse_id, view_id, version_id),
    CONSTRAINT view_version_default_namespace_id_fkey FOREIGN KEY (default_namespace_id)
        REFERENCES namespace (namespace_id),
    CONSTRAINT view_version_view_id_schema_id_fkey FOREIGN KEY (warehouse_id, view_id, schema_id)
        REFERENCES view_schema (warehouse_id, view_id, schema_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE current_view_metadata_version (
    view_id UUID NOT NULL,
    version_id INT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, view_id),
    CONSTRAINT current_view_metadata_version_view_id_fkey FOREIGN KEY (warehouse_id, view_id)
        REFERENCES view (warehouse_id, view_id) ON DELETE CASCADE,
    CONSTRAINT current_view_metadata_version_view_id_version_id_fkey FOREIGN KEY (warehouse_id, view_id, version_id)
        REFERENCES view_version (warehouse_id, view_id, version_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE view_representation (
    view_representation_id UUID NOT NULL DEFAULT (UUID_V7()),
    view_version_id INT NOT NULL,
    view_id UUID NOT NULL,
    typ ENUM('sql') NOT NULL,
    `sql` TEXT NOT NULL,
    dialect TEXT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, view_representation_id),
    CONSTRAINT view_representation_view_id_view_version_id_fkey FOREIGN KEY (warehouse_id, view_id, view_version_id)
        REFERENCES view_version (warehouse_id, view_id, version_id) ON DELETE CASCADE,
    INDEX view_representation_view_id_version_id_idx (warehouse_id, view_id, view_version_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE view_version_log (
    view_id UUID NOT NULL,
    version_id INT NOT NULL,
    `timestamp` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL,
    warehouse_id UUID NOT NULL,
    PRIMARY KEY (warehouse_id, view_id, version_id, `timestamp`),
    CONSTRAINT view_version_log_view_id_version_id_fkey FOREIGN KEY (warehouse_id, view_id, version_id)
        REFERENCES view_version (warehouse_id, view_id, version_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;
