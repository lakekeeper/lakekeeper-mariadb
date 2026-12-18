CREATE TABLE server (
    single_row BOOLEAN NOT NULL DEFAULT TRUE PRIMARY KEY CHECK (single_row),
    server_id UUID NOT NULL,
    terms_accepted BOOLEAN NOT NULL,
    open_for_bootstrap BOOLEAN NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE project (
    project_id VARCHAR(255) NOT NULL PRIMARY KEY,
    project_name TEXT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    version BIGINT NOT NULL DEFAULT 0
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TRIGGER project_increment_version BEFORE UPDATE ON project FOR EACH ROW
    SET NEW.version = IF(
        NEW.project_id <=> OLD.project_id AND NEW.project_name <=> OLD.project_name,
        OLD.version,
        OLD.version + 1
    );

CREATE TABLE warehouse (
    warehouse_id UUID NOT NULL DEFAULT (UUID_V7()) PRIMARY KEY,
    warehouse_name VARCHAR(255) NOT NULL COLLATE utf8mb4_0900_as_ci,
    storage_profile JSON NOT NULL DEFAULT '{}' CHECK (JSON_VALID(storage_profile)),
    storage_secret_id UUID NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    status ENUM('active', 'inactive') NOT NULL,
    tabular_expiration_seconds BIGINT NULL,
    tabular_delete_mode ENUM('soft', 'hard') NOT NULL,
    project_id VARCHAR(255) NOT NULL,
    protected BOOLEAN NOT NULL DEFAULT FALSE,
    version BIGINT NOT NULL DEFAULT 0,
    allowed_format_versions JSON NOT NULL DEFAULT '[1,2,3]' CHECK (JSON_VALID(allowed_format_versions)),
    default_format_version SMALLINT NULL,
    managed_by ENUM('self-managed', 'instance-admin') NOT NULL DEFAULT 'self-managed',
    CONSTRAINT warehouse_allowed_format_versions_nonempty CHECK (JSON_LENGTH(allowed_format_versions) > 0),
    CONSTRAINT warehouse_check CHECK (
        (tabular_expiration_seconds IS NOT NULL AND tabular_delete_mode = 'soft')
        OR (tabular_expiration_seconds IS NULL AND tabular_delete_mode = 'hard')
    ),
    CONSTRAINT warehouse_default_format_version_in_allowed CHECK (
        default_format_version IS NULL
        OR JSON_CONTAINS(allowed_format_versions, CAST(default_format_version AS CHAR))
    ),
    CONSTRAINT unique_warehouse_name_in_project UNIQUE (project_id, warehouse_name),
    CONSTRAINT warehouse_warehouse_id_project_id_idx UNIQUE (warehouse_id, project_id),
    CONSTRAINT warehouse_project_id_fk FOREIGN KEY (project_id) REFERENCES project (project_id) ON UPDATE CASCADE,
    INDEX warehouse_status_idx (status)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TRIGGER warehouse_increment_version BEFORE UPDATE ON warehouse FOR EACH ROW
    SET NEW.version = IF(
        NEW.warehouse_name <=> OLD.warehouse_name AND NEW.storage_profile <=> OLD.storage_profile
            AND NEW.storage_secret_id <=> OLD.storage_secret_id AND NEW.status <=> OLD.status
            AND NEW.tabular_expiration_seconds <=> OLD.tabular_expiration_seconds
            AND NEW.tabular_delete_mode <=> OLD.tabular_delete_mode
            AND NEW.project_id <=> OLD.project_id AND NEW.protected <=> OLD.protected
            AND NEW.allowed_format_versions <=> OLD.allowed_format_versions
            AND NEW.default_format_version <=> OLD.default_format_version
            AND NEW.managed_by <=> OLD.managed_by,
        OLD.version,
        OLD.version + 1
    );

CREATE TABLE namespace (
    namespace_id UUID NOT NULL DEFAULT (UUID_V7()) PRIMARY KEY,
    warehouse_id UUID NOT NULL,
    namespace_name JSON NOT NULL CHECK (JSON_VALID(namespace_name) AND JSON_TYPE(namespace_name) = 'ARRAY'),
    -- Compact JSON of `namespace_name`, compared case-insensitively: carries uniqueness and
    -- prefix lookups of child namespaces.
    namespace_path VARCHAR(700) COLLATE utf8mb4_0900_as_ci AS (JSON_COMPACT(namespace_name)) STORED,
    namespace_properties JSON NOT NULL CHECK (JSON_VALID(namespace_properties)),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    protected BOOLEAN NOT NULL DEFAULT FALSE,
    version BIGINT NOT NULL DEFAULT 0,
    depth INT AS (JSON_LENGTH(namespace_name)) STORED,
    CONSTRAINT unique_namespace_id_per_warehouse UNIQUE (warehouse_id, namespace_id),
    CONSTRAINT unique_namespace_per_warehouse UNIQUE (warehouse_id, namespace_path),
    CONSTRAINT unique_warehouse_id_namespace_id_namespace_name UNIQUE (warehouse_id, namespace_id, namespace_path),
    CONSTRAINT namespace_warehouse_id_fkey FOREIGN KEY (warehouse_id) REFERENCES warehouse (warehouse_id),
    INDEX namespace_namespace_path_idx (namespace_path),
    INDEX namespace_warehouse_depth_created_at_idx (warehouse_id, depth, created_at, namespace_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TRIGGER namespace_increment_version BEFORE UPDATE ON namespace FOR EACH ROW
    SET NEW.version = IF(
        NEW.warehouse_id <=> OLD.warehouse_id AND NEW.namespace_name <=> OLD.namespace_name
            AND NEW.namespace_properties <=> OLD.namespace_properties
            AND NEW.protected <=> OLD.protected,
        OLD.version,
        OLD.version + 1
    );
