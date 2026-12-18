CREATE TABLE tag_definition (
    tag_definition_id UUID NOT NULL DEFAULT (UUID_V7()) PRIMARY KEY,
    project_id VARCHAR(255) NOT NULL,
    name VARCHAR(255) NOT NULL,
    -- Lower-cased name: tag names are unique per project ignoring case.
    name_lower VARCHAR(255) COLLATE utf8mb4_nopad_bin AS (LOWER(name)) STORED,
    description TEXT NULL,
    scope JSON NOT NULL CHECK (JSON_VALID(scope) AND JSON_TYPE(scope) = 'ARRAY'),
    value_kind ENUM('marker', 'free_text', 'enumerated') NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT tag_definition_scope_not_empty CHECK (JSON_LENGTH(scope) > 0),
    CONSTRAINT tag_definition_name_idx UNIQUE (project_id, name_lower),
    CONSTRAINT tag_definition_project_id_fkey FOREIGN KEY (project_id) REFERENCES project (project_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE tag_allowed_value (
    tag_definition_id UUID NOT NULL,
    value VARCHAR(512) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (tag_definition_id, value),
    CONSTRAINT tag_allowed_value_definition_fkey FOREIGN KEY (tag_definition_id)
        REFERENCES tag_definition (tag_definition_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE tag (
    tag_id UUID NOT NULL DEFAULT (UUID_V7()) PRIMARY KEY,
    tag_definition_id UUID NOT NULL,
    warehouse_id UUID NOT NULL,
    namespace_id UUID NULL,
    tabular_id UUID NULL,
    field_id INT NULL,
    value TEXT NULL,
    source ENUM('manual') NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    -- Nullable target columns with NULL mapped to a fixed value (Postgres: UNIQUE NULLS NOT DISTINCT).
    namespace_key UUID AS (COALESCE(namespace_id, '00000000-0000-0000-0000-000000000000')) STORED,
    tabular_key UUID AS (COALESCE(tabular_id, '00000000-0000-0000-0000-000000000000')) STORED,
    field_key BIGINT AS (COALESCE(field_id, -1)) STORED,
    CONSTRAINT tag_field_requires_tabular CHECK (field_id IS NULL OR tabular_id IS NOT NULL),
    CONSTRAINT tag_single_target CHECK ((namespace_id IS NOT NULL) + (tabular_id IS NOT NULL) <= 1),
    CONSTRAINT tag_unique_target_definition_source
        UNIQUE (warehouse_id, namespace_key, tabular_key, field_key, tag_definition_id, source),
    CONSTRAINT tag_definition_id_fkey FOREIGN KEY (tag_definition_id)
        REFERENCES tag_definition (tag_definition_id) ON DELETE RESTRICT,
    CONSTRAINT tag_field_fkey FOREIGN KEY (warehouse_id, tabular_id, field_id)
        REFERENCES tabular_field (warehouse_id, tabular_id, field_id) ON DELETE CASCADE,
    CONSTRAINT tag_namespace_fkey FOREIGN KEY (warehouse_id, namespace_id)
        REFERENCES namespace (warehouse_id, namespace_id) ON DELETE CASCADE,
    CONSTRAINT tag_tabular_fkey FOREIGN KEY (warehouse_id, tabular_id)
        REFERENCES tabular (warehouse_id, tabular_id) ON DELETE CASCADE,
    CONSTRAINT tag_warehouse_id_fkey FOREIGN KEY (warehouse_id)
        REFERENCES warehouse (warehouse_id) ON DELETE CASCADE,
    INDEX tag_definition_idx (tag_definition_id, value(255)),
    INDEX tag_reverse_lookup_idx (tag_definition_id, created_at, tag_id),
    INDEX tag_tabular_idx (warehouse_id, tabular_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

-- Key of `grant_unique`: each value is prefixed with 'v' and NULL is 'n', so NULL never equals a value.
CREATE FUNCTION lakekeeper_grant_key(
    principal_type VARCHAR(16), user_id VARCHAR(255), role_id UUID, resource_type VARCHAR(16),
    privilege VARCHAR(256), project_id VARCHAR(255), warehouse_id UUID, namespace_id UUID,
    tabular_id UUID, tag_definition_id UUID
)
RETURNS BINARY(32) DETERMINISTIC
RETURN UNHEX(SHA2(CONCAT_WS(CHAR(31),
    principal_type,
    IFNULL(CONCAT('v', user_id), 'n'),
    IFNULL(CONCAT('v', role_id), 'n'),
    resource_type,
    CONCAT('v', privilege),
    IFNULL(CONCAT('v', project_id), 'n'),
    IFNULL(CONCAT('v', warehouse_id), 'n'),
    IFNULL(CONCAT('v', namespace_id), 'n'),
    IFNULL(CONCAT('v', tabular_id), 'n'),
    IFNULL(CONCAT('v', tag_definition_id), 'n')
), 256));

-- `grant_resource_target`: each resource type sets exactly its own target columns. A trigger
-- checks it, because a CHECK cannot use columns that a cascading foreign key writes. A missing
-- namespace or tabular is signalled as error 1452, a foreign key violation, as the missing row of a
-- foreign key would be.
CREATE FUNCTION lakekeeper_grant_target_ok(
    resource_type VARCHAR(16), project_id VARCHAR(255), warehouse_id UUID, namespace_id UUID,
    tabular_id UUID, tag_definition_id UUID
)
RETURNS BOOLEAN DETERMINISTIC
RETURN (resource_type = 'server'
        AND (project_id IS NOT NULL) + (warehouse_id IS NOT NULL) + (namespace_id IS NOT NULL)
            + (tabular_id IS NOT NULL) + (tag_definition_id IS NOT NULL) = 0)
    OR (resource_type = 'project' AND project_id IS NOT NULL
        AND (warehouse_id IS NOT NULL) + (namespace_id IS NOT NULL) + (tabular_id IS NOT NULL)
            + (tag_definition_id IS NOT NULL) = 0)
    OR (resource_type = 'warehouse' AND warehouse_id IS NOT NULL
        AND (project_id IS NOT NULL) + (namespace_id IS NOT NULL) + (tabular_id IS NOT NULL)
            + (tag_definition_id IS NOT NULL) = 0)
    OR (resource_type = 'namespace' AND warehouse_id IS NOT NULL AND namespace_id IS NOT NULL
        AND (project_id IS NOT NULL) + (tabular_id IS NOT NULL) + (tag_definition_id IS NOT NULL) = 0)
    OR (resource_type = 'tabular' AND warehouse_id IS NOT NULL AND tabular_id IS NOT NULL
        AND (project_id IS NOT NULL) + (namespace_id IS NOT NULL) + (tag_definition_id IS NOT NULL) = 0)
    OR (resource_type = 'tag' AND tag_definition_id IS NOT NULL
        AND (project_id IS NOT NULL) + (warehouse_id IS NOT NULL) + (namespace_id IS NOT NULL)
            + (tabular_id IS NOT NULL) = 0);

-- One row per grant resource lock key (see `grant::lock_resources`). Applying a grant diff
-- upserts the keys of its resources and holds their row locks until it commits, so diffs on
-- the same resource serialize.
CREATE TABLE grant_apply_lock (
    lock_key BIGINT NOT NULL PRIMARY KEY
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE grant_assignment (
    grant_id UUID NOT NULL DEFAULT (UUID_V7()) PRIMARY KEY,
    principal_type ENUM('user', 'role') NOT NULL,
    user_id VARCHAR(255) NULL,
    role_id UUID NULL,
    privilege VARCHAR(256) NOT NULL,
    resource_type ENUM('server', 'project', 'warehouse', 'namespace', 'tabular', 'tag') NOT NULL,
    project_id VARCHAR(255) NULL,
    warehouse_id UUID NULL,
    namespace_id UUID NULL,
    tabular_id UUID NULL,
    tag_definition_id UUID NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    -- Compact JSON path of the target namespace, set on insert and kept current by the
    -- foreign keys. Nullable and unchecked for the same reason as `tabular_namespace_name`.
    namespace_name VARCHAR(700) NULL COLLATE utf8mb4_0900_as_ci,
    -- SHA-256 of the columns of `grant_unique`, NULL kept apart from every value, set by
    -- the triggers (Postgres: UNIQUE NULLS NOT DISTINCT; generated columns cannot use
    -- columns that a cascading foreign key writes).
    grant_key BINARY(32) NOT NULL DEFAULT '',
    CONSTRAINT grant_principal_shape CHECK (
        (principal_type = 'user' AND user_id IS NOT NULL AND role_id IS NULL)
        OR (principal_type = 'role' AND role_id IS NOT NULL AND user_id IS NULL)
    ),
    CONSTRAINT grant_privilege_length CHECK (CHAR_LENGTH(privilege) >= 1),
    CONSTRAINT grant_server_principal_is_user CHECK (resource_type <> 'server' OR principal_type = 'user'),
    CONSTRAINT grant_unique UNIQUE (grant_key),
    CONSTRAINT grant_namespace_fkey FOREIGN KEY (warehouse_id, namespace_id)
        REFERENCES namespace (warehouse_id, namespace_id) ON DELETE CASCADE,
    CONSTRAINT grant_namespace_path_fkey FOREIGN KEY (warehouse_id, namespace_id, namespace_name)
        REFERENCES namespace (warehouse_id, namespace_id, namespace_path) ON UPDATE CASCADE ON DELETE CASCADE,
    CONSTRAINT grant_project_fkey FOREIGN KEY (project_id) REFERENCES project (project_id) ON DELETE CASCADE,
    CONSTRAINT grant_role_fkey FOREIGN KEY (role_id) REFERENCES role (id) ON DELETE CASCADE,
    CONSTRAINT grant_tabular_fkey FOREIGN KEY (warehouse_id, tabular_id)
        REFERENCES tabular (warehouse_id, tabular_id) ON DELETE CASCADE,
    CONSTRAINT grant_tabular_path_fkey FOREIGN KEY (warehouse_id, tabular_id, namespace_name)
        REFERENCES tabular (warehouse_id, tabular_id, tabular_namespace_name) ON UPDATE CASCADE ON DELETE CASCADE,
    CONSTRAINT grant_tag_fkey FOREIGN KEY (tag_definition_id)
        REFERENCES tag_definition (tag_definition_id) ON DELETE CASCADE,
    CONSTRAINT grant_user_fkey FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE,
    CONSTRAINT grant_warehouse_fkey FOREIGN KEY (warehouse_id) REFERENCES warehouse (warehouse_id) ON DELETE CASCADE,
    INDEX grant_namespace_idx (warehouse_id, namespace_id, resource_type, created_at, grant_id),
    INDEX grant_project_idx (project_id, resource_type, created_at, grant_id),
    INDEX grant_role_idx (role_id, created_at, grant_id),
    INDEX grant_role_path_idx (role_id, warehouse_id, namespace_name),
    INDEX grant_server_idx (resource_type, created_at, grant_id),
    INDEX grant_tabular_idx (warehouse_id, tabular_id, resource_type, created_at, grant_id),
    INDEX grant_tag_idx (tag_definition_id, resource_type, created_at, grant_id),
    INDEX grant_user_idx (user_id, created_at, grant_id),
    INDEX grant_user_path_idx (user_id, warehouse_id, namespace_name(400)),
    INDEX grant_warehouse_level_idx (warehouse_id, resource_type, created_at, grant_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

-- Copies the target's namespace path into the grant (namespace and tabular grants only),
-- refuses a grant whose namespace or tabular does not exist, checks `grant_resource_target` and
-- sets `grant_key`.
CREATE TRIGGER grant_copy_namespace_path BEFORE INSERT ON grant_assignment FOR EACH ROW
BEGIN
    DECLARE path VARCHAR(700) DEFAULT NULL;
    IF NOT lakekeeper_grant_target_ok(
        NEW.resource_type, NEW.project_id, NEW.warehouse_id, NEW.namespace_id, NEW.tabular_id,
        NEW.tag_definition_id
    ) THEN
        SIGNAL SQLSTATE '23000'
            SET MESSAGE_TEXT = 'CONSTRAINT `grant_resource_target` failed for `grant_assignment`', MYSQL_ERRNO = 4025;
    END IF;
    IF NEW.resource_type = 'namespace' AND NEW.warehouse_id IS NOT NULL AND NEW.namespace_id IS NOT NULL THEN
        SELECT n.namespace_path INTO path FROM namespace n
        WHERE n.warehouse_id = NEW.warehouse_id AND n.namespace_id = NEW.namespace_id
        LOCK IN SHARE MODE;
        IF path IS NULL THEN
            SIGNAL SQLSTATE '23000'
                SET MESSAGE_TEXT = 'the namespace or tabular of the grant does not exist', MYSQL_ERRNO = 1452;
        END IF;
    ELSEIF NEW.resource_type = 'tabular' AND NEW.warehouse_id IS NOT NULL AND NEW.tabular_id IS NOT NULL THEN
        SELECT t.tabular_namespace_name INTO path FROM tabular t
        WHERE t.warehouse_id = NEW.warehouse_id AND t.tabular_id = NEW.tabular_id
        LOCK IN SHARE MODE;
        IF path IS NULL THEN
            SIGNAL SQLSTATE '23000'
                SET MESSAGE_TEXT = 'the namespace or tabular of the grant does not exist', MYSQL_ERRNO = 1452;
        END IF;
    END IF;
    SET NEW.namespace_name = path;
    SET NEW.grant_key = lakekeeper_grant_key(
        NEW.principal_type, NEW.user_id, NEW.role_id, NEW.resource_type, NEW.privilege,
        NEW.project_id, NEW.warehouse_id, NEW.namespace_id, NEW.tabular_id, NEW.tag_definition_id
    );
END;

CREATE TRIGGER grant_check_update BEFORE UPDATE ON grant_assignment FOR EACH ROW
BEGIN
    IF NOT lakekeeper_grant_target_ok(
        NEW.resource_type, NEW.project_id, NEW.warehouse_id, NEW.namespace_id, NEW.tabular_id,
        NEW.tag_definition_id
    ) THEN
        SIGNAL SQLSTATE '23000'
            SET MESSAGE_TEXT = 'CONSTRAINT `grant_resource_target` failed for `grant_assignment`', MYSQL_ERRNO = 4025;
    END IF;
    SET NEW.grant_key = lakekeeper_grant_key(
        NEW.principal_type, NEW.user_id, NEW.role_id, NEW.resource_type, NEW.privilege,
        NEW.project_id, NEW.warehouse_id, NEW.namespace_id, NEW.tabular_id, NEW.tag_definition_id
    );
END;
