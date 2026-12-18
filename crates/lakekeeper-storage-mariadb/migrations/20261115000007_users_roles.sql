CREATE TABLE users (
    id VARCHAR(255) NOT NULL PRIMARY KEY,
    name TEXT NULL,
    email TEXT NULL,
    user_type ENUM('application', 'human') NOT NULL,
    last_updated_with ENUM('create-endpoint', 'config-call-creation', 'update-endpoint', 'role-provider') NOT NULL,
    deleted_at DATETIME(6) NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    INDEX users_created_at_id_idx (created_at, id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE role (
    id UUID NOT NULL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    -- Lower-cased name: role names are unique per project ignoring case.
    name_lower VARCHAR(255) COLLATE utf8mb4_nopad_bin AS (LOWER(name)) STORED,
    description TEXT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    project_id VARCHAR(255) NOT NULL,
    source_id VARCHAR(255) NOT NULL,
    provider_id VARCHAR(255) NOT NULL DEFAULT 'lakekeeper',
    version BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT unique_role_provider_source_in_project UNIQUE (project_id, provider_id, source_id),
    CONSTRAINT unique_role_name_in_project UNIQUE (project_id, name_lower),
    CONSTRAINT role_project_id_fkey FOREIGN KEY (project_id) REFERENCES project (project_id),
    INDEX role_project_created_id_idx (project_id, created_at, id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TRIGGER role_increment_version BEFORE UPDATE ON role FOR EACH ROW
    SET NEW.version = IF(
        NEW.name <=> OLD.name AND NEW.description <=> OLD.description AND NEW.project_id <=> OLD.project_id
            AND NEW.source_id <=> OLD.source_id AND NEW.provider_id <=> OLD.provider_id,
        OLD.version,
        OLD.version + 1
    );

CREATE TABLE role_membership (
    parent_role_id UUID NOT NULL,
    member_role_id UUID NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (parent_role_id, member_role_id),
    CONSTRAINT role_membership_no_self CHECK (parent_role_id <> member_role_id),
    CONSTRAINT role_membership_member_fkey FOREIGN KEY (member_role_id) REFERENCES role (id) ON DELETE CASCADE,
    CONSTRAINT role_membership_parent_fkey FOREIGN KEY (parent_role_id) REFERENCES role (id) ON DELETE CASCADE,
    INDEX role_membership_member_idx (member_role_id, parent_role_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

-- One row per project whose role memberships were written. Adding members upserts the
-- project's row and holds its lock until commit, so concurrent adds serialize and cannot
-- together close a cycle.
CREATE TABLE role_membership_lock (
    project_id VARCHAR(255) NOT NULL PRIMARY KEY,
    CONSTRAINT role_membership_lock_project_id_fkey FOREIGN KEY (project_id)
        REFERENCES project (project_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE role_members_sync (
    role_id UUID NOT NULL PRIMARY KEY,
    synced_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT role_members_sync_role_fkey FOREIGN KEY (role_id) REFERENCES role (id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE role_assignment (
    role_id UUID NOT NULL,
    user_id VARCHAR(255) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (user_id, role_id),
    CONSTRAINT role_assignment_role_id_fkey FOREIGN KEY (role_id) REFERENCES role (id) ON DELETE CASCADE,
    CONSTRAINT role_assignment_user_id_fkey FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE,
    INDEX role_assignment_role_id_idx (role_id, user_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE role_assignment_sync (
    user_id VARCHAR(255) NOT NULL,
    project_id VARCHAR(255) NOT NULL,
    provider_id VARCHAR(255) NOT NULL,
    synced_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (user_id, project_id, provider_id),
    CONSTRAINT role_assignment_sync_project_fkey FOREIGN KEY (project_id) REFERENCES project (project_id) ON DELETE CASCADE,
    CONSTRAINT role_assignment_sync_user_fkey FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;
