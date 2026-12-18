CREATE TABLE task (
    task_id UUID NOT NULL PRIMARY KEY,
    warehouse_id UUID NULL,
    queue_name VARCHAR(255) NOT NULL,
    status ENUM('running', 'scheduled', 'should-stop') NOT NULL,
    picked_up_at DATETIME(6) NULL,
    scheduled_for DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    attempt INT NOT NULL DEFAULT 0,
    parent_task_id UUID NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    task_data JSON NOT NULL CHECK (JSON_VALID(task_data)),
    entity_id UUID NULL,
    last_heartbeat_at DATETIME(6) NULL,
    progress FLOAT NOT NULL DEFAULT 0.0,
    execution_details JSON NULL CHECK (execution_details IS NULL OR JSON_VALID(execution_details)),
    entity_name JSON NULL CHECK (entity_name IS NULL OR JSON_VALID(entity_name)),
    entity_type ENUM(
        'table', 'view', 'project', 'warehouse', 'namespace', 'role', 'user', 'server', 'generic-table'
    ) NOT NULL,
    project_id VARCHAR(255) NOT NULL,
    resource_demand BIGINT NULL,
    CONSTRAINT task_resource_demand_check CHECK (resource_demand IS NULL OR resource_demand >= 0),
    -- `warehouse_id` and `entity_id` with NULL mapped to a fixed value (Postgres: UNIQUE NULLS NOT DISTINCT).
    warehouse_key UUID AS (COALESCE(warehouse_id, '00000000-0000-0000-0000-000000000000')) STORED,
    entity_key UUID AS (COALESCE(entity_id, '00000000-0000-0000-0000-000000000000')) STORED,
    CONSTRAINT task_warehouse_id_check CHECK (
        (entity_type = 'project' AND warehouse_id IS NULL)
        OR (entity_type IN ('warehouse', 'table', 'view', 'generic-table') AND warehouse_id IS NOT NULL)
    ),
    CONSTRAINT task_entity_check CHECK (
        (entity_type IN ('project', 'warehouse') AND entity_name IS NULL)
        OR (entity_type IN ('table', 'view', 'generic-table')
            AND entity_id IS NOT NULL AND entity_name IS NOT NULL)
    ),
    CONSTRAINT task_project_warehouse_id_entity_type_entity_id_queue_name_key
        UNIQUE (project_id, warehouse_key, entity_type, entity_key, queue_name),
    CONSTRAINT task_project_id_fkey FOREIGN KEY (project_id) REFERENCES project (project_id) ON DELETE CASCADE,
    CONSTRAINT task_warehouse_id_fk FOREIGN KEY (warehouse_id) REFERENCES warehouse (warehouse_id),
    INDEX task_entity_id_idx (entity_id),
    INDEX task_parent_task_id_idx (parent_task_id),
    INDEX task_project_warehouse_created_at_id_idx (project_id, warehouse_id, created_at DESC),
    INDEX task_project_warehouse_id_entity_type_entity_id_idx (project_id, warehouse_id, entity_type, entity_id, created_at DESC),
    INDEX task_project_warehouse_queue_created_at_idx (project_id, warehouse_id, queue_name, created_at DESC),
    INDEX task_queue_name_status_idx (queue_name, status, scheduled_for, task_id, resource_demand),
    INDEX task_warehouse_entity_id_queue_idx (warehouse_id, entity_id, queue_name),
    INDEX task_warehouse_queue_created_at_idx (warehouse_id, queue_name, created_at DESC)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE task_log (
    task_id UUID NOT NULL,
    attempt INT NOT NULL,
    warehouse_id UUID NULL,
    queue_name VARCHAR(255) NOT NULL,
    task_data JSON NOT NULL CHECK (JSON_VALID(task_data)),
    status ENUM('failed', 'cancelled', 'success') NOT NULL,
    entity_id UUID NULL,
    started_at DATETIME(6) NULL,
    duration_micros BIGINT NULL,
    message TEXT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    progress FLOAT NOT NULL DEFAULT 0.0,
    execution_details JSON NULL CHECK (execution_details IS NULL OR JSON_VALID(execution_details)),
    attempt_scheduled_for DATETIME(6) NOT NULL,
    last_heartbeat_at DATETIME(6) NULL,
    parent_task_id UUID NULL,
    task_created_at DATETIME(6) NOT NULL,
    entity_name JSON NULL CHECK (entity_name IS NULL OR JSON_VALID(entity_name)),
    entity_type ENUM(
        'table', 'view', 'project', 'warehouse', 'namespace', 'role', 'user', 'server', 'generic-table'
    ) NOT NULL,
    project_id VARCHAR(255) NOT NULL,
    resource_demand BIGINT NULL,
    PRIMARY KEY (task_id, attempt),
    CONSTRAINT task_log_warehouse_id_check CHECK (
        (entity_type = 'project' AND warehouse_id IS NULL)
        OR (entity_type IN ('warehouse', 'table', 'view', 'generic-table') AND warehouse_id IS NOT NULL)
    ),
    CONSTRAINT task_log_entity_check CHECK (
        (entity_type IN ('project', 'warehouse') AND entity_name IS NULL)
        OR (entity_type IN ('table', 'view', 'generic-table')
            AND entity_id IS NOT NULL AND entity_name IS NOT NULL)
    ),
    CONSTRAINT task_log_project_id_fkey FOREIGN KEY (project_id) REFERENCES project (project_id) ON DELETE CASCADE,
    CONSTRAINT task_log_warehouse_id_fkey FOREIGN KEY (warehouse_id) REFERENCES warehouse (warehouse_id) ON DELETE CASCADE,
    INDEX task_log_parent_task_id_idx (parent_task_id),
    INDEX task_log_warehouse_created_at_id_attempt_idx (warehouse_id, task_created_at DESC),
    INDEX task_log_warehouse_id_entity_type_entity_id_idx (warehouse_id, entity_type, entity_id, task_created_at DESC),
    INDEX task_log_warehouse_queue_created_at_idx (warehouse_id, queue_name, task_created_at DESC)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE task_config (
    task_config_id UUID NOT NULL DEFAULT (UUID_V7()) PRIMARY KEY,
    warehouse_id UUID NULL,
    warehouse_key UUID AS (COALESCE(warehouse_id, '00000000-0000-0000-0000-000000000000')) STORED,
    queue_name VARCHAR(255) NOT NULL,
    config JSON NOT NULL CHECK (JSON_VALID(config)),
    max_time_since_last_heartbeat_micros BIGINT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    project_id VARCHAR(255) NOT NULL,
    CONSTRAINT task_config_project_id_warehouse_id_queue_name_key UNIQUE (project_id, warehouse_key, queue_name),
    CONSTRAINT task_config_project_id_fkey FOREIGN KEY (project_id) REFERENCES project (project_id) ON DELETE CASCADE,
    CONSTRAINT task_config_warehouse_id_fkey FOREIGN KEY (warehouse_id) REFERENCES warehouse (warehouse_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

-- UUID v5 of the schedule's scope, identical to Postgres `task_schedule_id()`.
CREATE FUNCTION task_schedule_id(project_id VARCHAR(255), warehouse_id UUID, queue_name VARCHAR(255), schedule_key VARCHAR(512))
RETURNS UUID DETERMINISTIC
RETURN (
    SELECT CAST(CONCAT(
        SUBSTR(h, 1, 8), '-', SUBSTR(h, 9, 4), '-5', SUBSTR(h, 14, 3), '-',
        LOWER(CONV((CONV(SUBSTR(h, 17, 1), 16, 10) & 3) | 8, 10, 16)), SUBSTR(h, 18, 3), '-',
        SUBSTR(h, 21, 12)
    ) AS UUID)
    FROM (SELECT SHA1(CONCAT(
        UNHEX('0b6f5d0e3c1a4f4e9a574f2b8c9d1e60'),
        OCTET_LENGTH(project_id), ':', project_id,
        OCTET_LENGTH(COALESCE(CAST(warehouse_id AS CHAR), '')), ':', COALESCE(CAST(warehouse_id AS CHAR), ''),
        OCTET_LENGTH(queue_name), ':', queue_name,
        OCTET_LENGTH(schedule_key), ':', schedule_key
    )) AS h) AS hashed
);

CREATE TABLE task_schedule (
    project_id VARCHAR(255) NOT NULL,
    warehouse_id UUID NULL,
    queue_name VARCHAR(255) NOT NULL,
    schedule_key VARCHAR(512) NOT NULL,
    schedule_id UUID NOT NULL,
    interval_seconds BIGINT NOT NULL,
    anchor DATETIME(6) NOT NULL,
    payload JSON NOT NULL CHECK (JSON_VALID(payload)),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    next_run_at DATETIME(6) NOT NULL,
    missed_runs BIGINT NOT NULL DEFAULT 0,
    spec_version SMALLINT NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (schedule_id),
    CONSTRAINT task_schedule_interval_check CHECK (interval_seconds >= 60 AND interval_seconds <= 3153600000),
    CONSTRAINT task_schedule_key_check CHECK (CHAR_LENGTH(schedule_key) >= 1),
    CONSTRAINT task_schedule_project_id_fkey FOREIGN KEY (project_id) REFERENCES project (project_id) ON DELETE CASCADE,
    CONSTRAINT task_schedule_warehouse_fk FOREIGN KEY (warehouse_id, project_id)
        REFERENCES warehouse (warehouse_id, project_id) ON DELETE CASCADE,
    INDEX task_schedule_due_idx (enabled, next_run_at),
    INDEX task_schedule_scope_idx (project_id, warehouse_id, queue_name, schedule_key(200)),
    INDEX task_schedule_warehouse_idx (warehouse_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

-- `task_schedule_id_check`: the id of a schedule is derived from its scope. Triggers check it,
-- because a CHECK cannot call a stored function.
CREATE TRIGGER task_schedule_id_check_insert BEFORE INSERT ON task_schedule FOR EACH ROW
BEGIN
    IF NEW.schedule_id <> task_schedule_id(NEW.project_id, NEW.warehouse_id, NEW.queue_name, NEW.schedule_key) THEN
        SIGNAL SQLSTATE '23000'
            SET MESSAGE_TEXT = 'CONSTRAINT `task_schedule_id_check` failed for `task_schedule`', MYSQL_ERRNO = 4025;
    END IF;
END;

CREATE TRIGGER task_schedule_id_check_update BEFORE UPDATE ON task_schedule FOR EACH ROW
BEGIN
    IF NEW.schedule_id <> task_schedule_id(NEW.project_id, NEW.warehouse_id, NEW.queue_name, NEW.schedule_key) THEN
        SIGNAL SQLSTATE '23000'
            SET MESSAGE_TEXT = 'CONSTRAINT `task_schedule_id_check` failed for `task_schedule`', MYSQL_ERRNO = 4025;
    END IF;
END;

-- The id always equals `task_schedule_id()` of the scope (Postgres: CHECK constraint).
CREATE TRIGGER task_schedule_id_insert BEFORE INSERT ON task_schedule FOR EACH ROW
    SET NEW.schedule_id = task_schedule_id(NEW.project_id, NEW.warehouse_id, NEW.queue_name, NEW.schedule_key);

CREATE TRIGGER task_schedule_id_update BEFORE UPDATE ON task_schedule FOR EACH ROW
    SET NEW.schedule_id = task_schedule_id(NEW.project_id, NEW.warehouse_id, NEW.queue_name, NEW.schedule_key);
