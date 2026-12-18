CREATE TABLE secret (
    secret_id UUID NOT NULL DEFAULT (UUID_V7()) PRIMARY KEY,
    secret LONGBLOB NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

-- Statistics are kept per hour: `timestamp` is the end of the current hour (UTC).
CREATE TABLE endpoint_statistics (
    endpoint_statistics_id UUID NOT NULL DEFAULT (UUID_V7()) PRIMARY KEY,
    warehouse_id UUID NULL,
    -- `warehouse_id` with NULL mapped to a fixed value (Postgres: UNIQUE NULLS NOT DISTINCT).
    warehouse_key UUID AS (COALESCE(warehouse_id, '00000000-0000-0000-0000-000000000000')) STORED,
    project_id VARCHAR(255) NOT NULL,
    matched_path VARCHAR(400) NOT NULL COLLATE utf8mb4_nopad_bin,
    status_code INT NOT NULL,
    count BIGINT NOT NULL DEFAULT 0,
    `timestamp` DATETIME(6) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT endpoint_statistics_project_id_warehouse_id_matched_path_st_key
        UNIQUE (project_id, warehouse_key, matched_path, status_code, `timestamp`),
    CONSTRAINT endpoint_statistics_project_id_fkey FOREIGN KEY (project_id)
        REFERENCES project (project_id) ON DELETE CASCADE,
    INDEX idx_endpoint_stats_project_status_time (project_id, status_code, `timestamp` DESC),
    INDEX idx_endpoint_stats_project_timestamp (project_id, `timestamp` DESC),
    INDEX idx_endpoint_stats_project_warehouse_time (project_id, warehouse_id, `timestamp` DESC)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE warehouse_statistics (
    warehouse_id UUID NOT NULL PRIMARY KEY,
    number_of_views BIGINT NOT NULL,
    number_of_tables BIGINT NOT NULL,
    `timestamp` DATETIME(6) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT warehouse_statistics_warehouse_id_fkey FOREIGN KEY (warehouse_id)
        REFERENCES warehouse (warehouse_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

CREATE TABLE warehouse_statistics_history (
    number_of_views BIGINT NOT NULL,
    number_of_tables BIGINT NOT NULL,
    warehouse_id UUID NOT NULL,
    `timestamp` DATETIME(6) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (warehouse_id, `timestamp`),
    CONSTRAINT warehouse_statistics_history_warehouse_id_fkey FOREIGN KEY (warehouse_id)
        REFERENCES warehouse (warehouse_id) ON DELETE CASCADE,
    INDEX idx_warehouse_stats_history_time (warehouse_id, `timestamp` DESC)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_nopad_bin;

-- The unit of the statistics buckets: `second`, `minute`, `hour` or `day`.
CREATE FUNCTION get_stats_interval_unit() RETURNS VARCHAR(16) DETERMINISTIC
RETURN 'hour';

-- The bucket a moment counts in, named by its end: `t` truncated to the unit, plus one unit.
CREATE FUNCTION get_stats_bucket(t DATETIME(6)) RETURNS DATETIME(6) NOT DETERMINISTIC
RETURN CASE get_stats_interval_unit()
    WHEN 'second' THEN DATE_FORMAT(t, '%Y-%m-%d %H:%i:%s') + INTERVAL 1 SECOND
    WHEN 'minute' THEN DATE_FORMAT(t, '%Y-%m-%d %H:%i:00') + INTERVAL 1 MINUTE
    WHEN 'day' THEN DATE(t) + INTERVAL 1 DAY
    ELSE DATE_FORMAT(t, '%Y-%m-%d %H:00:00') + INTERVAL 1 HOUR
END;

-- Adds the deltas to the warehouse's counts for the current bucket; when the bucket has rolled
-- over, first keeps the previous bucket's counts in the history.
CREATE PROCEDURE lakekeeper_update_counts(wh UUID, delta_views BIGINT, delta_tables BIGINT)
BEGIN
    DECLARE current_bucket DATETIME(6) DEFAULT get_stats_bucket(UTC_TIMESTAMP(6));
    DECLARE old_ts DATETIME(6);
    DECLARE old_views BIGINT;
    DECLARE old_tables BIGINT;

    SELECT `timestamp`, number_of_views, number_of_tables INTO old_ts, old_views, old_tables
    FROM warehouse_statistics WHERE warehouse_id = wh FOR UPDATE;

    UPDATE warehouse_statistics
    SET number_of_views = GREATEST(number_of_views + delta_views, 0),
        number_of_tables = GREATEST(number_of_tables + delta_tables, 0),
        `timestamp` = current_bucket
    WHERE warehouse_id = wh;

    IF old_ts < current_bucket THEN
        INSERT INTO warehouse_statistics_history
            (number_of_views, number_of_tables, warehouse_id, `timestamp`)
        VALUES (old_views, old_tables, wh, old_ts)
        ON DUPLICATE KEY UPDATE warehouse_id = warehouse_statistics_history.warehouse_id;
    END IF;
END;

CREATE TRIGGER tabular_count_insert AFTER INSERT ON tabular FOR EACH ROW
    CALL lakekeeper_update_counts(
        NEW.warehouse_id, IF(NEW.typ = 'view', 1, 0), IF(NEW.typ = 'table', 1, 0)
    );

CREATE TRIGGER tabular_count_delete AFTER DELETE ON tabular FOR EACH ROW
    CALL lakekeeper_update_counts(
        OLD.warehouse_id, IF(OLD.typ = 'view', -1, 0), IF(OLD.typ = 'table', -1, 0)
    );

-- MariaDB does not fire triggers for rows a foreign key cascade deletes, so the tabulars a
-- namespace delete cascades to are counted here.
CREATE TRIGGER namespace_count_delete BEFORE DELETE ON namespace FOR EACH ROW
    CALL lakekeeper_update_counts(
        OLD.warehouse_id,
        -(SELECT COUNT(*) FROM tabular WHERE namespace_id = OLD.namespace_id AND typ = 'view'),
        -(SELECT COUNT(*) FROM tabular WHERE namespace_id = OLD.namespace_id AND typ = 'table')
    );
