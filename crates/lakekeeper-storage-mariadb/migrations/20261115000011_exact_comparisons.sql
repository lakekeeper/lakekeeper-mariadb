-- A warehouse name is compared ignoring case, so the version trigger saw a rename that only
-- changes the case as no change and left the version alone, while the stored name differs.
DROP TRIGGER warehouse_increment_version;

CREATE TRIGGER warehouse_increment_version BEFORE UPDATE ON warehouse FOR EACH ROW
    SET NEW.version = IF(
        CAST(NEW.warehouse_name AS BINARY) <=> CAST(OLD.warehouse_name AS BINARY)
            AND NEW.storage_profile <=> OLD.storage_profile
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

-- The API accepts tag names of up to 256 characters.
ALTER TABLE tag_definition
    MODIFY name VARCHAR(256) NOT NULL,
    MODIFY name_lower VARCHAR(256) COLLATE utf8mb4_nopad_bin AS (LOWER(name)) STORED;

-- Tag values are exact strings: utf8mb4_bin pads with spaces when comparing, so 'public' and
-- 'public ' were one value. The NO PAD collation keeps trailing spaces significant.
ALTER TABLE tag_allowed_value
    MODIFY value VARCHAR(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_nopad_bin NOT NULL;

ALTER TABLE tag
    MODIFY value TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_nopad_bin NULL;
