CREATE VIEW active_tabulars AS
SELECT t.tabular_id, t.namespace_id, t.name, t.typ, t.metadata_location, t.fs_protocol,
    t.fs_location, t.warehouse_id, t.tabular_namespace_name AS namespace_name
FROM tabular t
JOIN warehouse w ON t.warehouse_id = w.warehouse_id AND w.status = 'active';

CREATE VIEW active_tables AS
SELECT tabular_id AS table_id, namespace_id, warehouse_id, name, metadata_location, fs_protocol, fs_location
FROM active_tabulars t
WHERE typ = 'table';

CREATE VIEW active_views AS
SELECT tabular_id AS view_id, namespace_id, warehouse_id, name, metadata_location, fs_protocol, fs_location
FROM active_tabulars t
WHERE typ = 'view';
