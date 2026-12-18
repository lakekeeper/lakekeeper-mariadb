import argparse
import json
import os
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError, TableAlreadyExistsError
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType


STATE = Path("/state/state.json")
BACKENDS = {
    "pg": "http://lakekeeper-pg:8181",
    "mariadb": "http://lakekeeper-mariadb:8181",
}
ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "smoke-access")
SECRET_KEY = os.environ.get("S3_SECRET_KEY", "smoke-local-password")
SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=False),
    NestedField(2, "name", StringType(), required=False),
)
ROWS = [
    {"id": 1, "name": "first", "note": None},
    {"id": 2, "name": "second", "note": None},
    {"id": 3, "name": "third", "note": None},
    {"id": 4, "name": "fourth", "note": "fourth"},
    {"id": 5, "name": "fifth", "note": "fifth"},
]


def equal(actual, expected):
    if actual != expected:
        raise AssertionError(f"Expected {expected!r}, got {actual!r}")


def http(base, path, payload, status, project_id=None):
    headers = {"Content-Type": "application/json"}
    if project_id is not None:
        headers["x-project-id"] = project_id
    request = Request(
        base + path,
        data=json.dumps(payload).encode(),
        headers=headers,
        method="POST",
    )
    try:
        with urlopen(request, timeout=60) as response:
            equal(response.status, status)
            body = response.read()
    except HTTPError as error:
        raise RuntimeError(f"POST {path}: HTTP {error.code}") from None
    return json.loads(body) if body else None


def catalog(backend, saved):
    return RestCatalog(
        backend,
        **{
            "uri": BACKENDS[backend] + "/catalog",
            "warehouse": f"{saved['project_id']}/{saved['warehouse_name']}",
            "header.X-Iceberg-Access-Delegation": "client-managed",
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "s3.endpoint": "http://s3:9000",
            "s3.region": "us-east-1",
            "s3.access-key-id": ACCESS_KEY,
            "s3.secret-access-key": SECRET_KEY,
            "s3.force-virtual-addressing": "false",
        },
    )


def verify(cat, saved, count):
    equal(cat.list_namespaces(), [("smoke",)])
    equal(cat.list_tables("smoke"), [tuple(saved["table"])])
    equal(cat.load_namespace_properties("smoke"), saved["namespace_properties"])
    table = cat.load_table(tuple(saved["table"]))
    equal(str(table.metadata.table_uuid), saved["table_uuid"])
    equal(table.metadata.format_version, 2)
    equal(
        table.schema().fields,
        SCHEMA.fields + (NestedField(3, "note", StringType(), required=False),),
    )
    equal(table.properties, saved["table_properties"])
    equal(table.properties["smoke"], "ok")
    equal(sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["id"]), ROWS[:count])
    try:
        cat.load_table(("smoke", "events"))
    except NoSuchTableError:
        pass
    else:
        raise AssertionError("Renamed source table still exists")
    return table


def create(backend, saved):
    base = BACKENDS[backend]
    http(base, "/management/v1/bootstrap", {"accept-terms-of-use": True}, 204)
    project = http(base, "/management/v1/project", {"project-name": "smoke"}, 201)
    saved.update(project_id=project["project-id"], warehouse_name="smoke")
    warehouse = http(
        base,
        "/management/v1/warehouse",
        {
            "warehouse-name": saved["warehouse_name"],
            "storage-profile": {
                "type": "s3",
                "bucket": "smoke",
                "key-prefix": backend,
                "region": "us-east-1",
                "endpoint": "http://s3:9000",
                "path-style-access": True,
                "flavor": "s3-compat",
                "sts-enabled": False,
                "remote-signing-enabled": False,
            },
            "storage-credential": {
                "type": "s3",
                "credential-type": "access-key",
                "access-key-id": ACCESS_KEY,
                "secret-access-key": SECRET_KEY,
            },
            "delete-profile": {"type": "hard"},
        },
        201,
        saved["project_id"],
    )
    saved["warehouse_id"] = warehouse["warehouse-id"]
    cat = catalog(backend, saved)
    cat.create_namespace("smoke", properties={"smoke": "initial"})
    updated = http(
        base,
        f"/catalog/v1/{saved['warehouse_id']}/namespaces/smoke/properties",
        {"updates": {"smoke": "ok"}, "removals": []},
        200,
    )
    equal(updated, {"updated": ["smoke"], "removed": []})
    saved["namespace_properties"] = cat.load_namespace_properties("smoke")
    equal(saved["namespace_properties"]["smoke"], "ok")
    table = cat.create_table(("smoke", "events"), SCHEMA, properties={"format-version": "2"})
    try:
        cat.create_table(("smoke", "events"), SCHEMA)
    except TableAlreadyExistsError:
        pass
    else:
        raise AssertionError("Duplicate table creation succeeded")
    try:
        cat.load_table(("smoke", "missing"))
    except NoSuchTableError:
        pass
    else:
        raise AssertionError("Missing table load succeeded")
    arrow_schema = pa.schema([pa.field("id", pa.int64()), pa.field("name", pa.string())])
    table.append(
        pa.Table.from_pylist(
            [{"id": 1, "name": "first"}, {"id": 2, "name": "second"}],
            schema=arrow_schema,
        )
    )
    table.append(pa.Table.from_pylist([{"id": 3, "name": "third"}], schema=arrow_schema))
    with table.update_schema() as update:
        update.add_column("note", StringType())
    table.append(pa.Table.from_pylist([ROWS[3]], schema=table.schema().as_arrow()))
    with table.transaction() as transaction:
        transaction.set_properties(smoke="ok")
    saved["table_uuid"] = str(table.metadata.table_uuid)
    saved["table_properties"] = dict(table.properties)
    cat.rename_table(("smoke", "events"), ("smoke", "renamed_events"))
    saved["table"] = ["smoke", "renamed_events"]
    verify(cat, saved, 4)


def run(phase, backend, saved):
    if phase == "create":
        create(backend, saved)
        return
    cat = catalog(backend, saved)
    if phase == "verify":
        verify(cat, saved, 4)
    elif phase == "append":
        table = verify(cat, saved, 4)
        table.append(pa.Table.from_pylist([ROWS[4]], schema=table.schema().as_arrow()))
        verify(catalog(backend, saved), saved, 5)
    elif phase == "cleanup":
        cat.drop_table(tuple(saved["table"]))
        equal(cat.list_tables("smoke"), [])
        try:
            cat.load_table(tuple(saved["table"]))
        except NoSuchTableError:
            pass
        else:
            raise AssertionError("Dropped table still exists")
        cat.drop_namespace("smoke")
        equal(cat.list_namespaces(), [])
        try:
            cat.load_namespace_properties("smoke")
        except NoSuchNamespaceError:
            pass
        else:
            raise AssertionError("Dropped namespace still exists")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("create", "verify", "append", "cleanup"))
    phase = parser.parse_args().phase
    if phase == "create":
        if STATE.exists():
            raise RuntimeError("Create requires a fresh state volume")
        state = {"backends": {name: {} for name in BACKENDS}, "results": []}
    else:
        state = json.loads(STATE.read_text())
    failed = False
    for backend in BACKENDS:
        result = {"backend": backend, "phase": phase, "status": "PASS"}
        try:
            run(phase, backend, state["backends"][backend])
        except Exception as error:
            failed = True
            message = str(error).replace(SECRET_KEY, "<redacted>").replace(ACCESS_KEY, "<redacted>")
            result.update(status="FAIL", error=type(error).__name__, message=message)
        state["results"].append(result)
        temporary = STATE.with_suffix(".json.tmp")
        temporary.write_text(json.dumps(state, indent=2) + "\n")
        temporary.replace(STATE)
        detail = f" ({result['error']}: {result['message']})" if "error" in result else ""
        print(f"{backend} {phase} {result['status']}{detail}", flush=True)
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
