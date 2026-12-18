# Lakekeeper with a MariaDB backend

This repository builds [Lakekeeper](https://github.com/lakekeeper/lakekeeper), the Apache Iceberg REST catalog, with MariaDB as the catalog database. The community maintains it. It is experimental: for production, run Lakekeeper with Postgres.

## How it relates to Lakekeeper

This repository does not fork Lakekeeper. It uses the Lakekeeper crates as git dependencies, all pinned to one release tag in `Cargo.toml`, and adds:

- `crates/lakekeeper-bin`, a server binary with runtime selection of PostgreSQL or MariaDB.
- `crates/lakekeeper-storage-mariadb`, the MariaDB backend. It implements the `CatalogStore` trait of the `lakekeeper` crate, like `lakekeeper-storage-postgres` does for Postgres.
- `crates/lakekeeper-integration-tests`, shared backend tests run separately against PostgreSQL and MariaDB.

If the backend needs a change in Lakekeeper itself, for example to make some code independent of Postgres, open an issue and a pull request in [lakekeeper/lakekeeper](https://github.com/lakekeeper/lakekeeper).

## Following Lakekeeper releases

When Lakekeeper releases a new version, the `Upstream watch` workflow opens an issue here. The issue lists what changed since the pinned tag: new Postgres migrations, which need a matching MariaDB migration, the diff of the server binary, and the commits that changed the store traits or the Postgres backend.

To update, set the tag of all Lakekeeper crates in `Cargo.toml` to the new release and apply those changes.

## Build

Install [rustup](https://rustup.rs/). It picks the toolchain from `rust-toolchain.toml`.

```bash
cargo build --locked -p lakekeeper-bin --features storage-mariadb
```

## Run on MariaDB

Use MariaDB 13.0 or newer with InnoDB. MySQL is not supported. Select the backend explicitly; PostgreSQL remains the default.

```bash
export LAKEKEEPER__CATALOG_BACKEND=mariadb
export LAKEKEEPER__MARIADB_DATABASE_URL_WRITE='mysql://lakekeeper:password@localhost:3306/lakekeeper'
export LAKEKEEPER__MARIADB_ENCRYPTION_KEY='<set-a-long-random-key>'
cargo run --locked -p lakekeeper-bin --features storage-mariadb -- migrate
cargo run --locked -p lakekeeper-bin --features storage-mariadb -- serve
```

An optional `LAKEKEEPER__MARIADB_DATABASE_URL_READ` selects a read replica; if unset, reads use the writer. Catalog-backed secrets use the selected database, including when `LAKEKEEPER__SECRET_BACKEND=postgres` is set. Keep the encryption key unchanged across restarts. Changing the catalog backend does not transfer data between databases.

## Tests

The backend and store tests were ported from staging revision `56499966` and adapted to the upstream `v0.15.3` API. Pure schema normalization, pagination, and metadata-assembly helpers are maintained locally because their upstream PostgreSQL equivalents are private.

Each database test creates its own database. Use a dedicated test server and an account with database-creation privileges.

```bash
DATABASE_URL='postgres://postgres:postgres@localhost:5432/postgres' \
  LAKEKEEPER_TEST_BACKEND=postgres \
  cargo test --locked -p lakekeeper-integration-tests -- --test-threads=2

DATABASE_URL='mysql://root:password@localhost:3306/lakekeeper' \
  LAKEKEEPER_TEST_BACKEND=mariadb \
  cargo test --locked -p lakekeeper-integration-tests -- --test-threads=2
```

Run the Docker smoke against both backends, including application/database restart persistence:

```bash
bash tests/smoke/run.sh
```

The smoke builds one candidate image for both backends, publishes no host ports, and preserves containers and volumes. It prints the project name and stop command.

### Port scope

The local suite covers storage operations and MariaDB-specific migration, pool, transaction, locking, secrets, idempotency, and query-plan checks. Grant-path fixtures read MariaDB's copied path and resolve PostgreSQL paths through namespace/tabular relationships, retaining strict rename, move, and delete assertions on both backends. The suite is not a copy of the complete upstream HTTP, authorization, audit, or engine-integration suites. Those remain with the pinned upstream release.

Staging-only response labels (`server_load_labels.rs`) and the additional `list_containers_with_grants_below` grant-store API are outside the upstream `v0.15.3` contract and are not part of this port's shared test suite. The latter excludes exactly two selected grant tests: `containers_with_grants_below_count_live_grants_strictly_below` in `grant_store_ops.rs` and `a_child_stored_in_other_letter_case_counts_below_its_parent` in `grant_path_ops.rs`; the other grant tests are retained. The MariaDB implementation retains its local grant query without adding a method to the upstream trait. The Lakekeeper core crate and API-response implementations remain external Git dependencies.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [CONTRIBUTING.md](CONTRIBUTING.md).
