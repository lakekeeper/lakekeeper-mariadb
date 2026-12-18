# Lakekeeper with a MariaDB backend

This repository builds [Lakekeeper](https://github.com/lakekeeper/lakekeeper), the Apache Iceberg REST catalog, with MariaDB as the catalog database. The community maintains it. It is experimental: for production, run Lakekeeper with Postgres.

## How it relates to Lakekeeper

This repository does not fork Lakekeeper. It uses the Lakekeeper crates as git dependencies, all pinned to one release tag in `Cargo.toml`, and adds:

- `crates/lakekeeper-bin`, a server binary with runtime selection of PostgreSQL or MariaDB.
- `crates/lakekeeper-storage-mariadb`, the MariaDB backend. It implements the `CatalogStore` trait of the `lakekeeper` crate, like `lakekeeper-storage-postgres` does for Postgres.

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

## License

Apache License 2.0. See [LICENSE](LICENSE) and [CONTRIBUTING.md](CONTRIBUTING.md).
