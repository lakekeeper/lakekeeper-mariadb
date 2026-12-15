# Lakekeeper with a MariaDB backend

This repository builds [Lakekeeper](https://github.com/lakekeeper/lakekeeper), the Apache Iceberg REST catalog, with MariaDB as the catalog database. The community maintains it. It is experimental: for production, run Lakekeeper with Postgres.

## How it relates to Lakekeeper

This repository does not fork Lakekeeper. It uses the Lakekeeper crates as git dependencies, all pinned to one release tag in `Cargo.toml`, and adds two things:

- `crates/lakekeeper-bin`, a copy of the Lakekeeper server binary that starts Lakekeeper with the MariaDB backend.
- `crates/lakekeeper-storage-mariadb`, the MariaDB backend. It implements the `CatalogStore` trait of the `lakekeeper` crate, like `lakekeeper-storage-postgres` does for Postgres.

If the backend needs a change in Lakekeeper itself, for example to make some code independent of Postgres, open an issue and a pull request in [lakekeeper/lakekeeper](https://github.com/lakekeeper/lakekeeper).

## Following Lakekeeper releases

When Lakekeeper releases a new version, the `Upstream watch` workflow opens an issue here. The issue lists what changed since the pinned tag: new Postgres migrations, which need a matching MariaDB migration, the diff of the server binary, and the commits that changed the store traits or the Postgres backend.

To update, set the tag of all Lakekeeper crates in `Cargo.toml` to the new release and apply those changes.

## Build

Install [rustup](https://rustup.rs/). It picks the toolchain from `rust-toolchain.toml`. Then run `cargo build`.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [CONTRIBUTING.md](CONTRIBUTING.md).
