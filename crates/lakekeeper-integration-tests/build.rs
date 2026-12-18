//! `LAKEKEEPER_TEST_BACKEND=mariadb` builds the tests against the MariaDB backend
//! (`cfg(lakekeeper_test_mariadb)`); otherwise they run against Postgres.

fn main() {
    println!("cargo::rustc-check-cfg=cfg(lakekeeper_test_mariadb)");
    println!("cargo::rerun-if-env-changed=LAKEKEEPER_TEST_BACKEND");
    if std::env::var("LAKEKEEPER_TEST_BACKEND").as_deref() == Ok("mariadb") {
        println!("cargo::rustc-cfg=lakekeeper_test_mariadb");
    }
}
