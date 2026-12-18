#![warn(
    missing_debug_implementations,
    rust_2018_idioms,
    unreachable_pub,
    clippy::pedantic
)]
#![forbid(unsafe_code)]
#![allow(clippy::module_name_repetitions, clippy::similar_names)]

// Use jemalloc as the global allocator to avoid glibc malloc fragmentation
// which causes monotonic growth of container_memory_working_set_bytes.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use clap::{Parser, Subcommand, ValueEnum};
use lakekeeper::{CONFIG, tokio, tracing};
use tracing_subscriber::{EnvFilter, filter::LevelFilter};

use crate::{catalog_backend::CatalogBackend, catalog_backend_router::with_backend};

mod authorizer;
mod catalog_backend;
mod catalog_backend_router;
mod config;
mod events;
mod healthcheck;
mod secrets;
mod serve;
#[cfg(feature = "ui")]
mod ui;
mod wait_for_db;

pub(crate) use config::CONFIG_BIN;
const VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Migrate the database
    Migrate {
        /// Re-run post-migration hooks that are idempotent and safe to retry, even though the
        /// migration gating them has already been applied.
        ///
        /// NOT for routine use — a normal `migrate` already runs every hook it needs, and this
        /// changes nothing on a healthy database. Use it only after a post-migration hook reported
        /// a failure in an earlier run: those hooks are gated on the migration that introduced
        /// them, so once that migration is recorded they never run again on their own. Unlike the
        /// normal path, a hook failure here is fatal and the command exits non-zero.
        #[clap(long, default_value_t = false)]
        force_idempotent_post_migration_hooks: bool,
    },
    /// Wait for the database to be up and migrated
    WaitForDB {
        #[clap(
            default_value = "false",
            short = 'd',
            help = "Test DB connection, requires postgres env values."
        )]
        check_db: bool,
        #[clap(
            default_value = "false",
            short = 'm',
            help = "Check migrations, implies -d."
        )]
        check_migrations: bool,
        #[clap(
            default_value_t = 15,
            long,
            short,
            help = "Number of retries to connect to the database, implies -w."
        )]
        retries: u32,
        #[clap(
            default_value_t = 2,
            long,
            short,
            help = "Delay in seconds between retries to connect to the database."
        )]
        backoff: u64,
    },
    /// Run the server - The database must be migrated before running the server
    Serve {
        /// Skip the start-up check that the database is migrated for this binary and reached
        /// through the configured schema.
        #[clap(short = 'f', long = "force-start", default_value_t = false)]
        force_start: bool,
    },
    /// Check the health endpoint of the server
    Healthcheck {
        #[clap(
            default_value = "false",
            short = 'a',
            help = "Check all services, implies -d and -s."
        )]
        check_all: bool,
        #[clap(
            default_value = "false",
            short = 'd',
            help = "Only test DB connection, requires postgres env values.",
            conflicts_with("check_all")
        )]
        check_db: bool,
        #[clap(
            default_value = "false",
            short = 's',
            help = "Check health endpoint.",
            conflicts_with("check_all")
        )]
        check_server: bool,
    },
    /// Print the version of the server
    Version {},
    #[cfg(feature = "open-api")]
    /// Get the `OpenAPI` specification of the Management API as yaml
    ManagementOpenapi {},
    #[cfg(feature = "open-api")]
    /// Get the `OpenAPI` specification of the Generic Table API as yaml
    GenericTableOpenapi {},
    /// OpenFGA authorizer maintenance operations.
    Openfga {
        #[command(subcommand)]
        command: OpenfgaCommands,
    },
    /// Re-open the catalog so `/management/v1/bootstrap` can be called again.
    ///
    /// Operator-only recovery path used when switching authorizer backends
    /// (for example `AllowAll` → `OpenFGA` on an already-bootstrapped
    /// catalog) or when fixing a misconfigured first bootstrap. Flips the
    /// `open_for_bootstrap` flag in Postgres back to `true`. Does not
    /// touch the server-id, catalog data, or any existing OpenFGA tuples.
    /// After running this, an authenticated principal must call
    /// `/management/v1/bootstrap` to seed the initial admin/operator.
    ReopenBootstrap {
        #[clap(
            long,
            short = 'y',
            default_value_t = false,
            help = "Required confirmation. Without --yes the command refuses to run."
        )]
        yes: bool,
    },
}

#[derive(Subcommand)]
enum OpenfgaCommands {
    /// Reconcile structural OpenFGA hierarchy tuples against the Postgres
    /// catalog. Catalog is the source of truth: missing edges are added,
    /// and (in `add-and-delete-drift` mode) drift is removed.
    ///
    /// Run during a low-traffic window — concurrent API writes can produce
    /// transient inconsistencies that self-heal on the next run.
    Reconcile {
        #[clap(
            long,
            value_enum,
            default_value_t = ReconcileModeArg::AddMissing,
            help = "Reconcile semantics. `add-missing` is purely additive; `add-and-delete-drift` also removes structural tuples the catalog contradicts."
        )]
        mode: ReconcileModeArg,
        #[clap(
            long,
            default_value_t = false,
            help = "Compute and report the diff without writing to OpenFGA."
        )]
        dry_run: bool,
    },
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum ReconcileModeArg {
    /// Add missing hierarchy edges, never delete.
    AddMissing,
    /// Add missing edges and delete drift (structural tuples the catalog contradicts).
    AddAndDeleteDrift,
}

impl From<ReconcileModeArg> for lakekeeper_authz_openfga::ReconcileMode {
    fn from(m: ReconcileModeArg) -> Self {
        match m {
            ReconcileModeArg::AddMissing => Self::AddMissingOnly,
            ReconcileModeArg::AddAndDeleteDrift => Self::AddMissingAndDeleteDrift,
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    lakekeeper::audit::log_format(CONFIG_BIN.debug.extended_logs)
        .with_env_filter(
            EnvFilter::builder()
                .with_default_directive(LevelFilter::INFO.into())
                .from_env_lossy(),
        )
        .init();

    // After the subscriber is installed, so it inspects the filter in force. Writes to
    // standard error: a filter that selects nothing would suppress a logged warning.
    lakekeeper::audit::warn_on_retired_audit_filter();

    match cli.command {
        Some(Commands::WaitForDB {
            check_db,
            check_migrations,
            retries,
            backoff,
        }) => {
            let check_db = check_db || check_migrations;

            with_backend!(wait_for_db::wait_for_db(
                check_migrations,
                retries,
                backoff,
                check_db
            ))?;
        }
        Some(Commands::Migrate {
            force_idempotent_post_migration_hooks,
        }) => {
            print_info();
            with_backend!(migrate(force_idempotent_post_migration_hooks))?;
        }
        Some(Commands::Serve { force_start }) => {
            print_info();
            with_backend!(serve_and_maybe_migrate(force_start))?;
        }
        Some(Commands::Healthcheck {
            check_all,
            check_db,
            check_server,
        }) => {
            let (check_db, check_server) =
                healthcheck::normalize_checks(check_all, check_db, check_server);
            with_backend!(healthcheck::health(check_db, check_server))?;
        }
        Some(Commands::Version {}) => {
            println!("{}", env!("CARGO_PKG_VERSION"));
        }
        Some(Commands::Openfga { command }) => match command {
            OpenfgaCommands::Reconcile { mode, dry_run } => {
                print_info();
                with_backend!(openfga_reconcile(mode.into(), dry_run))?;
            }
        },
        Some(Commands::ReopenBootstrap { yes }) => {
            print_info();
            with_backend!(reopen_bootstrap(yes))?;
        }
        #[cfg(feature = "open-api")]
        Some(Commands::ManagementOpenapi {}) => {
            use lakekeeper::{
                AuthZBackend, api::management::v1::api_doc, service::authz::AllowAllAuthorizer,
            };
            use lakekeeper_authz_openfga::OpenFGAAuthorizer;

            let queue_configs_ref = &lakekeeper::service::tasks::BUILT_IN_API_CONFIGS;
            let queue_configs: Vec<&_> = queue_configs_ref.iter().collect();
            let project_queue_configs_ref =
                &lakekeeper::service::tasks::BUILT_IN_PROJECT_API_CONFIGS;
            let project_queue_configs: Vec<&_> = project_queue_configs_ref.iter().collect();
            let doc = match &CONFIG.authz_backend {
                AuthZBackend::AllowAll => {
                    api_doc::<AllowAllAuthorizer>(&queue_configs, &project_queue_configs, &[])
                }
                AuthZBackend::External(e) if e == "openfga" => {
                    api_doc::<OpenFGAAuthorizer>(&queue_configs, &project_queue_configs, &[])
                }
                AuthZBackend::External(e) => anyhow::bail!("Unsupported authz backend `{e}`"),
            };
            println!("{}", doc.to_yaml()?);
        }
        #[cfg(feature = "open-api")]
        Some(Commands::GenericTableOpenapi {}) => {
            let doc = lakekeeper::api::data::v1::generic_tables::api_doc();
            println!("{}", doc.to_yaml()?);
        }
        None => {
            if CONFIG_BIN.debug.auto_serve {
                print_info();
                with_backend!(serve_and_maybe_migrate(true))?;
            } else {
                // Error out if no subcommand is provided.
                eprintln!("No subcommand provided. Use --help for more information.");
                anyhow::bail!("No subcommand provided");
            }
        }
    }

    Ok(())
}

async fn serve_and_maybe_migrate<B: CatalogBackend>(force_start: bool) -> anyhow::Result<()> {
    // Allocator accounting: tells a genuine leak (`allocated` grows) from
    // allocator retention (`resident` grows while `allocated` is flat) from
    // THP-trapped pages (both look fine but RSS climbs). Here so that
    // `debug.auto_serve` reports too. This call also keeps `lakekeeper-alloc`
    // linked, which is what preserves its exported `malloc_conf` symbol.
    lakekeeper_alloc::log_effective_config();
    tokio::spawn(lakekeeper_alloc::run(std::time::Duration::from_secs(30)));

    if CONFIG_BIN.debug.migrate_before_serve {
        wait_for_db::wait_for_db::<B>(false, 15, 2, true).await?;
        // Never forced here: recovery is a deliberate operator action via `migrate`.
        migrate::<B>(false).await?;
    }
    serve::<B>(force_start).await
}

async fn reopen_bootstrap<B: CatalogBackend>(yes: bool) -> anyhow::Result<()> {
    if !yes {
        anyhow::bail!(
            "reopen-bootstrap re-allows /management/v1/bootstrap to be called. \
             Re-run with --yes to confirm."
        );
    }

    let catalog_state = B::connect_writer().await?;

    let server_id = B::reopen_for_bootstrap(catalog_state)
        .await
        .map_err(|e| anyhow::anyhow!("reopen-bootstrap failed: {e}"))?;
    tracing::info!(
        "Catalog re-opened for bootstrap (server_id={server_id}). \
         Call POST /management/v1/bootstrap to seed admin/operator."
    );
    println!();
    println!("Catalog re-opened for bootstrap.");
    println!("  server_id: {server_id}");
    println!("  next:      POST /management/v1/bootstrap (with an authenticated principal)");

    Ok(())
}

async fn openfga_reconcile<B: CatalogBackend>(
    mode: lakekeeper_authz_openfga::ReconcileMode,
    dry_run: bool,
) -> anyhow::Result<()> {
    if !lakekeeper_authz_openfga::CONFIG.is_openfga_enabled() {
        anyhow::bail!(
            "openfga reconcile requires LAKEKEEPER__AUTHZ_BACKEND=openfga; current backend is {:?}",
            CONFIG.authz_backend
        );
    }

    let catalog_state = B::connect().await?;

    let server_id = B::get_server_info(catalog_state.clone()).await?.server_id();

    let authorizer =
        lakekeeper_authz_openfga::new_authorizer_from_default_config(server_id).await?;

    let lock = B::try_acquire_maintenance_lock(
        &catalog_state,
        lakekeeper_authz_openfga::RECONCILE_LOCK_KEY,
    )
    .await?
    .ok_or_else(|| {
        anyhow::anyhow!(
            "openfga reconcile: another reconcile is already running (advisory lock {:#x} held)",
            lakekeeper_authz_openfga::RECONCILE_LOCK_KEY
        )
    })?;
    let report = lakekeeper_authz_openfga::reconcile_hierarchy_tuples_from_catalog::<B>(
        catalog_state,
        lock,
        authorizer.client(),
        server_id,
        mode,
        dry_run,
    )
    .await?;

    let action = if report.dry_run { "would" } else { "did" };
    println!();
    println!(
        "OpenFGA reconcile report ({})",
        if report.dry_run { "dry run" } else { "applied" }
    );
    println!("  mode: {mode:?}");
    println!(
        "  {action} submit {} tuple(s) in {} request(s)",
        report.tuples_submitted, report.write_requests
    );
    println!(
        "  {action} delete {} tuple(s) in {} request(s)",
        report.tuples_deleted, report.delete_requests
    );
    println!(
        "  ignored (unmanaged relation/type): {}",
        report.tuples_ignored_unmanaged
    );
    println!(
        "  ignored (both endpoints unknown):  {}",
        report.tuples_ignored_orphan
    );
    if !report.per_type.is_empty() {
        println!("  per-type submitted:");
        for (ty, n) in &report.per_type {
            println!("    {ty:<10} {n}");
        }
    }

    Ok(())
}

/// `force_idempotent_hooks` re-runs the gated, idempotent post-migration hooks regardless of what
/// this run applied, and makes their failure fatal. See the
/// `--force-idempotent-post-migration-hooks` help text.
async fn migrate<B: CatalogBackend>(force_idempotent_hooks: bool) -> anyhow::Result<()> {
    tracing::info!("Migrating database...");
    let migrated = B::migrate().await?;
    tracing::info!("Database migration complete.");

    tracing::info!("Migrating authorizer...");
    authorizer::migrate(migrated.server_id).await?;
    tracing::info!("Authorizer migration complete.");
    tracing::info!("Running post-migration hooks...");
    let hook_options = lakekeeper::service::PostMigrationHookOptions {
        repair_namespace_path_casing: force_idempotent_hooks
            || migrated.namespace_path_casing_repair_pending,
        fail_on_idempotent_hook_error: force_idempotent_hooks,
    };
    lakekeeper::service::run_post_migration_hooks::<B>(migrated.state, Vec::new(), hook_options)
        .await?;
    tracing::info!("Post-migration hooks complete.");

    Ok(())
}

async fn serve<B: CatalogBackend>(force_start: bool) -> anyhow::Result<()> {
    if CONFIG.serve_http_api {
        tracing::info!(
            "Starting server on {}:{}...",
            CONFIG.bind_ip,
            CONFIG.listen_port
        );
    } else {
        tracing::info!(
            "Starting headless worker (serve_http_api disabled): running background task-queue \
             workers; only /health is served on {}:{}.",
            CONFIG.bind_ip,
            CONFIG.listen_port
        );
    }
    let bind_addr = std::net::SocketAddr::from((CONFIG.bind_ip, CONFIG.listen_port));
    if !force_start {
        // No retries: `wait-for-db` or the orchestrator waits for a running migration.
        wait_for_db::wait_for_db::<B>(true, 0, 0, true).await?;
    }
    serve::serve_default::<B>(bind_addr).await?;

    Ok(())
}

fn print_info() {
    let console_span = r" _      ___  _   _______ _   _______ ___________ ___________ 
| |    / _ \| | / |  ___| | / |  ___|  ___| ___ |  ___| ___ \
| |   / /_\ | |/ /| |__ | |/ /| |__ | |__ | |_/ | |__ | |_/ /
| |   |  _  |    \|  __||    \|  __||  __||  __/|  __||    / 
| |___| | | | |\  | |___| |\  | |___| |___| |   | |___| |\ \ 
\_____\_| |_\_| \_\____/\_| \_\____/\____/\_|   \____/\_| \_|

 _____ ___________ _____ 
/  __ |  _  | ___ |  ___|
| /  \| | | | |_/ | |__  
| |   | | | |    /|  __|
| \__/\ \_/ | |\ \| |___
 \____/\___/\_| \_\____/

Created with ❤️ by Vakamo
Docs: https://docs.lakekeeper.io
Enterprise Support: https://vakamo.com
";
    let console_span = format!("{console_span}\nLakekeeper Version: {VERSION}\n");
    println!("{console_span}");
    tracing::info!("Lakekeeper Version: {VERSION}");
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::{Cli, Commands};

    fn parse_force_start(args: &[&str]) -> bool {
        match Cli::try_parse_from(args).unwrap().command {
            Some(Commands::Serve { force_start }) => force_start,
            _ => panic!("expected the serve command"),
        }
    }

    #[test]
    fn serve_force_start_defaults_to_false() {
        assert!(!parse_force_start(&["lakekeeper", "serve"]));
        assert!(parse_force_start(&["lakekeeper", "serve", "--force-start"]));
        assert!(parse_force_start(&["lakekeeper", "serve", "-f"]));
    }
}
