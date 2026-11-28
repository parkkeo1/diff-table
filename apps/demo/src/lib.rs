//! The diff-table demo: a simulated options market, the views of a dashboard, and the
//! dashboard itself.
//!
//! The crate has two binaries. `diff-table-demo` runs every role of a cluster in one process,
//! serves the client protocol, and shows the dashboard. `diff-table` runs one role of a
//! cluster in each process, with the subcommands `coordinator`, `worker`, `view-server`, and
//! `dashboard`. Both use the same market and the same views.
//!
//! The binaries show how an application puts diff-table together: it picks its sources, runs
//! the roles, serves the client protocol with axum, and installs its own logs.

pub mod dashboard;
pub mod market;
pub mod views;

use diff_table::Clients;
use diff_table::server::Server;

/// The build that every process of a cluster must share.
pub const BUILD: &str = concat!("diff-table-demo ", env!("CARGO_PKG_VERSION"));

/// Serves the client protocol of the view server of `clients` on `listener`, until the task
/// stops. `address` is the URL where clients reach it.
///
/// # Errors
///
/// Returns an error if the listener fails.
pub async fn serve(
    listener: tokio::net::TcpListener,
    clients: Clients,
    address: String,
) -> std::io::Result<()> {
    axum::serve(listener, Server::new(clients, address).router()).await
}

/// Sends the logs to standard error. `RUST_LOG` sets the level, which is `info` by default.
pub fn logs() {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
}
