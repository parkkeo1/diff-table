//! `diff-table`: one role of a cluster on the simulated options market, in each process.
//!
//! Start one coordinator, then each worker group, then any number of view servers. For
//! example, a cluster of two worker groups on one machine:
//!
//! ```text
//! diff-table coordinator --groups 2
//! diff-table worker --group 0 --rows 127.0.0.1:7100 --timely 127.0.0.1:7200
//! diff-table worker --group 1 --rows 127.0.0.1:7101 --timely 127.0.0.1:7201
//! diff-table view-server --listen 127.0.0.1:8080
//! diff-table dashboard --url http://127.0.0.1:8080
//! ```

use std::net::{SocketAddr, TcpListener};
use std::time::Duration;

use anyhow::Context;
use clap::{Parser, Subcommand};
use diff_table::coordinator::CoordinatorConfig;
use diff_table::link::{GroupId, OutboxConfig};
use diff_table::net::{
    CoordinatorServer, ViewServer, ViewServerConfig, WorkerGroup, WorkerGroupConfig,
};
use diff_table_demo::market::{self, MarketConfig};
use diff_table_demo::{BUILD, dashboard, logs, serve};

/// Runs one role of a diff-table cluster on a simulated options market.
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    #[command(subcommand)]
    role: Role,
}

#[derive(Debug, Subcommand)]
enum Role {
    /// Runs the coordinator of the cluster.
    Coordinator {
        /// The address for the links of worker groups and view servers.
        #[arg(long, default_value = "127.0.0.1:7000")]
        listen: SocketAddr,
        /// The number of worker groups.
        #[arg(long, default_value_t = 1)]
        groups: usize,
        /// The time between two ticks, in milliseconds.
        #[arg(long, default_value_t = 100)]
        tick_ms: u64,
    },
    /// Runs a worker group.
    Worker {
        /// The ID of the worker group, from 0.
        #[arg(long)]
        group: u32,
        /// The number of timely workers. Every worker group has the same number.
        #[arg(long, default_value_t = 4)]
        workers: usize,
        /// The address of the coordinator.
        #[arg(long, default_value = "127.0.0.1:7000")]
        coordinator: String,
        /// The address for the row links of view servers.
        #[arg(long, default_value = "127.0.0.1:7100")]
        rows: SocketAddr,
        /// The address where view servers reach `--rows`, if it is not the same.
        #[arg(long)]
        row_address: Option<String>,
        /// The address for the timely connections of the other worker groups.
        #[arg(long, default_value = "127.0.0.1:7200")]
        timely: SocketAddr,
        /// The address where the other worker groups reach `--timely`, if it is not the same.
        #[arg(long)]
        timely_address: Option<String>,
        /// New orders each second, in the whole cluster.
        #[arg(long, default_value_t = 2000.0)]
        rate: f64,
    },
    /// Runs a view server, which serves the client protocol.
    ViewServer {
        /// The address of the coordinator.
        #[arg(long, default_value = "127.0.0.1:7000")]
        coordinator: String,
        /// The address of the client protocol.
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
        /// The URL where clients reach `--listen`, if it is not the same.
        #[arg(long)]
        url: Option<String>,
        /// The name of the view server in the logs of the coordinator.
        #[arg(long, default_value = "view-server")]
        name: String,
    },
    /// Shows the dashboard of a view server.
    Dashboard {
        /// The URL of the view server.
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        url: String,
    },
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("start the runtime")?;
    runtime.block_on(run(args.role))
}

/// Binds `address` and returns the listener with the address where others reach it.
fn bind(address: SocketAddr, advertised: Option<String>) -> anyhow::Result<(TcpListener, String)> {
    let listener = TcpListener::bind(address).with_context(|| format!("bind {address}"))?;
    let advertised = match advertised {
        Some(a) => a,
        None => listener.local_addr()?.to_string(),
    };
    Ok((listener, advertised))
}

async fn run(role: Role) -> anyhow::Result<()> {
    match role {
        Role::Coordinator {
            listen,
            groups,
            tick_ms,
        } => {
            logs();
            let (listener, _) = bind(listen, None)?;
            let config = CoordinatorConfig {
                groups,
                tick: Duration::from_millis(tick_ms),
                base: market::base(MarketConfig::default()).schemas(),
            };
            let coordinator = CoordinatorServer::start(listener, config, BUILD)
                .context("start the coordinator")?;
            tracing::info!(address = %coordinator.local_addr(), groups, "the coordinator runs");
            tokio::signal::ctrl_c().await?;
            // The process ends, and the other roles see their links close.
            Ok(())
        }
        Role::Worker {
            group,
            workers,
            coordinator,
            rows,
            row_address,
            timely,
            timely_address,
            rate,
        } => {
            logs();
            anyhow::ensure!(
                rate.is_finite() && rate > 0.0,
                "the rate must be a positive number"
            );
            let (rows, row_address) = bind(rows, row_address)?;
            let (timely, timely_address) = bind(timely, timely_address)?;
            let config = WorkerGroupConfig {
                group: GroupId::new(group),
                workers,
                coordinator,
                rows,
                row_address,
                timely,
                timely_address,
                build: BUILD.into(),
                outbox: OutboxConfig::default(),
            };
            let base = market::base(MarketConfig {
                rate,
                ..MarketConfig::default()
            });
            let worker = WorkerGroup::start(config, base).context("start the worker group")?;
            tracing::info!(group, workers, "the worker group runs");
            let stopper = worker.stopper();
            let (done, mut stopped) = tokio::sync::oneshot::channel();
            std::thread::spawn(move || done.send(worker.wait()));
            tokio::select! {
                result = &mut stopped => {
                    result?.context("the worker group stopped")?;
                }
                signal = tokio::signal::ctrl_c() => {
                    signal?;
                    stopper.stop();
                    stopped.await?.context("the worker group stopped")?;
                }
            }
            Ok(())
        }
        Role::ViewServer {
            coordinator,
            listen,
            url,
            name,
        } => {
            logs();
            let view = ViewServer::start(ViewServerConfig {
                name,
                coordinator,
                build: BUILD.into(),
            })
            .context("start the view server")?;
            let listener = tokio::net::TcpListener::bind(listen)
                .await
                .with_context(|| format!("bind {listen}"))?;
            let url = url.unwrap_or_else(|| format!("http://{listen}"));
            tracing::info!(%url, "the view server serves clients");
            tokio::select! {
                served = serve(listener, view.clients().clone(), url) => served?,
                signal = tokio::signal::ctrl_c() => signal?,
            }
            view.stop();
            Ok(())
        }
        Role::Dashboard { url } => dashboard::run(&url).await,
    }
}
