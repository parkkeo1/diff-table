//! `diff-table-demo`: every role of a cluster in one process, on the simulated options market,
//! with the terminal dashboard.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use diff_table::{LocalCluster, LocalConfig};
use diff_table_demo::market::{self, MarketConfig};

/// Runs a cluster on a simulated options market in one process, and shows a dashboard of it.
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// The address of the client protocol.
    #[arg(long, default_value = "127.0.0.1:8080")]
    listen: SocketAddr,
    /// The number of timely workers.
    #[arg(long, default_value_t = 4)]
    workers: usize,
    /// New orders each second.
    #[arg(long, default_value_t = 2000.0)]
    rate: f64,
    /// Serve the client protocol and print logs, with no dashboard.
    #[arg(long)]
    headless: bool,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    anyhow::ensure!(args.workers > 0, "the number of workers must be at least 1");
    anyhow::ensure!(
        args.rate.is_finite() && args.rate > 0.0,
        "the rate must be a positive number"
    );
    // The dashboard owns the terminal, so only a headless demo prints logs.
    if args.headless {
        diff_table_demo::logs();
    }
    let base = market::base(MarketConfig {
        rate: args.rate,
        ..MarketConfig::default()
    });
    let cluster = LocalCluster::start(
        LocalConfig {
            workers: args.workers,
            tick: Duration::from_millis(100),
            ..LocalConfig::default()
        },
        base,
    )
    .context("start the cluster")?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("start the runtime")?;
    let result = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind(args.listen)
            .await
            .with_context(|| format!("bind {}", args.listen))?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = diff_table_demo::serve(listener, cluster.clients().clone(), url.clone());
        let front = async {
            if args.headless {
                tracing::info!(%url, "the demo serves clients");
                tokio::signal::ctrl_c().await.context("wait for Ctrl-C")
            } else {
                diff_table_demo::dashboard::run(&url).await
            }
        };
        // The demo ends when the dashboard or Ctrl-C ends it, or when the server fails.
        tokio::select! {
            result = front => result,
            result = server => result.context("serve the clients"),
        }
    });
    // The runtime stops first, so the server drops its client sessions.
    drop(runtime);
    cluster.stop().context("stop the cluster")?;
    result
}
