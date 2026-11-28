//! The market and the views of the dashboard, from end to end: a local cluster, the client
//! protocol on loopback, and the Rust client.

use std::collections::BTreeMap;
use std::time::Duration;

use diff_table::{LocalCluster, LocalConfig};
use diff_table_client::{Event, ViewportId, connect};
use diff_table_demo::market::{self, MarketConfig};
use diff_table_demo::{serve, views};

const TIMEOUT: Duration = Duration::from_secs(60);

#[tokio::test(flavor = "multi_thread")]
async fn every_view_of_the_dashboard_gets_rows() {
    let base = market::base(MarketConfig {
        rate: 500.0,
        warmup: Duration::from_secs(20),
        ..MarketConfig::default()
    });
    let config = LocalConfig {
        workers: 2,
        tick: Duration::from_millis(50),
        ..LocalConfig::default()
    };
    let cluster = LocalCluster::start(config, base).expect("the cluster starts");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port");
    let url = format!("http://{}", listener.local_addr().expect("an address"));
    tokio::spawn(serve(listener, cluster.clients().clone(), url.clone()));

    let (client, mut events) = connect(&url).await.expect("a session");
    let views = views::all();
    let mut requests = BTreeMap::new();
    for (i, (_, plan)) in views.iter().enumerate() {
        let request = client.define(plan.clone(), None).await.expect("the call");
        requests.insert(
            request,
            ViewportId::new(u32::try_from(i).expect("a few views")),
        );
    }
    let mut rows: BTreeMap<ViewportId, usize> = BTreeMap::new();
    let check = async {
        while rows.len() < views.len() || rows.values().any(|n| *n == 0) {
            match events
                .next()
                .await
                .expect("an event")
                .expect("an open session")
            {
                Event::Defined { request, node, .. } => {
                    let viewport = requests[&request];
                    client
                        .open(viewport, node, Vec::new())
                        .await
                        .expect("the call");
                }
                Event::Error { message, .. } => panic!("a view failed: {message}"),
                Event::Failed { reason, .. } => panic!("a node failed: {reason}"),
                Event::Change(change) => {
                    let n = change
                        .rows_batch()
                        .expect("rows decode")
                        .map_or(0, |b| b.num_rows());
                    let count = rows.entry(change.viewport).or_default();
                    if change.snapshot {
                        *count = n;
                    } else {
                        *count += n;
                    }
                }
                _ => {}
            }
        }
    };
    tokio::time::timeout(TIMEOUT, check)
        .await
        .expect("every view has rows in time");
    drop((client, events));
    cluster.stop().expect("the cluster stops");
}
