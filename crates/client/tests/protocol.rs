//! The client protocol from end to end: a local cluster, the server on loopback HTTP, and the
//! Rust client.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use connectrpc::ErrorCode;
use connectrpc::client::{ClientConfig, HttpClient};
use diff_table::compute::base::BaseNodes;
use diff_table::compute::source::{Feed, FeedSource};
use diff_table::data::{Column, DataType, Field, RowWriter, Schema};
use diff_table::plan::{Plan, source};
use diff_table::{LocalCluster, LocalConfig};
use diff_table_api::proto::diff_table::v1 as pb;
use diff_table_client::{Event, Events, ViewportId, connect};
use diff_table_server::Server;

const TIMEOUT: Duration = Duration::from_secs(30);

/// A source `docs` with the columns `id` and `text`. The text has no dictionary, so long text
/// makes large rows.
fn start() -> (LocalCluster, Feed) {
    let schema = Schema::new(vec![
        Column::new(Field::new("id", DataType::Int64, false)),
        Column::new(Field::new("text", DataType::String, false)),
    ])
    .expect("valid columns");
    let docs = Arc::new(FeedSource::new("docs", schema));
    let feed = docs.feed();
    let mut base = BaseNodes::new();
    base.add_source(docs).expect("a new name");
    let config = LocalConfig {
        workers: 2,
        tick: Duration::from_millis(2),
        ..LocalConfig::default()
    };
    (
        LocalCluster::start(config, base).expect("the cluster starts"),
        feed,
    )
}

fn push(feed: &Feed, id: i64, text: &str) {
    let mut w = RowWriter::new(2);
    w.int(id);
    w.bytes(text.as_bytes());
    feed.push(&id.to_be_bytes(), Some(w.finish()));
}

async fn serve(cluster: &LocalCluster) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port");
    let address = format!("http://{}", listener.local_addr().expect("an address"));
    let router = Server::new(cluster.clients().clone(), address.clone()).router();
    tokio::spawn(async move { axum::serve(listener, router).await });
    address
}

async fn next(events: &mut Events) -> Event {
    tokio::time::timeout(TIMEOUT, events.next())
        .await
        .expect("an event in time")
        .expect("a valid event")
        .expect("the session is open")
}

/// The rows of one viewport, as the text of each column by key, and the number of parts of
/// the last update.
#[derive(Default)]
struct Viewport {
    rows: BTreeMap<Vec<u8>, Vec<String>>,
    parts: usize,
}

/// Applies the changes until the next tick.
async fn update(events: &mut Events, viewport: &mut Viewport) {
    let mut changes = Vec::new();
    loop {
        match next(events).await {
            Event::Change(c) => changes.push(c),
            Event::Tick { .. } => break,
            Event::Status { .. } => {}
            other => panic!("an unexpected event: {other:?}"),
        }
    }
    viewport.parts = changes.len();
    let options = FormatOptions::default().with_null("null");
    for change in changes {
        if change.snapshot {
            viewport.rows.clear();
        }
        if let Some(keys) = change.removed_batch().expect("keys decode") {
            for key in keys.column(0).as_binary::<i32>().iter().flatten() {
                viewport.rows.remove(key);
            }
        }
        if let Some(rows) = change.rows_batch().expect("rows decode") {
            let keys = rows.column(0).as_binary::<i32>();
            let columns: Vec<ArrayFormatter<'_>> = rows.columns()[1..]
                .iter()
                .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).expect("a formatter"))
                .collect();
            for i in 0..rows.num_rows() {
                let row = columns.iter().map(|c| c.value(i).to_string()).collect();
                viewport.rows.insert(keys.value(i).to_vec(), row);
            }
        }
    }
}

/// Opens a viewport on the plan `source("docs")`, and returns the events.
async fn open(address: &str) -> Events {
    let (client, mut events) = connect(address).await.expect("a session");
    while next(&mut events).await != (Event::Status { live: true }) {}
    let request = client
        .define(Plan::new("docs", source("docs")), None)
        .await
        .expect("the call works");
    let node = match next(&mut events).await {
        Event::Defined {
            request: r,
            node,
            schema,
            ..
        } if r == request => {
            assert_eq!(schema.fields.len(), 2);
            node
        }
        other => panic!("not defined: {other:?}"),
    };
    client
        .open(ViewportId::new(0), node, Vec::new())
        .await
        .expect("the call works");
    // The client half can go: the session stays open while its events do.
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_sees_a_snapshot_and_then_changes() {
    let (cluster, feed) = start();
    let address = serve(&cluster).await;
    push(&feed, 1, "one");
    push(&feed, 2, "two");
    let mut events = open(&address).await;

    let mut viewport = Viewport::default();
    while viewport.rows.len() < 2 {
        update(&mut events, &mut viewport).await;
    }
    push(&feed, 2, "TWO");
    feed.push(&1i64.to_be_bytes(), None);
    while viewport.rows.contains_key(&1i64.to_be_bytes()[..]) {
        update(&mut events, &mut viewport).await;
    }
    let rows: Vec<_> = viewport.rows.values().cloned().collect();
    assert_eq!(rows, [vec!["2".to_string(), "TWO".to_string()]]);
    drop(events);
    cluster.stop().expect("the cluster stops");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_snapshot_comes_in_parts() {
    let (cluster, feed) = start();
    let address = serve(&cluster).await;
    let text = "x".repeat(10_000);
    for id in 0..600 {
        push(&feed, id, &text);
    }
    // A first session waits until the node has every row. Then the first update of a second
    // session is a snapshot of all of them.
    let mut first = open(&address).await;
    let mut seen = Viewport::default();
    while seen.rows.len() < 600 {
        update(&mut first, &mut seen).await;
    }
    let mut events = open(&address).await;

    let mut viewport = Viewport::default();
    update(&mut events, &mut viewport).await;
    assert_eq!(viewport.rows.len(), 600, "the snapshot has every row");
    assert!(
        viewport.parts > 1,
        "about 6 MiB of rows need more than one part"
    );
    drop((first, events));
    cluster.stop().expect("the cluster stops");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_for_an_unknown_session_fails_with_not_found() {
    let (cluster, _feed) = start();
    let address = serve(&cluster).await;
    let config = ClientConfig::new(address.parse().expect("a valid URL"));
    let rpc = pb::ViewServiceClient::new(HttpClient::plaintext(), config);
    let request = pb::CloseRequest {
        session: 999,
        viewport: 0,
        ..Default::default()
    };
    let error = rpc.close(request).await.expect_err("no session 999");
    assert_eq!(error.code, ErrorCode::NotFound);
    cluster.stop().expect("the cluster stops");
}
