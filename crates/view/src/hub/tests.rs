use diff_table_data::{Column, DataType, Field, Schema};
use diff_table_link::{BatchBuilder, Generation, GroupAddress};
use diff_table_plan::{col, lit, param, source};

use super::*;
use crate::Keys;

const SESSION: SessionId = SessionId::new(3);
const CLIENT: ClientId = 1;

fn schema(params: Vec<ParamDef>) -> NodeSchema {
    NodeSchema {
        columns: Schema::new(vec![Column::new(Field::new("id", DataType::Int64, false))])
            .expect("one column"),
        bound: !params.is_empty(),
        ordered: false,
        params,
    }
}

fn view() -> Plan {
    Plan::new("v", source("orders").filter(col("id").gt(lit(1))))
}

fn other() -> Plan {
    Plan::new("w", source("orders").filter(col("id").gt(lit(2))))
}

fn paged() -> Plan {
    Plan::new("p", source("orders").filter(col("id").gt(param("min")))).with_param(ParamDef::new(
        "min",
        DataType::Int64,
        0,
    ))
}

/// A hub with one client, and a compute session with two worker groups.
fn hub() -> Hub {
    let mut hub = Hub::new();
    hub.connect(CLIENT);
    open_session(&mut hub, SESSION);
    hub.take_outputs();
    hub
}

fn open_session(hub: &mut Hub, session: SessionId) {
    let address = |g| GroupAddress {
        group: GroupId::new(g),
        address: format!("r{g}"),
    };
    hub.control(ControlEvent::Opened {
        session,
        generation: Generation::new(0),
        groups: vec![address(0), address(1)],
    });
}

fn control(outputs: &[Output]) -> Vec<ControlRequest> {
    outputs
        .iter()
        .filter_map(|o| match o {
            Output::Control(r) => Some(r.clone()),
            Output::Client(..) => None,
        })
        .collect()
}

fn events(outputs: &[Output], client: ClientId) -> Vec<ClientEvent> {
    outputs
        .iter()
        .filter_map(|o| match o {
            Output::Client(c, e) if *c == client => Some(e.clone()),
            _ => None,
        })
        .collect()
}

/// Answers the define requests in `outputs`: each new plan gets the next compute node from
/// `next`, and each plan in `same` gets the compute node that it maps to.
fn answer_defines(hub: &mut Hub, outputs: &[Output], next: &mut u64) {
    for request in control(outputs) {
        if let ControlRequest::Define { request, plan, .. } = request {
            let node = ComputeNode::new(*next);
            *next += 1;
            hub.control(ControlEvent::Defined {
                request,
                node,
                schema: schema(plan.params),
            });
        }
    }
}

/// Defines `plan` for `client`, answers it with the compute node `compute`, and returns the
/// node of the hub.
fn define(hub: &mut Hub, client: ClientId, plan: Plan, compute: u64) -> NodeId {
    let params = plan.params.clone();
    hub.client(
        client,
        ClientRequest::Define {
            request: 50,
            plan,
            name: None,
        },
    );
    let out = hub.take_outputs();
    let [ControlRequest::Define { request, .. }] = control(&out)[..] else {
        panic!("one define request, not {out:?}");
    };
    hub.control(ControlEvent::Defined {
        request,
        node: ComputeNode::new(compute),
        schema: schema(params),
    });
    match &events(&hub.take_outputs(), client)[..] {
        [ClientEvent::Defined { node, .. }] => *node,
        other => panic!("one defined event, not {other:?}"),
    }
}

/// Opens a viewport, and returns the requests to the coordinator.
fn open(
    hub: &mut Hub,
    client: ClientId,
    viewport: u32,
    node: NodeId,
    params: &[(&str, i64)],
) -> Vec<Output> {
    hub.client(
        client,
        ClientRequest::Open {
            viewport: ViewportId::new(viewport),
            node,
            params: params
                .iter()
                .map(|&(n, v)| (n.to_string(), Literal::Int(v)))
                .collect(),
        },
    );
    hub.take_outputs()
}

/// Returns the cluster export ID of the subscribe request in `outputs`.
fn subscribed(outputs: &[Output], session: SessionId) -> ExportId {
    control(outputs)
        .iter()
        .find_map(|r| match r {
            ControlRequest::Subscribe { export, .. } => {
                Some(ExportId::new(u64::from(session.get()) << 32 | export.get()))
            }
            _ => None,
        })
        .expect("a subscribe request")
}

fn send_rows(hub: &mut Hub, group: u32, export: ExportId, changes: &[(&[u8], &[u8], Time, i64)]) {
    let mut b = BatchBuilder::new();
    for &(k, r, t, d) in changes {
        b.push(k, r, t, d);
    }
    hub.rows(
        GroupId::new(group),
        RowMessage::Rows {
            export,
            batch: b.finish(),
        },
    );
}

fn progress(hub: &mut Hub, group: u32, export: ExportId, upto: Time) {
    hub.rows(GroupId::new(group), RowMessage::Progress { export, upto });
}

/// The updates in `outputs` for `client`: the time, and each viewport with its change.
fn updates(outputs: &[Output], client: ClientId) -> Vec<(Time, Vec<(u32, Change)>)> {
    events(outputs, client)
        .into_iter()
        .filter_map(|e| match e {
            ClientEvent::Update { time, viewports } => Some((
                time,
                viewports
                    .into_iter()
                    .map(|v| (v.viewport.get(), v.change))
                    .collect(),
            )),
            _ => None,
        })
        .collect()
}

/// An encoder for the rows of the tests. The tests compare rows, not their Arrow form.
fn encoder() -> Arc<Encoder> {
    Arc::new(Encoder::new(Schema::default(), Arc::default()))
}

fn snapshot(rows: &[(&[u8], &[u8])]) -> Change {
    Change::Snapshot(Rows::new(
        rows.iter().map(|&(k, r)| (k.into(), r.into())).collect(),
        &encoder(),
    ))
}

fn diff(remove: &[&[u8]], upsert: &[(&[u8], &[u8])]) -> Change {
    Change::Diff {
        remove: Keys::new(remove.iter().map(|&k| k.into()).collect()),
        upsert: Rows::new(
            upsert.iter().map(|&(k, r)| (k.into(), r.into())).collect(),
            &encoder(),
        ),
    }
}

/// The key of a row of a bound node: the cluster binding ID, then the rest.
fn bound_key(session: SessionId, binding: BindingId, rest: &[u8]) -> Vec<u8> {
    let mut k = (u64::from(session.get()) << 32 | binding.get())
        .to_be_bytes()
        .to_vec();
    k.extend_from_slice(rest);
    k
}

#[test]
fn a_viewport_gets_a_snapshot_and_then_the_diffs_of_complete_ticks() {
    let mut hub = hub();
    let node = define(&mut hub, CLIENT, view(), 10);
    let export = subscribed(&open(&mut hub, CLIENT, 1, node, &[]), SESSION);
    send_rows(&mut hub, 0, export, &[(b"a", b"1", 0, 1)]);
    progress(&mut hub, 0, export, 1);
    // Worker group 1 has not sent progress, so the snapshot is not ready.
    assert!(hub.take_outputs().is_empty());
    send_rows(&mut hub, 1, export, &[(b"b", b"2", 0, 1)]);
    progress(&mut hub, 1, export, 1);
    assert_eq!(
        updates(&hub.take_outputs(), CLIENT),
        [(1, vec![(1, snapshot(&[(b"a", b"1"), (b"b", b"2")]))])]
    );
    // Tick 1 changes a and removes b. It is complete when both groups pass 2.
    send_rows(
        &mut hub,
        0,
        export,
        &[(b"a", b"1", 1, -1), (b"a", b"9", 1, 1)],
    );
    progress(&mut hub, 0, export, 2);
    send_rows(&mut hub, 1, export, &[(b"b", b"2", 1, -1)]);
    assert!(updates(&hub.take_outputs(), CLIENT).is_empty());
    progress(&mut hub, 1, export, 2);
    assert_eq!(
        updates(&hub.take_outputs(), CLIENT),
        [(2, vec![(1, diff(&[b"b"], &[(b"a", b"9")]))])]
    );
}

#[test]
fn the_viewports_of_a_client_see_each_tick_at_once() {
    let mut hub = hub();
    let a = define(&mut hub, CLIENT, view(), 10);
    let b = define(&mut hub, CLIENT, other(), 11);
    let ea = subscribed(&open(&mut hub, CLIENT, 1, a, &[]), SESSION);
    let eb = subscribed(&open(&mut hub, CLIENT, 2, b, &[]), SESSION);
    for group in 0..2 {
        progress(&mut hub, group, ea, 1);
        progress(&mut hub, group, eb, 1);
    }
    hub.take_outputs();
    send_rows(&mut hub, 0, ea, &[(b"x", b"1", 1, 1)]);
    send_rows(&mut hub, 0, eb, &[(b"y", b"1", 1, 1)]);
    for group in 0..2 {
        progress(&mut hub, group, ea, 2);
    }
    // Node a passed 2, but node b did not, so the hub waits.
    assert!(updates(&hub.take_outputs(), CLIENT).is_empty());
    for group in 0..2 {
        progress(&mut hub, group, eb, 2);
    }
    assert_eq!(
        updates(&hub.take_outputs(), CLIENT),
        [(
            2,
            vec![
                (1, diff(&[], &[(b"x", b"1")])),
                (2, diff(&[], &[(b"y", b"1")]))
            ]
        )]
    );
    assert_eq!(hub.time(), 2);
}

#[test]
fn a_subscription_with_no_snapshot_yet_does_not_hold_the_time() {
    let mut hub = hub();
    let a = define(&mut hub, CLIENT, view(), 10);
    let b = define(&mut hub, CLIENT, other(), 11);
    let ea = subscribed(&open(&mut hub, CLIENT, 1, a, &[]), SESSION);
    let eb = subscribed(&open(&mut hub, CLIENT, 2, b, &[]), SESSION);
    for group in 0..2 {
        progress(&mut hub, group, ea, 4);
    }
    // Only group 0 sent progress for b, so a moves on alone.
    progress(&mut hub, 0, eb, 2);
    assert_eq!(updates(&hub.take_outputs(), CLIENT)[0].0, 4);
    // b is behind the time of the hub, so it waits until it passes 4.
    progress(&mut hub, 1, eb, 3);
    assert!(updates(&hub.take_outputs(), CLIENT).is_empty());
    progress(&mut hub, 0, eb, 5);
    progress(&mut hub, 1, eb, 5);
    // Both are ready at 5, and b gets its snapshot at 4, the time of a.
    let got = updates(&hub.take_outputs(), CLIENT);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].0, 4);
    assert!(matches!(got[0].1[..], [(2, Change::Snapshot(_))]));
}

#[test]
fn equal_plans_share_one_node_and_viewports_with_equal_values_share_a_binding() {
    let mut hub = hub();
    let other_client = 2;
    hub.connect(other_client);
    hub.take_outputs();
    let node = define(&mut hub, CLIENT, paged(), 10);
    // The hub has the plan, so it answers at once, with no request to the coordinator.
    hub.client(
        other_client,
        ClientRequest::Define {
            request: 4,
            plan: paged(),
            name: None,
        },
    );
    let out = hub.take_outputs();
    assert!(control(&out).is_empty());
    assert!(matches!(
        &events(&out, other_client)[..],
        [ClientEvent::Defined { request: 4, node: n, .. }] if *n == node
    ));

    let out = open(&mut hub, CLIENT, 1, node, &[("min", 5)]);
    let binds: Vec<BindingId> = control(&out)
        .iter()
        .filter_map(|r| match r {
            ControlRequest::Bind { binding, .. } => Some(*binding),
            _ => None,
        })
        .collect();
    assert_eq!(binds.len(), 1);
    let out = open(&mut hub, other_client, 1, node, &[("min", 5)]);
    assert!(
        control(&out).is_empty(),
        "the two viewports share the binding"
    );
    let export = subscribed(
        &[Output::Control(ControlRequest::Subscribe {
            node: ComputeNode::new(10),
            export: ExportId::new(0),
        })],
        SESSION,
    );
    let key = bound_key(SESSION, binds[0], b"a");
    send_rows(&mut hub, 0, export, &[(&key, b"r", 0, 1)]);
    hub.control(ControlEvent::Bound {
        node: ComputeNode::new(10),
        binding: binds[0],
        time: 0,
    });
    progress(&mut hub, 0, export, 1);
    progress(&mut hub, 1, export, 1);
    let out = hub.take_outputs();
    for client in [CLIENT, other_client] {
        assert_eq!(
            updates(&out, client),
            [(1, vec![(1, snapshot(&[(b"a", b"r")]))])]
        );
    }
}

#[test]
fn a_viewport_keeps_its_rows_until_its_new_values_are_ready_and_then_gets_one_diff() {
    let mut hub = hub();
    let node = define(&mut hub, CLIENT, paged(), 10);
    let out = open(&mut hub, CLIENT, 1, node, &[("min", 5)]);
    let export = subscribed(&out, SESSION);
    let bind = |out: &[Output]| {
        control(out)
            .iter()
            .find_map(|r| match r {
                ControlRequest::Bind { binding, .. } => Some(*binding),
                _ => None,
            })
            .expect("a bind request")
    };
    let first = bind(&out);
    let k1 = bound_key(SESSION, first, b"a");
    send_rows(&mut hub, 0, export, &[(&k1, b"old", 0, 1)]);
    hub.control(ControlEvent::Bound {
        node: ComputeNode::new(10),
        binding: first,
        time: 0,
    });
    for group in 0..2 {
        progress(&mut hub, group, export, 1);
    }
    hub.take_outputs();

    hub.client(
        CLIENT,
        ClientRequest::Set {
            viewport: ViewportId::new(1),
            params: vec![("min".into(), Literal::Int(7))],
        },
    );
    let out = hub.take_outputs();
    let second = bind(&out);
    assert!(
        !control(&out)
            .iter()
            .any(|r| matches!(r, ControlRequest::Unbind { .. })),
        "the old binding stays until the viewport moves"
    );
    // A tick changes the old binding while the new one is not ready yet.
    let k2 = bound_key(SESSION, second, b"b");
    send_rows(
        &mut hub,
        0,
        export,
        &[(&k1, b"old", 1, -1), (&k1, b"new", 1, 1)],
    );
    send_rows(&mut hub, 1, export, &[(&k2, b"x", 1, 1)]);
    for group in 0..2 {
        progress(&mut hub, group, export, 2);
    }
    assert_eq!(
        updates(&hub.take_outputs(), CLIENT),
        [(2, vec![(1, diff(&[], &[(b"a", b"new")]))])]
    );
    hub.control(ControlEvent::Bound {
        node: ComputeNode::new(10),
        binding: second,
        time: 1,
    });
    let out = hub.take_outputs();
    assert_eq!(
        updates(&out, CLIENT),
        [(2, vec![(1, diff(&[b"a"], &[(b"b", b"x")]))])]
    );
    let ClientEvent::Update { viewports, .. } = &events(&out, CLIENT)[0] else {
        panic!("an update");
    };
    assert_eq!(viewports[0].params, Some(vec![Literal::Int(7)]));
    assert_eq!(
        control(&out),
        [ControlRequest::Unbind {
            node: ComputeNode::new(10),
            binding: first
        }]
    );
}

#[test]
fn a_viewport_that_moves_in_a_tick_that_changes_its_old_rows_gets_a_snapshot() {
    let mut hub = hub();
    let node = define(&mut hub, CLIENT, paged(), 10);
    let out = open(&mut hub, CLIENT, 1, node, &[("min", 5)]);
    let export = subscribed(&out, SESSION);
    let bind = |out: &[Output]| {
        control(out)
            .iter()
            .find_map(|r| match r {
                ControlRequest::Bind { binding, .. } => Some(*binding),
                _ => None,
            })
            .expect("a bind request")
    };
    let first = bind(&out);
    let a = bound_key(SESSION, first, b"a");
    send_rows(&mut hub, 0, export, &[(&a, b"old", 0, 1)]);
    hub.control(ControlEvent::Bound {
        node: ComputeNode::new(10),
        binding: first,
        time: 0,
    });
    for group in 0..2 {
        progress(&mut hub, group, export, 1);
    }
    hub.take_outputs();

    hub.client(
        CLIENT,
        ClientRequest::Set {
            viewport: ViewportId::new(1),
            params: vec![("min".into(), Literal::Int(7))],
        },
    );
    let second = bind(&hub.take_outputs());
    hub.control(ControlEvent::Bound {
        node: ComputeNode::new(10),
        binding: second,
        time: 1,
    });
    // In the tick that makes the new binding ready, the old binding gets a row that the
    // client never saw, and the new binding does not have it.
    let c = bound_key(SESSION, first, b"c");
    let b = bound_key(SESSION, second, b"b");
    send_rows(&mut hub, 0, export, &[(&c, b"y", 1, 1)]);
    send_rows(&mut hub, 1, export, &[(&b, b"x", 1, 1)]);
    for group in 0..2 {
        progress(&mut hub, group, export, 2);
    }
    // A diff from the old rows would remove `c`, which the client does not have. So the
    // client gets the new rows as a snapshot.
    assert_eq!(
        updates(&hub.take_outputs(), CLIENT),
        [(2, vec![(1, snapshot(&[(b"b", b"x")]))])]
    );
}

#[test]
fn the_rows_of_an_old_subscription_go_away() {
    let mut hub = hub();
    let node = define(&mut hub, CLIENT, view(), 10);
    let old = subscribed(&open(&mut hub, CLIENT, 1, node, &[]), SESSION);
    hub.client(
        CLIENT,
        ClientRequest::Close {
            viewport: ViewportId::new(1),
        },
    );
    hub.take_outputs();
    let new = subscribed(&open(&mut hub, CLIENT, 1, node, &[]), SESSION);
    assert_ne!(old, new);
    send_rows(&mut hub, 0, old, &[(b"stale", b"1", 0, 1)]);
    send_rows(&mut hub, 0, new, &[(b"a", b"1", 0, 1)]);
    for group in 0..2 {
        progress(&mut hub, group, old, 1);
        progress(&mut hub, group, new, 1);
    }
    assert_eq!(
        updates(&hub.take_outputs(), CLIENT),
        [(1, vec![(1, snapshot(&[(b"a", b"1")]))])]
    );
}

#[test]
fn a_new_compute_session_defines_the_nodes_again_and_sends_new_snapshots() {
    let mut hub = hub();
    let node = define(&mut hub, CLIENT, view(), 10);
    let export = subscribed(&open(&mut hub, CLIENT, 1, node, &[]), SESSION);
    send_rows(&mut hub, 0, export, &[(b"a", b"1", 0, 1)]);
    for group in 0..2 {
        progress(&mut hub, group, export, 1);
    }
    hub.take_outputs();

    hub.session_lost();
    assert_eq!(
        events(&hub.take_outputs(), CLIENT),
        [ClientEvent::Status { live: false }]
    );
    // While the session is down, a define waits for the next session.
    hub.client(
        CLIENT,
        ClientRequest::Define {
            request: 8,
            plan: other(),
            name: None,
        },
    );
    assert_eq!(events(&hub.take_outputs(), CLIENT), []);

    let session = SessionId::new(4);
    open_session(&mut hub, session);
    let out = hub.take_outputs();
    assert_eq!(events(&out, CLIENT), [ClientEvent::Status { live: true }]);
    let mut next = 20;
    answer_defines(&mut hub, &out, &mut next);
    let out = hub.take_outputs();
    assert!(
        events(&out, CLIENT)
            .iter()
            .any(|e| matches!(e, ClientEvent::Defined { request: 8, .. })),
        "the new session answers the define that waited"
    );
    let export = subscribed(&out, session);
    send_rows(&mut hub, 1, export, &[(b"b", b"2", 0, 1)]);
    for group in 0..2 {
        progress(&mut hub, group, export, 1);
    }
    // The client keeps its node ID, and its viewport gets the rows of the new session.
    assert_eq!(
        updates(&hub.take_outputs(), CLIENT),
        [(1, vec![(1, snapshot(&[(b"b", b"2")]))])]
    );
}

#[test]
fn a_node_whose_schema_changed_in_a_new_session_fails() {
    let mut hub = hub();
    let node = define(&mut hub, CLIENT, view(), 10);
    open(&mut hub, CLIENT, 1, node, &[]);
    hub.session_lost();
    open_session(&mut hub, SessionId::new(4));
    let out = hub.take_outputs();
    let [ControlRequest::Define { request, .. }] = control(&out)[..] else {
        panic!("one define request");
    };
    hub.control(ControlEvent::Defined {
        request,
        node: ComputeNode::new(20),
        schema: schema(vec![ParamDef::new("min", DataType::Int64, 0)]),
    });
    let out = hub.take_outputs();
    assert_eq!(
        control(&out),
        [ControlRequest::Release {
            node: ComputeNode::new(20)
        }]
    );
    assert!(matches!(
        &events(&out, CLIENT)[..],
        [ClientEvent::Failed { node: n, .. }] if *n == node
    ));
}

#[test]
fn a_failed_node_closes_its_viewports_and_the_others_go_on() {
    let mut hub = hub();
    let a = define(&mut hub, CLIENT, view(), 10);
    let b = define(&mut hub, CLIENT, other(), 11);
    open(&mut hub, CLIENT, 1, a, &[]);
    let eb = subscribed(&open(&mut hub, CLIENT, 2, b, &[]), SESSION);
    hub.control(ControlEvent::Failed {
        node: ComputeNode::new(10),
        reason: "bad row".into(),
    });
    assert!(matches!(
        &events(&hub.take_outputs(), CLIENT)[..],
        [ClientEvent::Failed { node, reason }] if *node == a && reason == "bad row"
    ));
    // The node of a no longer holds the time, so b goes on alone.
    for group in 0..2 {
        progress(&mut hub, group, eb, 1);
    }
    assert!(matches!(
        &updates(&hub.take_outputs(), CLIENT)[..],
        [(1, v)] if v.len() == 1 && v[0].0 == 2
    ));
    hub.client(
        CLIENT,
        ClientRequest::Close {
            viewport: ViewportId::new(1),
        },
    );
    assert!(matches!(
        &events(&hub.take_outputs(), CLIENT)[..],
        [ClientEvent::Error {
            viewport: Some(_),
            ..
        }]
    ));
}

#[test]
fn a_plan_that_reads_a_node_by_name_shares_its_node() {
    let mut hub = hub();
    let node = define(&mut hub, CLIENT, view(), 10);
    hub.client(
        CLIENT,
        ClientRequest::Define {
            request: 9,
            plan: Plan::new("read", source("big")),
            name: None,
        },
    );
    let out = hub.take_outputs();
    let [ControlRequest::Define { request, .. }] = control(&out)[..] else {
        panic!("one define request");
    };
    // The coordinator answers with the same node, because `big` is the published name of v.
    hub.control(ControlEvent::Defined {
        request,
        node: ComputeNode::new(10),
        schema: schema(Vec::new()),
    });
    assert!(matches!(
        &events(&hub.take_outputs(), CLIENT)[..],
        [ClientEvent::Defined { request: 9, node: n, .. }] if *n == node
    ));
}

#[test]
fn a_client_that_leaves_releases_its_nodes() {
    let mut hub = hub();
    let node = define(&mut hub, CLIENT, view(), 10);
    open(&mut hub, CLIENT, 1, node, &[]);
    hub.disconnect(CLIENT);
    assert_eq!(
        control(&hub.take_outputs()),
        [
            ControlRequest::Unsubscribe {
                node: ComputeNode::new(10)
            },
            ControlRequest::Release {
                node: ComputeNode::new(10)
            },
        ]
    );
}

#[test]
fn a_node_that_its_client_drops_during_its_define_is_released_once() {
    let mut hub = hub();
    hub.connect(2);
    let define = |hub: &mut Hub, client| {
        hub.client(
            client,
            ClientRequest::Define {
                request: 50,
                plan: view(),
                name: None,
            },
        );
        control(&hub.take_outputs())
    };
    let first = define(&mut hub, CLIENT);
    let [ControlRequest::Define { request: r1, .. }] = first[..] else {
        panic!("one define request, not {first:?}");
    };
    // The client leaves before the answer, and another client defines the same plan.
    hub.disconnect(CLIENT);
    assert!(control(&hub.take_outputs()).is_empty());
    assert!(
        define(&mut hub, 2).is_empty(),
        "the second define waits for the first answer"
    );
    hub.control(ControlEvent::Defined {
        request: r1,
        node: ComputeNode::new(7),
        schema: schema(Vec::new()),
    });
    let out = hub.take_outputs();
    assert!(
        control(&out).is_empty(),
        "the node has a user, so the hub keeps it: {out:?}"
    );
    assert!(matches!(events(&out, 2)[..], [ClientEvent::Defined { .. }]));
    hub.disconnect(2);
    assert_eq!(
        control(&hub.take_outputs()),
        [ControlRequest::Release {
            node: ComputeNode::new(7)
        }]
    );
}

#[test]
fn a_define_in_flight_when_the_session_ends_waits_for_the_next_session() {
    let mut hub = hub();
    hub.client(
        CLIENT,
        ClientRequest::Define {
            request: 3,
            plan: view(),
            name: None,
        },
    );
    hub.take_outputs();
    hub.session_lost();
    assert_eq!(
        events(&hub.take_outputs(), CLIENT),
        [ClientEvent::Status { live: false }],
        "the define does not fail"
    );
    open_session(&mut hub, SessionId::new(4));
    let out = hub.take_outputs();
    let mut next = 20;
    answer_defines(&mut hub, &out, &mut next);
    assert!(
        events(&hub.take_outputs(), CLIENT)
            .iter()
            .any(|e| matches!(e, ClientEvent::Defined { request: 3, .. }))
    );
}

#[test]
fn a_node_that_nobody_wants_goes_when_the_session_ends() {
    let mut hub = hub();
    hub.client(
        CLIENT,
        ClientRequest::Define {
            request: 3,
            plan: view(),
            name: None,
        },
    );
    // The client leaves while the define is in flight, so the node stays for the answer.
    hub.disconnect(CLIENT);
    hub.take_outputs();
    hub.session_lost();
    hub.take_outputs();
    open_session(&mut hub, SessionId::new(4));
    let defines = hub
        .take_outputs()
        .into_iter()
        .filter(|o| matches!(o, Output::Control(ControlRequest::Define { .. })))
        .count();
    assert_eq!(defines, 0, "the new session does not build the node again");
}
