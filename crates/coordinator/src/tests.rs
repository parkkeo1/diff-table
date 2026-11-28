use diff_table_data::{Column, DataType, DictionaryId, Field};
use diff_table_link::Measure;
use diff_table_plan::{Literal, ParamDef, col, lit, param, source};

use super::*;

const REGIONS: DictionaryId = DictionaryId::new(0);

fn schema() -> Schema {
    Schema::new(vec![
        Column::new(Field::new("id", DataType::Int64, false)),
        Column::with_dictionary(Field::new("region", DataType::String, true), REGIONS),
    ])
    .expect("distinct names")
}

fn sources() -> Vec<(String, Schema)> {
    vec![("orders".into(), schema())]
}

fn member(group: u32, workers: usize) -> Member {
    Member {
        group: GroupId::new(group),
        workers,
        timely_address: format!("t{group}"),
        row_address: format!("r{group}"),
        base: sources(),
    }
}

/// A coordinator of two worker groups of two workers each, with a running generation.
fn started() -> Coordinator {
    let mut c = Coordinator::new(CoordinatorConfig {
        groups: 2,
        tick: Duration::from_millis(10),
        base: sources(),
    })
    .expect("a valid config");
    c.join(member(0, 2)).expect("joins");
    c.join(member(1, 2)).expect("joins");
    c.take_outputs();
    c
}

/// Opens a session, and returns it.
fn open(c: &mut Coordinator) -> SessionId {
    let session = c.open("vs".into());
    c.take_outputs();
    session
}

/// Returns the commands of `outputs`, in order.
fn commands(outputs: &[Output]) -> Vec<Command> {
    outputs
        .iter()
        .filter_map(|o| match o {
            Output::Group(g, ToGroup::Command { command, .. }) => {
                assert_eq!(*g, GroupId::new(0), "commands go to worker group 0");
                Some(command.clone())
            }
            _ => None,
        })
        .collect()
}

/// Returns the events of `outputs` for `session`, in order.
fn events(outputs: &[Output], session: SessionId) -> Vec<ControlEvent> {
    outputs
        .iter()
        .filter_map(|o| match o {
            Output::Session(s, e) if *s == session => Some(e.clone()),
            _ => None,
        })
        .collect()
}

fn report(c: &mut Coordinator, report: Report) {
    c.from_group(GroupId::new(0), FromGroup::Report(report));
}

fn node_schema(params: Vec<ParamDef>) -> NodeSchema {
    NodeSchema {
        columns: schema(),
        bound: !params.is_empty(),
        ordered: false,
        params,
    }
}

/// Defines `plan` in `session`, and reports it built on worker 0. Returns the node.
fn define(c: &mut Coordinator, session: SessionId, plan: Plan) -> NodeId {
    let params = plan.params.clone();
    c.request(
        session,
        ControlRequest::Define {
            request: RequestId::new(1),
            plan,
            name: None,
        },
    );
    let out = c.take_outputs();
    let node = match commands(&out).as_slice() {
        [Command::Build { node, .. }] => *node,
        other => panic!("one build command, not {other:?}"),
    };
    report(
        c,
        Report::NodeBuilt {
            node,
            worker: 0,
            result: Ok(node_schema(params)),
        },
    );
    c.take_outputs();
    node
}

/// A plan with the parameter `min`.
fn with_min() -> Plan {
    Plan::new("p", source("orders").filter(col("id").gt(param("min")))).with_param(ParamDef::new(
        "min",
        DataType::Int64,
        0,
    ))
}

/// The values of a binding of [`with_min`].
fn min_of(min: i64) -> BindingValues {
    BindingValues::encode(&with_min().params, vec![Literal::Int(min)]).expect("an Int64 value")
}

fn view() -> Plan {
    Plan::new("v", source("orders").filter(col("id").gt(lit(1))))
}

#[test]
fn a_generation_starts_when_every_worker_group_joins() {
    let mut c = Coordinator::new(CoordinatorConfig {
        groups: 2,
        tick: Duration::from_millis(10),
        base: sources(),
    })
    .expect("a valid config");
    // A session that opens before the generation waits for it.
    let session = c.open("vs".into());
    c.join(member(1, 3)).expect("joins");
    assert!(c.take_outputs().is_empty());
    assert_eq!(
        c.join(member(1, 3)),
        Err(JoinError::Duplicate(GroupId::new(1)))
    );
    assert!(matches!(
        c.join(member(2, 1)),
        Err(JoinError::OutOfRange { .. })
    ));
    let mut other = member(0, 3);
    other.base.clear();
    assert_eq!(c.join(other), Err(JoinError::Base(GroupId::new(0))));
    assert!(matches!(
        c.join(member(0, 1)),
        Err(JoinError::Workers {
            workers: 1,
            expected: 3,
            ..
        })
    ));

    c.join(member(0, 3)).expect("joins");
    let out = c.take_outputs();
    let starts: Vec<GroupId> = out
        .iter()
        .filter_map(|o| match o {
            Output::Group(
                g,
                ToGroup::Start {
                    generation,
                    members,
                    ..
                },
            ) => {
                assert_eq!(*generation, Generation::new(0));
                assert_eq!(members.len(), 2);
                Some(*g)
            }
            _ => None,
        })
        .collect();
    assert_eq!(starts, [GroupId::new(0), GroupId::new(1)]);
    assert!(matches!(
        events(&out, session).as_slice(),
        [ControlEvent::Opened { groups, .. }]
            if groups.iter().map(|g| g.address.as_str()).collect::<Vec<_>>() == ["r0", "r1"]
    ));
}

#[test]
fn equal_plans_share_one_node_until_every_holder_releases_it() {
    let mut c = started();
    let (a, b) = (open(&mut c), open(&mut c));
    let node = define(&mut c, a, view());
    // The second define finds the running node, and answers at once.
    c.request(
        b,
        ControlRequest::Define {
            request: RequestId::new(7),
            plan: Plan::new("other name", source("orders").filter(col("id").gt(lit(1)))),
            name: None,
        },
    );
    let out = c.take_outputs();
    assert!(commands(&out).is_empty());
    assert!(matches!(
        events(&out, b).as_slice(),
        [ControlEvent::Defined { request, node: n, .. }] if *request == RequestId::new(7) && *n == node
    ));
    c.request(a, ControlRequest::Release { node });
    assert!(commands(&c.take_outputs()).is_empty());
    c.request(b, ControlRequest::Release { node });
    assert_eq!(
        commands(&c.take_outputs()),
        [Command::Drop(Dataflow::Node(node))]
    );
}

#[test]
fn a_define_waits_for_the_build_and_a_bad_plan_is_rejected() {
    let mut c = started();
    let session = open(&mut c);
    c.request(
        session,
        ControlRequest::Define {
            request: RequestId::new(1),
            plan: Plan::new("v", source("missing")),
            name: None,
        },
    );
    let out = c.take_outputs();
    assert!(commands(&out).is_empty());
    assert!(matches!(
        events(&out, session).as_slice(),
        [ControlEvent::Rejected { request, .. }] if *request == RequestId::new(1)
    ));

    c.request(
        session,
        ControlRequest::Define {
            request: RequestId::new(2),
            plan: view(),
            name: None,
        },
    );
    let out = c.take_outputs();
    assert!(
        events(&out, session).is_empty(),
        "the define waits for a worker"
    );
    let Some(Command::Build { node, inputs, .. }) = commands(&out).pop() else {
        panic!("a build command");
    };
    assert_eq!(inputs, [("orders".to_string(), NodeId::new(0))]);
    report(
        &mut c,
        Report::NodeBuilt {
            node,
            worker: 1,
            result: Ok(node_schema(Vec::new())),
        },
    );
    assert!(matches!(
        events(&c.take_outputs(), session).as_slice(),
        [ControlEvent::Defined { request, .. }] if *request == RequestId::new(2)
    ));
}

#[test]
fn a_published_node_stays_and_other_plans_read_it() {
    let mut c = started();
    let session = open(&mut c);
    c.request(
        session,
        ControlRequest::Define {
            request: RequestId::new(1),
            plan: view(),
            name: Some("big".into()),
        },
    );
    let out = c.take_outputs();
    let Some(Command::Build { node, .. }) = commands(&out).pop() else {
        panic!("a build command");
    };
    report(
        &mut c,
        Report::NodeBuilt {
            node,
            worker: 0,
            result: Ok(node_schema(Vec::new())),
        },
    );
    c.take_outputs();
    let reader = define(
        &mut c,
        session,
        Plan::new("r", source("big").select([col("id")])),
    );
    c.request(session, ControlRequest::Release { node: reader });
    c.request(session, ControlRequest::Release { node });
    // The reader goes, and the published node stays.
    assert_eq!(
        commands(&c.take_outputs()),
        [Command::Drop(Dataflow::Node(reader))]
    );
}

#[test]
fn bindings_get_cluster_ids_and_bound_events_go_to_their_session() {
    let mut c = started();
    let (a, b) = (open(&mut c), open(&mut c));
    let plan = with_min();
    let node = define(&mut c, a, plan.clone());
    define_again(&mut c, b, plan);
    let values = min_of(3);
    for session in [a, b] {
        c.request(
            session,
            ControlRequest::Subscribe {
                node,
                export: ExportId::new(3),
            },
        );
        c.request(
            session,
            ControlRequest::Bind {
                node,
                binding: BindingId::new(5),
                values: values.clone(),
            },
        );
    }
    let out = c.take_outputs();
    let cmds = commands(&out);
    // Both sessions use the export ID 3, and the coordinator adds the session.
    assert!(matches!(
        &cmds[0],
        Command::Export { session, export, scope: ExportScope::Bindings, .. }
            if *session == a && *export == ExportId::new(cluster_id(a, 3))
    ));
    assert!(matches!(
        &cmds[2],
        Command::Export { session, export, .. }
            if *session == b && *export == ExportId::new(cluster_id(b, 3))
    ));
    let ids: Vec<BindingId> = cmds
        .iter()
        .filter_map(|c| match c {
            Command::Bind { updates, .. } => Some(updates[0].0),
            _ => None,
        })
        .collect();
    assert_eq!(
        ids,
        [
            cluster_binding(a, BindingId::new(5)),
            cluster_binding(b, BindingId::new(5))
        ]
    );
    assert_ne!(ids[0], ids[1]);

    report(
        &mut c,
        Report::Bound {
            node,
            bindings: vec![ids[1]],
            time: 4,
        },
    );
    let out = c.take_outputs();
    assert!(events(&out, a).is_empty());
    assert_eq!(
        events(&out, b),
        [ControlEvent::Bound {
            node,
            binding: BindingId::new(5),
            time: 4
        }]
    );

    // A binding ID must fit in 32 bits.
    c.request(
        a,
        ControlRequest::Bind {
            node,
            binding: BindingId::new(1 << 32),
            values,
        },
    );
    assert!(matches!(
        events(&c.take_outputs(), a).as_slice(),
        [ControlEvent::Error { .. }]
    ));
}

/// Defines `plan` in `session` when its node already runs.
fn define_again(c: &mut Coordinator, session: SessionId, plan: Plan) {
    c.request(
        session,
        ControlRequest::Define {
            request: RequestId::new(2),
            plan,
            name: None,
        },
    );
    c.take_outputs();
}

#[test]
fn closing_a_session_removes_its_bindings_exports_and_nodes() {
    let mut c = started();
    let session = open(&mut c);
    let plan = with_min();
    let node = define(&mut c, session, plan);
    c.request(
        session,
        ControlRequest::Subscribe {
            node,
            export: ExportId::new(3),
        },
    );
    let values = min_of(3);
    c.request(
        session,
        ControlRequest::Bind {
            node,
            binding: BindingId::new(1),
            values: values.clone(),
        },
    );
    let Some(Command::Export { export, .. }) = commands(&c.take_outputs()).into_iter().next()
    else {
        panic!("an export command");
    };
    c.close(session);
    assert_eq!(
        commands(&c.take_outputs()),
        [
            Command::Drop(Dataflow::Export(export)),
            Command::Bind {
                node,
                updates: vec![(cluster_binding(session, BindingId::new(1)), values, -1)],
            },
            Command::Drop(Dataflow::Node(node)),
            Command::EndSession { session },
        ]
    );
}

#[test]
fn a_failed_node_drops_its_readers_and_a_define_builds_it_again() {
    let mut c = started();
    let session = open(&mut c);
    c.request(
        session,
        ControlRequest::Define {
            request: RequestId::new(1),
            plan: view(),
            name: Some("big".into()),
        },
    );
    let Some(Command::Build { node: base, .. }) = commands(&c.take_outputs()).pop() else {
        panic!("a build command");
    };
    report(
        &mut c,
        Report::NodeBuilt {
            node: base,
            worker: 0,
            result: Ok(node_schema(Vec::new())),
        },
    );
    c.take_outputs();
    let reader = define(
        &mut c,
        session,
        Plan::new("r", source("big").select([col("id")])),
    );
    report(
        &mut c,
        Report::Failed {
            node: base,
            worker: 3,
            reason: "bad row".into(),
        },
    );
    let out = c.take_outputs();
    let failed: Vec<NodeId> = events(&out, session)
        .iter()
        .filter_map(|e| match e {
            ControlEvent::Failed { node, .. } => Some(*node),
            _ => None,
        })
        .collect();
    assert_eq!(failed, [reader, base], "the reader fails first");
    assert_eq!(
        commands(&out),
        [
            Command::Drop(Dataflow::Node(reader)),
            Command::Drop(Dataflow::Node(base))
        ]
    );
    // A second report of the same failure does nothing.
    report(
        &mut c,
        Report::Failed {
            node: base,
            worker: 0,
            reason: "bad row".into(),
        },
    );
    assert!(c.take_outputs().is_empty());
    // The coordinator does not remember the failure, so a define of the same plan builds a
    // new node. Its name is free again.
    c.request(
        session,
        ControlRequest::Define {
            request: RequestId::new(9),
            plan: view(),
            name: Some("big".into()),
        },
    );
    let out = c.take_outputs();
    assert!(events(&out, session).is_empty());
    assert!(matches!(
        commands(&out).as_slice(),
        [Command::Build { node, .. }] if *node != base
    ));
}

#[test]
fn a_worker_group_that_leaves_ends_the_generation_and_its_sessions() {
    let mut c = started();
    let session = open(&mut c);
    define(&mut c, session, view());
    c.leave(GroupId::new(1));
    let out = c.take_outputs();
    assert_eq!(
        out,
        [
            Output::Group(
                GroupId::new(0),
                ToGroup::Stop {
                    generation: Generation::new(0)
                }
            ),
            Output::EndSession(session, "worker group 1 left the cluster".into()),
        ]
    );
    assert_eq!(c.generation(), None);
    // When the worker group joins again, the next generation starts with the sources alone,
    // and its commands count from 0.
    c.join(member(1, 2)).expect("joins");
    c.take_outputs();
    assert_eq!(c.generation(), Some(Generation::new(1)));
    let session = open(&mut c);
    c.request(
        session,
        ControlRequest::Define {
            request: RequestId::new(1),
            plan: view(),
            name: None,
        },
    );
    let out = c.take_outputs();
    assert!(matches!(
        out.as_slice(),
        [Output::Group(_, ToGroup::Command { seq: 0, command: Command::Build { node, .. } })]
            if *node == NodeId::new(1)
    ));
}

#[test]
fn the_coordinator_is_the_dictionary_authority() {
    let mut c = started();
    let intern = |c: &mut Coordinator, group: u32, request: u64, text: &[u8]| {
        c.from_group(
            GroupId::new(group),
            FromGroup::Intern {
                request: RequestId::new(request),
                dictionary: REGIONS,
                text: text.into(),
            },
        );
        match c.take_outputs().as_slice() {
            [Output::Group(g, ToGroup::Interned { request: r, result })] => {
                assert_eq!((*g, *r), (GroupId::new(group), RequestId::new(request)));
                result.clone().expect("the dictionary interns")
            }
            other => panic!("one answer, not {other:?}"),
        }
    };
    let east = intern(&mut c, 0, 1, b"east");
    let west = intern(&mut c, 1, 2, b"west");
    assert_ne!(east, west);
    assert_eq!(intern(&mut c, 1, 3, b"east"), east);
    c.from_group(
        GroupId::new(1),
        FromGroup::Lookup {
            request: RequestId::new(4),
            dictionary: REGIONS,
            id: west,
        },
    );
    assert!(matches!(
        c.take_outputs().as_slice(),
        [Output::Group(_, ToGroup::LookedUp { text: Some(t), .. })] if &**t == b"west"
    ));
    c.from_group(
        GroupId::new(0),
        FromGroup::Intern {
            request: RequestId::new(5),
            dictionary: DictionaryId::new(42),
            text: b"x".as_slice().into(),
        },
    );
    assert!(matches!(
        c.take_outputs().as_slice(),
        [Output::Group(_, ToGroup::Interned { result: Err(_), .. })]
    ));
}

#[test]
fn measures_add_up_over_workers() {
    let mut c = started();
    let session = open(&mut c);
    let node = define(&mut c, session, view());
    let source = NodeId::new(0);
    for (worker, busy) in [(0, 3), (2, 5)] {
        let measure = Measure {
            busy: Duration::from_millis(busy),
            records: 10,
        };
        report(
            &mut c,
            Report::Measured {
                worker,
                nodes: vec![(source, measure), (node, measure)],
            },
        );
    }
    let all = c.measures();
    assert_eq!(all[0].node, source, "a base node has measures too");
    assert_eq!(all[0].records, 20);
    let m = &all[1];
    assert_eq!(m.node, node);
    assert_eq!(m.busy, Duration::from_millis(8));
    assert_eq!(m.busiest, Duration::from_millis(5));
    assert_eq!(m.records, 20);
    for worker in 0..4 {
        report(&mut c, Report::Done { worker, time: 6 });
    }
    assert_eq!(c.time(), 7);
}

#[test]
fn the_catalog_lists_sources_and_built_published_nodes() {
    let mut c = started();
    let session = open(&mut c);
    c.request(
        session,
        ControlRequest::Define {
            request: RequestId::new(1),
            plan: view(),
            name: Some("big".into()),
        },
    );
    let Some(Command::Build { node, .. }) = commands(&c.take_outputs()).pop() else {
        panic!("a build command");
    };
    let list = |c: &mut Coordinator| {
        c.request(
            session,
            ControlRequest::List {
                request: RequestId::new(2),
            },
        );
        match events(&c.take_outputs(), session).as_slice() {
            [ControlEvent::Catalog { nodes, .. }] => nodes
                .iter()
                .map(|n| (n.name.clone(), n.node))
                .collect::<Vec<_>>(),
            other => panic!("a catalog, not {other:?}"),
        }
    };
    // A published node that no worker has built yet has no schema, so it is not listed.
    assert_eq!(list(&mut c), [("orders".to_string(), NodeId::new(0))]);
    report(
        &mut c,
        Report::NodeBuilt {
            node,
            worker: 0,
            result: Ok(node_schema(Vec::new())),
        },
    );
    c.take_outputs();
    assert_eq!(
        list(&mut c),
        [
            ("big".to_string(), node),
            ("orders".to_string(), NodeId::new(0))
        ]
    );
}

#[test]
fn a_session_subscribes_to_a_node_once() {
    let mut c = started();
    let session = open(&mut c);
    let node = define(&mut c, session, view());
    let subscribe = |c: &mut Coordinator, export| {
        c.request(
            session,
            ControlRequest::Subscribe {
                node,
                export: ExportId::new(export),
            },
        );
        c.take_outputs()
    };
    assert_eq!(commands(&subscribe(&mut c, 1)).len(), 1);
    let out = subscribe(&mut c, 2);
    assert!(commands(&out).is_empty());
    assert!(matches!(
        events(&out, session).as_slice(),
        [ControlEvent::Error { .. }]
    ));
    let out = subscribe(&mut c, 1 << 32);
    assert!(commands(&out).is_empty());
    assert!(matches!(
        events(&out, session).as_slice(),
        [ControlEvent::Error { .. }]
    ));
    // After an unsubscribe, a new export ID subscribes again.
    c.request(session, ControlRequest::Unsubscribe { node });
    c.take_outputs();
    assert_eq!(commands(&subscribe(&mut c, 2)).len(), 1);
}

#[test]
fn a_plan_that_only_reads_a_node_is_that_node() {
    let mut c = started();
    let session = open(&mut c);
    let node = define(&mut c, session, with_min());
    // Publish the node with parameters, which no plan can read.
    c.request(
        session,
        ControlRequest::Define {
            request: RequestId::new(2),
            plan: with_min(),
            name: Some("pages".into()),
        },
    );
    c.take_outputs();
    let read = |c: &mut Coordinator, name: &str, publish: Option<&str>| {
        c.request(
            session,
            ControlRequest::Define {
                request: RequestId::new(3),
                plan: Plan::new("read", source(name)),
                name: publish.map(Into::into),
            },
        );
        let out = c.take_outputs();
        assert!(commands(&out).is_empty(), "nothing is built");
        events(&out, session)
    };
    assert!(matches!(
        read(&mut c, "pages", None).as_slice(),
        [ControlEvent::Defined { node: n, schema, .. }] if *n == node && schema.bound
    ));
    assert!(matches!(
        read(&mut c, "orders", Some("orders")).as_slice(),
        [ControlEvent::Defined { node: n, .. }] if *n == NodeId::new(0)
    ));
    assert!(matches!(
        read(&mut c, "orders", Some("copy")).as_slice(),
        [ControlEvent::Rejected { .. }]
    ));
}

#[test]
fn a_generation_that_lost_its_workers_starts_again() {
    let mut c = started();
    let session = open(&mut c);
    // A report of an older generation changes nothing.
    c.from_group(
        GroupId::new(1),
        FromGroup::Ended {
            generation: Generation::new(5),
            reason: "old".into(),
        },
    );
    assert!(c.take_outputs().is_empty());
    c.from_group(
        GroupId::new(1),
        FromGroup::Ended {
            generation: Generation::new(0),
            reason: "a peer is gone".into(),
        },
    );
    let out = c.take_outputs();
    let stops = out
        .iter()
        .filter(|o| matches!(o, Output::Group(_, ToGroup::Stop { .. })))
        .count();
    let starts = out
        .iter()
        .filter(|o| {
            matches!(
                o,
                Output::Group(_, ToGroup::Start { generation, .. }) if *generation == Generation::new(1)
            )
        })
        .count();
    assert_eq!(
        (stops, starts),
        (2, 2),
        "every group stops and starts again"
    );
    assert!(out.contains(&Output::EndSession(
        session,
        "the workers of worker group 1 stopped: a peer is gone".into()
    )));
    assert_eq!(c.generation(), Some(Generation::new(1)));
}
