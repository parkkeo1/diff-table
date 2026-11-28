use std::thread::JoinHandle;
use std::time::Duration;

use diff_table_compute::base::BaseNodes;
use diff_table_link::channel::{self, LinkEnd, RowClient};
use diff_table_link::{
    FromGroup, Generation, GroupId, Member, OutboxConfig, RowHello, SessionId, ToGroup,
};

use super::{GroupConfig, GroupError, GroupHandle, spawn};

/// The time after which a link that did not close counts as open.
const WAIT: Duration = Duration::from_millis(200);

/// A group of one worker with no base nodes, and the coordinator's end of its cluster link.
struct Started {
    group: GroupHandle,
    thread: JoinHandle<Result<(), GroupError>>,
    coordinator: LinkEnd<ToGroup, FromGroup>,
    /// The member that the group sent when it joined.
    member: Member,
}

fn start() -> Started {
    let (cluster, coordinator) = channel::unbounded();
    let config = GroupConfig {
        group: GroupId::new(0),
        workers: 1,
        row_address: "test".into(),
        timely: None,
        outbox: OutboxConfig::default(),
    };
    let (group, thread) = spawn(config, BaseNodes::new(), cluster).expect("the group starts");
    let Ok(FromGroup::Join(member)) = coordinator.recv() else {
        panic!("the group joins first");
    };
    Started {
        group,
        thread,
        coordinator,
        member,
    }
}

impl Started {
    fn stop(self) {
        self.group.stop();
        self.thread.join().expect("no panic").expect("no error");
    }
}

/// Gives the group a row link of `generation`, and returns the view server's end.
fn attach(group: &GroupHandle, generation: u64) -> RowClient {
    let (client, server) = channel::bounded(4);
    let hello = RowHello {
        session: SessionId::new(1),
        generation: Generation::new(generation),
    };
    assert!(group.attach(hello, server));
    client
}

fn is_open(link: &RowClient) -> bool {
    link.receiver().recv_timeout(WAIT) == Err(flume::RecvTimeoutError::Timeout)
}

#[test]
fn a_row_link_that_comes_before_its_generation_waits_for_it() {
    let g = start();
    let link = attach(&g.group, 1);
    assert!(is_open(&link), "the group holds the link");

    g.coordinator
        .send(ToGroup::Start {
            generation: Generation::new(1),
            members: vec![g.member.clone()],
            tick: Duration::from_millis(2),
        })
        .expect("the group listens");
    assert!(
        is_open(&link),
        "the workers of the generation have the link"
    );

    // A link of an earlier generation closes at once.
    let old = attach(&g.group, 0);
    assert_eq!(old.recv(), Err(flume::RecvError::Disconnected));

    g.coordinator
        .send(ToGroup::Stop {
            generation: Generation::new(1),
        })
        .expect("the group listens");
    assert_eq!(link.recv(), Err(flume::RecvError::Disconnected));
    g.stop();
}

#[test]
fn a_stop_closes_the_early_links_of_its_generation() {
    let g = start();
    let link = attach(&g.group, 1);
    g.coordinator
        .send(ToGroup::Stop {
            generation: Generation::new(1),
        })
        .expect("the group listens");
    assert_eq!(link.recv(), Err(flume::RecvError::Disconnected));
    g.stop();
}
