use std::net::TcpListener;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use super::*;
use crate::link::batch::BatchBuilder;
use crate::link::control::{ControlEvent, ControlRequest};
use crate::link::ids::{ExportId, SessionId};
use crate::link::rows::{RowHello, RowMessage};

/// Listens on a free port, and accepts one connection with the build `build` on a thread.
fn listen(build: &'static str) -> (String, JoinHandle<Result<Accepted, TcpError>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("an address").to_string();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().expect("a connection");
        accept(stream, build)
    });
    (address, server)
}

#[test]
fn messages_cross_a_connection_in_both_directions() {
    let (address, server) = listen("b1");
    let client = connect::<ControlRequest, ControlEvent>(&address, LinkKind::Control, "b1", None)
        .expect("a link");
    let accepted = server.join().expect("no panic").expect("a handshake");
    assert_eq!(accepted.link(), LinkKind::Control);
    let server = accepted
        .into_link::<ControlEvent, ControlRequest>(None)
        .expect("threads");

    for i in 0..100 {
        client
            .send(ControlRequest::Open {
                view_server: format!("vs-{i}"),
            })
            .expect("open");
    }
    for i in 0..100 {
        let request = server.recv().expect("a request");
        assert_eq!(
            request,
            ControlRequest::Open {
                view_server: format!("vs-{i}")
            },
            "the messages keep their order"
        );
    }
    server
        .send(ControlEvent::Error {
            reason: "done".into(),
        })
        .expect("open");
    assert!(matches!(
        client.recv().expect("an event"),
        ControlEvent::Error { .. }
    ));
}

#[test]
fn row_batches_cross_a_connection() {
    let (address, server) = listen("b1");
    let client =
        connect::<RowHello, RowMessage>(&address, LinkKind::Rows, "b1", Some(4)).expect("a link");
    let server = server
        .join()
        .expect("no panic")
        .expect("a handshake")
        .into_link::<RowMessage, RowHello>(Some(4))
        .expect("threads");

    let mut b = BatchBuilder::new();
    for i in 0u64..1000 {
        b.push(&i.to_be_bytes(), b"row", i, 1);
    }
    let batch = b.finish();
    server
        .send(RowMessage::Rows {
            export: ExportId::new(7),
            batch: batch.clone(),
        })
        .expect("open");
    let RowMessage::Rows { export, batch: got } = client.recv().expect("a message") else {
        panic!("rows");
    };
    assert_eq!(export, ExportId::new(7));
    assert!(got.iter().eq(batch.iter()));
    client
        .send(RowHello {
            session: SessionId::new(1),
            generation: crate::link::ids::Generation::new(2),
        })
        .expect("open");
    assert_eq!(server.recv().expect("a hello").session, SessionId::new(1));
}

#[test]
fn another_build_fails_at_both_ends() {
    let (address, server) = listen("b2");
    let err = connect::<ControlRequest, ControlEvent>(&address, LinkKind::Control, "b1", None)
        .expect_err("another build");
    assert!(matches!(
        err,
        TcpError::Handshake(HandshakeError::Mismatch { .. })
    ));
    let err = server.join().expect("no panic").expect_err("another build");
    assert!(matches!(
        err,
        TcpError::Handshake(HandshakeError::Mismatch { .. })
    ));
}

#[test]
fn a_dropped_end_closes_the_other_end() {
    let (address, server) = listen("b1");
    let client = connect::<ControlRequest, ControlEvent>(&address, LinkKind::Control, "b1", None)
        .expect("a link");
    let server = server
        .join()
        .expect("no panic")
        .expect("a handshake")
        .into_link::<ControlEvent, ControlRequest>(None)
        .expect("threads");
    drop(client);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match server.receiver().recv_timeout(Duration::from_millis(100)) {
            Err(flume::RecvTimeoutError::Disconnected) => break,
            Err(flume::RecvTimeoutError::Timeout) => {
                assert!(std::time::Instant::now() < deadline, "the link stays open");
            }
            Ok(message) => panic!("an unexpected message: {message:?}"),
        }
    }
}
