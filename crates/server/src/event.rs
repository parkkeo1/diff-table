//! Converts the events of a view server to the messages of the client protocol.

use bytes::Bytes;
use diff_table::link::{NodeSchema, Time};
use diff_table::view::arrow::{EncodeError, PART_BYTES};
use diff_table::view::{Change, ClientEvent, ViewportUpdate};
use diff_table_api::proto::diff_table::v1 as pb;

use pb::session_event::Event;

fn event(event: Event) -> pb::SessionEvent {
    pb::SessionEvent {
        event: Some(event),
        ..Default::default()
    }
}

/// The first event of a session.
pub(crate) fn opened(session: u64, address: &str) -> pb::SessionEvent {
    event(Event::Opened(Box::new(pb::Opened {
        session,
        address: address.to_owned(),
        ..Default::default()
    })))
}

/// Returns true if the event has rows to encode, which can take long.
pub(crate) fn has_rows(event: &ClientEvent) -> bool {
    matches!(event, ClientEvent::Update { .. })
}

/// Converts an event to its messages, in order. An update encodes its rows, so call this
/// where blocking is allowed. The error is the one of the rows that do not encode.
pub(crate) fn messages(e: ClientEvent, out: &mut Vec<pb::SessionEvent>) -> Result<(), String> {
    let message = match e {
        ClientEvent::Status { live } => Event::Status(Box::new(pb::Status {
            live,
            ..Default::default()
        })),
        ClientEvent::Catalog { request, nodes } => Event::Catalog(Box::new(pb::Catalog {
            request,
            nodes: nodes
                .into_iter()
                .map(|n| pb::CatalogNode {
                    name: n.name,
                    schema: Some(schema(n.schema)).into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })),
        ClientEvent::Defined {
            request,
            node,
            name,
            schema: s,
        } => Event::Defined(Box::new(pb::Defined {
            request,
            node: node.get(),
            name,
            schema: Some(schema(s)).into(),
            ..Default::default()
        })),
        ClientEvent::Error {
            request,
            viewport,
            message,
        } => Event::Error(Box::new(pb::Error {
            request,
            viewport: viewport.map(|v| v.get()),
            message,
            ..Default::default()
        })),
        ClientEvent::Failed { node, reason } => Event::Failed(Box::new(pb::Failed {
            node: node.get(),
            reason,
            ..Default::default()
        })),
        ClientEvent::Update { time, viewports } => {
            return update(time, &viewports, out)
                .map_err(|e: &EncodeError| format!("rows do not encode: {e}"));
        }
    };
    out.push(event(message));
    Ok(())
}

fn schema(schema: NodeSchema) -> pb::NodeSchema {
    pb::NodeSchema {
        fields: schema
            .columns
            .columns()
            .iter()
            .map(|c| c.field.clone().into())
            .collect(),
        ordered: schema.ordered,
        params: schema.params.into_iter().map(pb::ParamDef::from).collect(),
        ..Default::default()
    }
}

/// Converts an update to the parts of each viewport, and then a tick.
fn update<'a>(
    time: Time,
    viewports: &'a [ViewportUpdate],
    out: &mut Vec<pb::SessionEvent>,
) -> Result<(), &'a EncodeError> {
    for update in viewports {
        let (snapshot, removed, rows) = match &update.change {
            Change::Snapshot(rows) => (true, &[][..], rows.parts()?),
            Change::Diff { remove, upsert } => (false, remove.parts()?, upsert.parts()?),
        };
        let mut params = update.params.as_ref().map(|values| pb::Params {
            values: values.iter().cloned().map(pb::Literal::from).collect(),
            ..Default::default()
        });
        for (i, (removed, rows)) in pack(removed, rows).into_iter().enumerate() {
            out.push(event(Event::Change(Box::new(pb::Change {
                viewport: update.viewport.get(),
                params: params.take().into(),
                snapshot: snapshot && i == 0,
                removed,
                rows,
                ..Default::default()
            }))));
        }
    }
    out.push(event(Event::Tick(Box::new(pb::Tick {
        time,
        ..Default::default()
    }))));
    Ok(())
}

/// Puts the parts of a change into messages, each a part of keys and a part of rows. The keys
/// come first. The last part of keys shares a message with the first part of rows if both fit
/// in [`PART_BYTES`]. A change with no parts still has one message, so that a client sees an
/// empty snapshot or new parameter values.
fn pack(removed: &[Bytes], rows: &[Bytes]) -> Vec<(Bytes, Bytes)> {
    let mut messages: Vec<(Bytes, Bytes)> = removed
        .iter()
        .map(|keys| (keys.clone(), Bytes::new()))
        .collect();
    for part in rows {
        match messages.last_mut() {
            Some((keys, rows)) if rows.is_empty() && keys.len() + part.len() <= PART_BYTES => {
                *rows = part.clone();
            }
            _ => messages.push((Bytes::new(), part.clone())),
        }
    }
    if messages.is_empty() {
        messages.push((Bytes::new(), Bytes::new()));
    }
    messages
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(len: usize) -> Bytes {
        Bytes::from(vec![0; len])
    }

    fn sizes(messages: &[(Bytes, Bytes)]) -> Vec<(usize, usize)> {
        messages.iter().map(|(k, r)| (k.len(), r.len())).collect()
    }

    #[test]
    fn small_parts_share_one_message() {
        assert_eq!(sizes(&pack(&[part(10)], &[part(20)])), [(10, 20)]);
        assert_eq!(sizes(&pack(&[], &[])), [(0, 0)]);
    }

    #[test]
    fn large_parts_get_their_own_messages() {
        let big = PART_BYTES - 20;
        assert_eq!(
            sizes(&pack(&[part(big), part(10)], &[part(big), part(10)])),
            [(big, 0), (10, big), (0, 10)]
        );
    }
}
