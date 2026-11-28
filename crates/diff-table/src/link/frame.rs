//! Frames: the bytes of messages on a connection between two processes.
//!
//! Each frame is a 4-byte little-endian length and then that many bytes. The first frame in each
//! direction is a [`Hello`]. This module does no I/O. A transport writes the frames that
//! [`write_frame`] makes, and it gives the bytes that it reads to a [`FrameReader`].

use std::sync::Arc;

use crate::data::DictionaryId;
use bytes::{Buf, Bytes, BytesMut};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::link::batch::{BatchError, FlatBatch};
use crate::link::cluster::{FromGroup, ToGroup};
use crate::link::control::{ControlEvent, ControlRequest};
use crate::link::ids::{ExportId, Time};
use crate::link::rows::{RowHello, RowMessage};

/// The first bytes of every [`Hello`].
pub const MAGIC: [u8; 4] = *b"DTBL";

/// The version of the protocol. It changes when the frames or the handshake change.
pub const PROTOCOL_VERSION: u32 = 1;

/// The size of the length at the start of each frame.
const LEN: usize = 4;

/// The kind of link that a connection carries. The end that connects names it in its hello,
/// so one listener can accept more than one kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum LinkKind {
    /// A control link, from a view server to the coordinator.
    Control,
    /// A cluster link, from a worker group to the coordinator.
    Cluster,
    /// A row link, from a view server to a worker group.
    Rows,
}

/// The first frame in each direction of a connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    magic: [u8; 4],
    version: u32,
    link: LinkKind,
    build: String,
}

impl Hello {
    /// Creates the hello of a process with the build `build`, for a link of the kind `link`.
    /// The build names the exact code of the process, such as its version and its commit.
    /// Every process of a cluster must have the same build.
    #[must_use]
    pub fn new(link: LinkKind, build: impl Into<String>) -> Self {
        Self {
            magic: MAGIC,
            version: PROTOCOL_VERSION,
            link,
            build: build.into(),
        }
    }

    /// Returns the kind of link.
    #[must_use]
    pub fn link(&self) -> LinkKind {
        self.link
    }

    /// Returns the build of the process.
    #[must_use]
    pub fn build(&self) -> &str {
        &self.build
    }

    /// Checks the hello of the other end against this one.
    ///
    /// # Errors
    ///
    /// Returns an error if the other end does not speak this protocol, or if it has another
    /// version or another build.
    pub fn check(&self, theirs: &Self) -> Result<(), HandshakeError> {
        if theirs.magic != MAGIC {
            return Err(HandshakeError::Protocol);
        }
        if theirs.version != self.version || theirs.build != self.build {
            return Err(HandshakeError::Mismatch {
                ours: format!("protocol {} build {}", self.version, self.build),
                theirs: format!("protocol {} build {}", theirs.version, theirs.build),
            });
        }
        Ok(())
    }
}

/// The error of [`Hello::check`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum HandshakeError {
    /// The other end does not speak this protocol.
    #[error("the other end does not speak the diff-table protocol")]
    Protocol,
    /// The other end has another version or another build.
    #[error("this process has {ours}, but the other end has {theirs}")]
    Mismatch {
        /// The version and build of this process.
        ours: String,
        /// The version and build of the other end.
        theirs: String,
    },
}

/// A message that can go in a frame.
pub trait Message: Sized {
    /// Appends the bytes of the message to `out`.
    fn encode(&self, out: &mut Vec<u8>);

    /// Reads a message from the bytes of one frame, with no length.
    ///
    /// # Errors
    ///
    /// Returns an error if the bytes are not a message of this type.
    fn decode(frame: Bytes) -> Result<Self, FrameError>;
}

fn encode_postcard<T: Serialize>(value: &T, out: &mut Vec<u8>) {
    // Writing to a `Vec` fails only for types that serde cannot encode, and our messages
    // have only plain data.
    *out = postcard::to_extend(value, std::mem::take(out))
        .expect("postcard encodes every message, because messages have only plain data");
}

fn decode_postcard<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, FrameError> {
    postcard::from_bytes(bytes).map_err(|e| FrameError::Decode(DecodeError(e)))
}

macro_rules! postcard_message {
    ($($t:ty),*) => {$(
        impl Message for $t {
            fn encode(&self, out: &mut Vec<u8>) {
                encode_postcard(self, out);
            }

            fn decode(frame: Bytes) -> Result<Self, FrameError> {
                decode_postcard(&frame)
            }
        }
    )*};
}

postcard_message!(
    Hello,
    ControlRequest,
    ControlEvent,
    FromGroup,
    ToGroup,
    RowHello
);

/// The body of a `Strings` row message.
type StringsBody = (DictionaryId, Vec<(u32, Arc<[u8]>)>);

/// The first byte of each kind of row message.
const STRINGS: u8 = 0;
const ROWS: u8 = 1;
const PROGRESS: u8 = 2;

/// A row message is a tag byte and then its body. The body of `Rows` is the export ID and then
/// the bytes of the batch, so a reader takes the batch as a slice of the frame, with no copy.
impl Message for RowMessage {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Strings {
                dictionary,
                entries,
            } => {
                out.push(STRINGS);
                encode_postcard(&(dictionary, entries), out);
            }
            Self::Rows { export, batch } => {
                out.push(ROWS);
                out.extend_from_slice(&export.get().to_le_bytes());
                out.extend_from_slice(batch.as_bytes());
            }
            Self::Progress { export, upto } => {
                out.push(PROGRESS);
                encode_postcard(&(export, upto), out);
            }
        }
    }

    fn decode(mut frame: Bytes) -> Result<Self, FrameError> {
        if frame.is_empty() {
            return Err(FrameError::Empty);
        }
        match frame.get_u8() {
            STRINGS => {
                let (dictionary, entries): StringsBody = decode_postcard(&frame)?;
                Ok(Self::Strings {
                    dictionary,
                    entries,
                })
            }
            ROWS => {
                if frame.len() < 8 {
                    return Err(FrameError::Batch(BatchError::Short));
                }
                let export = ExportId::new(frame.get_u64_le());
                let batch = FlatBatch::from_bytes(frame).map_err(FrameError::Batch)?;
                Ok(Self::Rows { export, batch })
            }
            PROGRESS => {
                let (export, upto): (ExportId, Time) = decode_postcard(&frame)?;
                Ok(Self::Progress { export, upto })
            }
            tag => Err(FrameError::Tag(tag)),
        }
    }
}

/// Appends one frame with the message `message` to `out`.
///
/// # Errors
///
/// Returns an error if the message is larger than `max` bytes. Then `out` is as it was.
pub fn write_frame<M: Message>(
    out: &mut Vec<u8>,
    message: &M,
    max: usize,
) -> Result<(), FrameError> {
    let start = out.len();
    out.extend_from_slice(&[0; LEN]);
    message.encode(out);
    let len = out.len() - start - LEN;
    match u32::try_from(len) {
        Ok(n) if len <= max => {
            out[start..start + LEN].copy_from_slice(&n.to_le_bytes());
            Ok(())
        }
        _ => {
            out.truncate(start);
            Err(FrameError::TooLarge { len, max })
        }
    }
}

/// Cuts the bytes of a connection into frames.
///
/// The transport reads bytes into [`FrameReader::buffer`], and then calls
/// [`FrameReader::next_frame`] until it returns `None`. Each frame is a slice of one buffer,
/// so a frame costs no copy.
#[derive(Debug)]
pub struct FrameReader {
    buf: BytesMut,
    max: usize,
}

impl FrameReader {
    /// Creates a reader that accepts frames of at most `max` bytes.
    #[must_use]
    pub fn new(max: usize) -> Self {
        Self {
            buf: BytesMut::new(),
            max,
        }
    }

    /// Changes the largest frame that the reader accepts to `max` bytes.
    pub fn set_max(&mut self, max: usize) {
        self.max = max;
    }

    /// Returns the buffer that the transport reads into.
    pub fn buffer(&mut self) -> &mut BytesMut {
        &mut self.buf
    }

    /// Returns the next whole frame, with no length, or `None` if the buffer has no whole
    /// frame yet.
    ///
    /// # Errors
    ///
    /// Returns an error if the length of the next frame is larger than the limit. Then the
    /// transport must close the connection.
    pub fn next_frame(&mut self) -> Result<Option<Bytes>, FrameError> {
        let Some(head) = self.buf.get(..LEN) else {
            return Ok(None);
        };
        let len = u32::from_le_bytes(head.try_into().expect("4 bytes")) as usize;
        if len > self.max {
            return Err(FrameError::TooLarge { len, max: self.max });
        }
        if self.buf.len() < LEN + len {
            // Make room for the rest of the frame, so the transport reads it in one buffer.
            self.buf.reserve(LEN + len - self.buf.len());
            return Ok(None);
        }
        self.buf.advance(LEN);
        Ok(Some(self.buf.split_to(len).freeze()))
    }
}

/// An error in the frames of a connection.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum FrameError {
    /// A frame is larger than the limit.
    #[error("a frame of {len} bytes is larger than the limit of {max} bytes")]
    TooLarge {
        /// The size of the frame.
        len: usize,
        /// The limit.
        max: usize,
    },
    /// A frame has no bytes, but its message needs some.
    #[error("the frame is empty")]
    Empty,
    /// A row message has an unknown tag.
    #[error("the row message has the unknown tag {0}")]
    Tag(u8),
    /// The bytes of a frame are not a message of the expected type.
    #[error("the frame is not a valid message")]
    Decode(#[source] DecodeError),
    /// A row message has a batch that is not valid.
    #[error("the frame has a batch that is not valid")]
    Batch(#[source] BatchError),
}

/// The cause of [`FrameError::Decode`].
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error(transparent)]
pub struct DecodeError(postcard::Error);

#[cfg(test)]
mod tests {
    use crate::plan::{Plan, source};

    use super::*;
    use crate::link::batch::BatchBuilder;
    use crate::link::ids::RequestId;

    fn round_trip<M: Message + PartialEq + std::fmt::Debug>(message: &M) {
        let mut out = Vec::new();
        write_frame(&mut out, message, 1 << 20).expect("small");
        let mut reader = FrameReader::new(1 << 20);
        // Give the reader one byte at a time, as a slow connection does.
        let mut frames = Vec::new();
        for b in &out {
            reader.buffer().extend_from_slice(&[*b]);
            while let Some(f) = reader.next_frame().expect("valid") {
                frames.push(f);
            }
        }
        assert_eq!(frames.len(), 1);
        assert_eq!(
            &M::decode(frames.pop().expect("a frame")).expect("decodes"),
            message
        );
    }

    #[test]
    fn messages_round_trip_through_frames() {
        round_trip(&Hello::new(LinkKind::Control, "1.0.0+abc"));
        round_trip(&ControlRequest::Define {
            request: RequestId::new(3),
            plan: Plan::new("v", source("orders")),
            name: Some("v".into()),
        });
        let mut b = BatchBuilder::new();
        b.push(b"key", b"row", 5, -1);
        round_trip(&RowMessage::Rows {
            export: ExportId::new(9),
            batch: b.finish(),
        });
        round_trip(&RowMessage::Strings {
            dictionary: DictionaryId::new(2),
            entries: vec![(0, Arc::from(&b"east"[..])), (1, Arc::from(&b"west"[..]))],
        });
        round_trip(&RowMessage::Progress {
            export: ExportId::new(9),
            upto: 12,
        });
    }

    #[test]
    fn a_reader_cuts_many_frames_from_one_read() {
        let mut out = Vec::new();
        for n in 0..3 {
            let m = RowMessage::Progress {
                export: ExportId::new(n),
                upto: n,
            };
            write_frame(&mut out, &m, 1024).expect("small");
        }
        let mut reader = FrameReader::new(1024);
        reader.buffer().extend_from_slice(&out);
        let mut got = Vec::new();
        while let Some(f) = reader.next_frame().expect("valid") {
            got.push(RowMessage::decode(f).expect("decodes"));
        }
        assert_eq!(got.len(), 3);
        assert_eq!(
            got[2],
            RowMessage::Progress {
                export: ExportId::new(2),
                upto: 2
            }
        );
    }

    #[test]
    fn large_frames_and_bad_bytes_are_errors() {
        let mut out = vec![1, 2];
        let big = Hello::new(LinkKind::Control, "x".repeat(100));
        assert!(matches!(
            write_frame(&mut out, &big, 10),
            Err(FrameError::TooLarge { max: 10, .. })
        ));
        assert_eq!(out, [1, 2], "a failed write leaves the buffer as it was");

        let mut reader = FrameReader::new(10);
        reader.buffer().extend_from_slice(&100u32.to_le_bytes());
        assert!(matches!(
            reader.next_frame(),
            Err(FrameError::TooLarge { .. })
        ));

        assert_eq!(RowMessage::decode(Bytes::new()), Err(FrameError::Empty));
        assert_eq!(
            RowMessage::decode(Bytes::from_static(&[9])),
            Err(FrameError::Tag(9))
        );
        assert!(matches!(
            RowMessage::decode(Bytes::from_static(&[ROWS, 1, 2])),
            Err(FrameError::Batch(_))
        ));
        assert!(matches!(
            ControlEvent::decode(Bytes::from_static(&[200, 200])),
            Err(FrameError::Decode(_))
        ));
    }

    #[test]
    fn the_handshake_rejects_other_builds() {
        let ours = Hello::new(LinkKind::Control, "1.0.0+abc");
        assert_eq!(
            ours.check(&Hello::new(LinkKind::Control, "1.0.0+abc")),
            Ok(())
        );
        let err = ours
            .check(&Hello::new(LinkKind::Control, "1.0.0+def"))
            .expect_err("another build");
        assert_eq!(
            err.to_string(),
            "this process has protocol 1 build 1.0.0+abc, but the other end has protocol 1 build 1.0.0+def"
        );
        let mut alien = Hello::new(LinkKind::Control, "1.0.0+abc");
        alien.magic = *b"HTTP";
        assert_eq!(ours.check(&alien), Err(HandshakeError::Protocol));
    }
}
