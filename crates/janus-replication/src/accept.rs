//! Replica-side Tokio accept loop for the dedicated replication channel.

use std::{
    io,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

use janus_kernel::{apply_bootstrap_snapshot, apply_replication_record, Kernel};
use janus_types::Response;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
};

use crate::{
    framing::{self, DecodeError, Frame, SyncMode, MAX_FRAME_LEN},
    progress::ReplicaProgress,
};

/// Accept replica-wire connections forever and apply framed messages to `kernel`.
///
/// Policy:
/// - On accept the replica sends Hello `(epoch, last_applied)` then waits for Sync.
/// - PARTIAL: apply record stream only (no snapshot).
/// - FULL: expect Snapshot, then records; adopt cut offset from Sync after import.
/// - After each successful apply the replica sends Ack with the new offset.
/// - A framing decode error closes that session (no Kernel panic).
/// - An invalid / truncated domain snapshot aborts bootstrap without applying
///   partial storage state (decode runs before `import_snapshot`).
/// - An apply that returns [`Response::Error`] closes that session.
///
/// One connection is handled per accepted socket; the primary opens a single
/// peer connection in this milestone.
pub async fn accept_loop(listener: TcpListener, kernel: Arc<Mutex<Kernel>>) -> io::Result<()> {
    let (_tx, rx) = watch::channel(false);
    let apply = Arc::new(AtomicBool::new(true));
    let progress = Arc::new(ReplicaProgress::new());
    accept_loop_until(listener, kernel, apply, progress, rx).await
}

/// Like [`accept_loop`], but stops accepting when `stop` becomes `true`.
///
/// While `apply_stream` is `false`, in-flight sessions stop applying frames
/// (promotion: stop following the old primary). Dropping the listener is not
/// required; the supervisor flips the flag and signals `stop`.
pub async fn accept_loop_until(
    listener: TcpListener,
    kernel: Arc<Mutex<Kernel>>,
    apply_stream: Arc<AtomicBool>,
    progress: Arc<ReplicaProgress>,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    loop {
        tokio::select! {
            _ = stop.changed() => {
                if *stop.borrow() {
                    apply_stream.store(false, Ordering::SeqCst);
                    return Ok(());
                }
            }
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                if !apply_stream.load(Ordering::SeqCst) {
                    return Ok(());
                }
                let kernel = Arc::clone(&kernel);
                let apply_stream = Arc::clone(&apply_stream);
                let progress = Arc::clone(&progress);
                tokio::spawn(async move {
                    let _ = session(stream, kernel, apply_stream, progress).await;
                });
            }
        }
    }
}

async fn session(
    mut stream: TcpStream,
    kernel: Arc<Mutex<Kernel>>,
    apply_stream: Arc<AtomicBool>,
    progress: Arc<ReplicaProgress>,
) -> io::Result<()> {
    let _ = stream.set_nodelay(true);

    let (epoch, offset) = progress.hello_pair();
    write_frame(&mut stream, &Frame::Hello { epoch, offset }).await?;

    let sync = match read_frame(&mut stream).await {
        Ok(frame) => frame,
        Err(ReadError::Io(err)) if err.kind() == io::ErrorKind::UnexpectedEof => {
            return Ok(());
        }
        Err(ReadError::Io(err)) => return Err(err),
        Err(ReadError::Decode(_)) => return Ok(()),
    };

    let (mode, sync_epoch, cut_offset) = match sync {
        Frame::Sync {
            mode,
            epoch,
            offset,
        } => (mode, epoch, offset),
        _ => return Ok(()),
    };

    let mut expect_snapshot = matches!(mode, SyncMode::Full);
    let mut adopted_full = false;

    loop {
        if !apply_stream.load(Ordering::SeqCst) {
            return Ok(());
        }
        let frame = match read_frame(&mut stream).await {
            Ok(frame) => frame,
            Err(ReadError::Io(err)) if err.kind() == io::ErrorKind::UnexpectedEof => {
                return Ok(());
            }
            Err(ReadError::Io(err)) => return Err(err),
            Err(ReadError::Decode(_)) => {
                return Ok(());
            }
        };
        if !apply_stream.load(Ordering::SeqCst) {
            return Ok(());
        }
        match frame {
            Frame::Snapshot(bytes) => {
                if !expect_snapshot {
                    return Ok(());
                }
                {
                    let mut guard = kernel.lock().expect("replica kernel mutex");
                    if apply_bootstrap_snapshot(&mut guard, &bytes).is_err() {
                        // Invalid snapshot: refuse bootstrap; leave storage untouched.
                        return Ok(());
                    }
                }
                progress.adopt_cut(sync_epoch, cut_offset);
                adopted_full = true;
                expect_snapshot = false;
                write_frame(
                    &mut stream,
                    &Frame::Ack {
                        offset: cut_offset,
                    },
                )
                .await?;
            }
            Frame::Record(record) => {
                if expect_snapshot && !adopted_full {
                    // FULL path must deliver Snapshot before records.
                    return Ok(());
                }
                let response = {
                    let mut guard = kernel.lock().expect("replica kernel mutex");
                    apply_replication_record(&mut guard, &record)
                };
                if matches!(response, Response::Error(_)) {
                    return Ok(());
                }
                if !adopted_full && matches!(mode, SyncMode::Partial) {
                    // Ensure epoch matches the sync reply on first partial record.
                    if progress.epoch() != sync_epoch {
                        progress.adopt_cut(sync_epoch, progress.last_applied());
                    }
                }
                let applied = progress.apply_next_record();
                write_frame(&mut stream, &Frame::Ack { offset: applied }).await?;
            }
            Frame::Hello { .. } | Frame::Sync { .. } | Frame::Ack { .. } => {
                // Unexpected on the primary→replica direction after handshake.
                return Ok(());
            }
        }
    }
}

enum ReadError {
    Io(io::Error),
    Decode(#[allow(dead_code)] DecodeError),
}

impl From<io::Error> for ReadError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

async fn write_frame(stream: &mut TcpStream, frame: &Frame) -> io::Result<()> {
    let bytes = framing::encode_frame(frame);
    stream.write_all(&bytes).await?;
    stream.flush().await?;
    Ok(())
}

async fn read_frame(stream: &mut TcpStream) -> Result<Frame, ReadError> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_FRAME_LEN {
        return Err(ReadError::Decode(DecodeError::TooLarge));
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await?;
    framing::decode_payload(&payload).map_err(ReadError::Decode)
}
