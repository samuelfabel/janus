//! Synchronous [`ReplicationSink`] that forwards records over a dedicated TCP writer thread.
//!
//! On connect the sink completes a Hello / Sync handshake: the replica announces
//! `(epoch, offset)`; the primary replies PARTIAL or FULL and may stream a
//! backlog delta before returning. A reader thread tracks peer Ack frames.

use std::{
    io::{self, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{self, SyncSender},
        Arc, Mutex,
    },
    thread,
    time::Duration,
};

use janus_kernel::replication::{ReplicationRecord, ReplicationSink};

use crate::{
    backlog::{ReplicationBacklog, SyncDecision},
    framing::{self, Frame, SyncMode, MAX_FRAME_LEN},
};

enum Job {
    Record {
        record: ReplicationRecord,
        ack: SyncSender<Result<(), ()>>,
    },
    Snapshot {
        bytes: Vec<u8>,
        ack: SyncSender<Result<(), ()>>,
    },
    Shutdown,
}

/// Result of connecting and negotiating sync with a replica peer.
pub struct ConnectedSink {
    /// Sink ready for `replicate` / `send_snapshot`.
    pub sink: TcpReplicationSink,
    /// Whether the caller must still send a domain snapshot (FULL).
    pub decision: SyncDecision,
}

/// Primary-side sink: encodes each record and writes it to a peer over TCP.
///
/// I/O runs on a dedicated OS thread so `replicate` / `send_snapshot` can block
/// safely when the Kernel is invoked from a Tokio worker. A failed write or a
/// dropped peer returns `Err(())`, matching Kernel `ERR replication failed`
/// semantics (local mutation is not rolled back).
///
/// Each successful `replicate` first appends to the shared [`ReplicationBacklog`]
/// (monotonic offset), then writes the frame. Peer Ack frames update
/// [`TcpReplicationSink::acked_offset`].
pub struct TcpReplicationSink {
    tx: SyncSender<Job>,
    backlog: Arc<Mutex<ReplicationBacklog>>,
    acked_offset: Arc<AtomicU64>,
    decision: SyncDecision,
}

impl TcpReplicationSink {
    /// Connect with a default backlog and complete the Hello / Sync handshake.
    pub fn connect(addr: impl ToSocketAddrs) -> io::Result<ConnectedSink> {
        Self::connect_with_backlog(addr, Arc::new(Mutex::new(ReplicationBacklog::default())))
    }

    /// Connect using a shared backlog (composition / tests).
    pub fn connect_with_backlog(
        addr: impl ToSocketAddrs,
        backlog: Arc<Mutex<ReplicationBacklog>>,
    ) -> io::Result<ConnectedSink> {
        let acked = Arc::new(AtomicU64::new(0));
        Self::connect_with_backlog_and_ack(addr, backlog, acked)
    }

    /// Connect using a shared backlog and a stable Ack counter (reconnect / WAIT).
    ///
    /// `acked_offset` is reset to the peer's Hello offset, then advanced by Ack
    /// frames on this connection so [`crate::PeerProgressRegistry`] keeps one
    /// handle across primary redials.
    pub fn connect_with_backlog_and_ack(
        addr: impl ToSocketAddrs,
        backlog: Arc<Mutex<ReplicationBacklog>>,
        acked_offset: Arc<AtomicU64>,
    ) -> io::Result<ConnectedSink> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;

        let hello = read_frame_blocking(&stream)?;
        let (peer_epoch, peer_offset) = match hello {
            Frame::Hello { epoch, offset } => (epoch, offset),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected Hello frame from replica",
                ));
            }
        };

        let (decision, epoch, tip, delta) = {
            let guard = backlog.lock().expect("backlog mutex");
            let decision = guard.decide_sync(peer_epoch, peer_offset);
            let epoch = guard.epoch();
            let tip = guard.tip_offset();
            let delta = if decision == SyncDecision::Partial {
                guard.records_after(peer_offset)
            } else {
                Vec::new()
            };
            (decision, epoch, tip, delta)
        };

        let mode = match decision {
            SyncDecision::Partial => SyncMode::Partial,
            SyncDecision::Full => SyncMode::Full,
        };
        write_frame_blocking(
            &stream,
            &Frame::Sync {
                mode,
                epoch,
                offset: tip,
            },
        )?;

        if decision == SyncDecision::Partial {
            for (_off, record) in &delta {
                write_frame_blocking(&stream, &Frame::Record(record.clone()))?;
            }
        }

        acked_offset.store(peer_offset, Ordering::SeqCst);
        let reader = stream.try_clone()?;
        let acked_for_reader = Arc::clone(&acked_offset);
        thread::Builder::new()
            .name("janus-replica-ack".into())
            .spawn(move || {
                let mut reader = reader;
                loop {
                    match read_frame_blocking(&mut reader) {
                        Ok(Frame::Ack { offset }) => {
                            acked_for_reader.fetch_max(offset, Ordering::SeqCst);
                        }
                        Ok(_) => {
                            // Unexpected primary→replica frame on the reverse path: ignore.
                        }
                        Err(_) => break,
                    }
                }
            })?;

        let (tx, rx) = mpsc::sync_channel::<Job>(16);
        thread::Builder::new()
            .name("janus-replica-sink".into())
            .spawn(move || {
                let mut stream = stream;
                while let Ok(job) = rx.recv() {
                    match job {
                        Job::Shutdown => break,
                        Job::Record { record, ack } => {
                            let frame = framing::encode(&record);
                            let result = stream
                                .write_all(&frame)
                                .and_then(|_| stream.flush())
                                .map_err(|_| ());
                            let failed = result.is_err();
                            let _ = ack.send(result);
                            if failed {
                                break;
                            }
                        }
                        Job::Snapshot { bytes, ack } => {
                            let frame = framing::encode_snapshot(&bytes);
                            let result = stream
                                .write_all(&frame)
                                .and_then(|_| stream.flush())
                                .map_err(|_| ());
                            let failed = result.is_err();
                            let _ = ack.send(result);
                            if failed {
                                break;
                            }
                        }
                    }
                }
            })?;

        Ok(ConnectedSink {
            sink: Self {
                tx,
                backlog,
                acked_offset,
                decision,
            },
            decision,
        })
    }

    /// Shared backlog used by this sink.
    pub fn backlog(&self) -> Arc<Mutex<ReplicationBacklog>> {
        Arc::clone(&self.backlog)
    }

    /// Highest offset the peer has Ack'd on this connection.
    pub fn acked_offset(&self) -> u64 {
        self.acked_offset.load(Ordering::SeqCst)
    }

    /// Shared Ack counter for [`crate::PeerProgressRegistry`] / client `WAIT`.
    pub fn acked_offset_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.acked_offset)
    }

    /// Sync decision negotiated at connect time.
    pub fn decision(&self) -> SyncDecision {
        self.decision
    }
}

impl ReplicationSink for TcpReplicationSink {
    fn replicate(&mut self, record: &ReplicationRecord) -> Result<(), ()> {
        {
            let mut guard = self.backlog.lock().map_err(|_| ())?;
            let _offset = guard.push(record.clone());
        }
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.tx
            .send(Job::Record {
                record: record.clone(),
                ack: ack_tx,
            })
            .map_err(|_| ())?;
        ack_rx.recv().map_err(|_| ())?
    }

    fn send_snapshot(&mut self, bytes: &[u8]) -> Result<(), ()> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.tx
            .send(Job::Snapshot {
                bytes: bytes.to_vec(),
                ack: ack_tx,
            })
            .map_err(|_| ())?;
        ack_rx.recv().map_err(|_| ())?
    }
}

impl Drop for TcpReplicationSink {
    fn drop(&mut self) {
        let _ = self.tx.send(Job::Shutdown);
    }
}

/// Sink that always fails — useful for composition tests of peer-down behavior.
#[derive(Debug, Default)]
pub struct FailingTcpReplicationSink;

impl ReplicationSink for FailingTcpReplicationSink {
    fn replicate(&mut self, _record: &ReplicationRecord) -> Result<(), ()> {
        Err(())
    }

    fn send_snapshot(&mut self, _bytes: &[u8]) -> Result<(), ()> {
        Err(())
    }
}

fn write_frame_blocking(mut stream: &TcpStream, frame: &Frame) -> io::Result<()> {
    let bytes = framing::encode_frame(frame);
    stream.write_all(&bytes)?;
    stream.flush()?;
    Ok(())
}

fn read_frame_blocking(mut stream: impl Read) -> io::Result<Frame> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "replica frame too large",
        ));
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload)?;
    framing::decode_payload(&payload).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("replica frame decode: {err:?}"),
        )
    })
}
