//! Composition root: pick the storage plugin, boot persistence, build the
//! Kernel and hand it to the TCP transport (and optional replica wire).

use std::{
    io,
    path::PathBuf,
    sync::{atomic::AtomicBool, Arc, Mutex},
};

use janus_http3::quic::Endpoint;
use janus_kernel::{replication::ReplicationSink, Kernel, SlotOwnership};
use janus_protocol::{HttpKvProtocol, RespProtocol, SlotEndpointMap};
use janus_replication::{
    PeerProgressRegistry, ReconnectPolicy, ReconnectingTcpReplicationSink, ReplicaProgress,
    ReplicationBacklog, SyncDecision,
};
use janus_serializer::RespSerializer;
use janus_storage::{
    store::{boot_load, FileSnapshotStore},
    wal::boot_wal,
    MemoryStorageEngine, StorageEngine,
};
#[cfg(feature = "capnp")]
use tokio::task::LocalSet;
use tokio::{net::TcpListener, sync::watch};

/// Default production storage plugin (`MemoryStorageEngine`).
///
/// Tests may substitute `BTreeStorageEngine` (or another implementor) by
/// building the Kernel directly.
pub fn build_storage() -> Box<dyn StorageEngine> {
    Box::new(MemoryStorageEngine::new())
}

/// Inject [`build_storage`] into the Kernel and boot the optional persistence.
///
/// `dbfile` and `wal` are mutually exclusive (checked by CLI). Corrupt WAL
/// fails with an I/O error.
pub fn build_kernel(dbfile: Option<PathBuf>, wal: Option<PathBuf>) -> io::Result<Kernel> {
    let mut engine = build_storage();
    match (dbfile, wal) {
        (Some(_), Some(_)) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "ERR conflicting persistence",
        )),
        (None, Some(path)) => {
            let writer = boot_wal(&path, engine.as_mut())
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
            Ok(Kernel::from_boxed_with_wal(engine, writer))
        }
        (Some(path), None) => {
            let store = FileSnapshotStore::new(path);
            boot_load(engine.as_mut(), &store)?;
            Ok(Kernel::from_boxed_with_store(engine, Box::new(store)))
        }
        (None, None) => Ok(Kernel::from_boxed(engine)),
    }
}

/// Build a primary Kernel that emits mutations to `sink` after local apply.
pub fn build_primary_kernel(
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    sink: Box<dyn ReplicationSink>,
) -> io::Result<Kernel> {
    Ok(build_kernel(dbfile, wal)?.with_replication(sink))
}

/// Connect a [`TcpReplicationSink`] to `replica_peer` and serve RESP forever.
pub async fn listen_primary(
    bind: &str,
    replica_peer: &str,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let listener = TcpListener::bind(bind).await?;
    serve_primary(listener, replica_peer, dbfile, wal).await
}

/// Serve RESP as a primary with a TCP replica sink already connecting to `replica_peer`.
///
/// On connect the primary completes Hello / Sync. **FULL** runs a domain
/// snapshot handoff (`bootstrap_replica`); **PARTIAL** streams only backlog
/// records beyond the replica's offset (no snapshot). Local SAVE / `--dbfile`
/// is not required for either path.
///
/// The primary **redials** `replica_peer` after channel loss (limited backoff).
/// The replica only accepts — it does not dial the primary.
pub async fn serve_primary(
    listener: TcpListener,
    replica_peer: &str,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    serve_primary_with_reconnect(
        listener,
        replica_peer,
        dbfile,
        wal,
        ReconnectPolicy::default(),
    )
    .await
}

/// Like [`serve_primary`], with an explicit [`ReconnectPolicy`] (harness / tests).
pub async fn serve_primary_with_reconnect(
    listener: TcpListener,
    replica_peer: &str,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    policy: ReconnectPolicy,
) -> io::Result<()> {
    let peer = replica_peer.to_string();
    let (sink, decision) = tokio::task::spawn_blocking(move || {
        let backlog = Arc::new(Mutex::new(ReplicationBacklog::default()));
        ReconnectingTcpReplicationSink::connect(peer, backlog, policy)
    })
    .await
    .map_err(|err| io::Error::new(io::ErrorKind::Other, err))??;
    let registry = Arc::new(PeerProgressRegistry::new(sink.backlog()));
    registry.register_peer(sink.acked_offset_handle());
    let mut primary =
        build_primary_kernel(dbfile, wal, Box::new(sink))?.with_replication_progress(registry);
    if decision == SyncDecision::Full {
        primary.bootstrap_replica().map_err(|_| {
            io::Error::new(io::ErrorKind::Other, "ERR replication bootstrap failed")
        })?;
    }
    let kernel = Arc::new(Mutex::new(primary));
    janus_transport::accept_loop(listener, kernel).await
}

/// Bind a primary RESP listener with configured slot ownership and endpoints.
pub async fn listen_primary_with_cluster_config(
    bind: &str,
    replica_peer: &str,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
) -> io::Result<()> {
    let listener = TcpListener::bind(bind).await?;
    serve_primary_with_cluster_config(listener, replica_peer, dbfile, wal, owned_slots, slot_map)
        .await
}

/// Serve primary RESP with runtime slot ownership and client endpoint settings.
pub async fn serve_primary_with_cluster_config(
    listener: TcpListener,
    replica_peer: &str,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
) -> io::Result<()> {
    let peer = replica_peer.to_string();
    let (sink, decision) = tokio::task::spawn_blocking(move || {
        let backlog = Arc::new(Mutex::new(ReplicationBacklog::default()));
        ReconnectingTcpReplicationSink::connect(peer, backlog, ReconnectPolicy::default())
    })
    .await
    .map_err(|err| io::Error::new(io::ErrorKind::Other, err))??;
    let registry = Arc::new(PeerProgressRegistry::new(sink.backlog()));
    registry.register_peer(sink.acked_offset_handle());
    let mut primary =
        build_primary_kernel(dbfile, wal, Box::new(sink))?.with_replication_progress(registry);
    if !owned_slots.is_full() {
        primary.set_owned_slots(owned_slots);
    }
    if decision == SyncDecision::Full {
        primary.bootstrap_replica().map_err(|_| {
            io::Error::new(io::ErrorKind::Other, "ERR replication bootstrap failed")
        })?;
    }
    let kernel = Arc::new(Mutex::new(primary));
    accept_resp_with_slot_map(listener, kernel, share_slot_map(slot_map)).await
}

/// Bind RESP and the replica channel; apply framed records on the replica Kernel.
pub async fn listen_replica(
    bind: &str,
    replica_bind: &str,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let resp_listener = TcpListener::bind(bind).await?;
    let replica_listener = TcpListener::bind(replica_bind).await?;
    serve_replica(resp_listener, replica_listener, dbfile, wal).await
}

/// Bind replica RESP and wire listeners with configured slot ownership and endpoints.
pub async fn listen_replica_with_cluster_config(
    bind: &str,
    replica_bind: &str,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
) -> io::Result<()> {
    let resp_listener = TcpListener::bind(bind).await?;
    let replica_listener = TcpListener::bind(replica_bind).await?;
    serve_replica_with_cluster_config(
        resp_listener,
        replica_listener,
        dbfile,
        wal,
        owned_slots,
        slot_map,
    )
    .await
}

/// Serve replica RESP and wire listeners with runtime slot configuration.
pub async fn serve_replica_with_cluster_config(
    resp_listener: TcpListener,
    replica_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
) -> io::Result<()> {
    let (_handles, fut) = serve_replica_ha_with_cluster_config(
        resp_listener,
        replica_listener,
        dbfile,
        wal,
        owned_slots,
        slot_map,
    )?;
    fut.await
}

/// Serve RESP for clients and accept the dedicated replica wire on separate sockets.
///
/// Client writes are denied until [`promote_ha_replica`] (or an equivalent
/// supervisor call) sets `accepts_writes`. Replica-wire apply still works.
pub async fn serve_replica(
    resp_listener: TcpListener,
    replica_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let (_handles, fut) = serve_replica_ha(resp_listener, replica_listener, dbfile, wal)?;
    fut.await
}

/// Handles for an HA-capable replica: stop stream apply and flip write role.
pub struct HaReplicaHandles {
    /// Shared Kernel (RESP + replica wire).
    pub kernel: Arc<Mutex<Kernel>>,
    /// When false, replica sessions stop applying remote frames.
    pub apply_stream: Arc<AtomicBool>,
    /// Signal the replica accept loop to exit (after promotion).
    pub stop_apply: watch::Sender<bool>,
    /// Last applied `(epoch, offset)` announced on Hello.
    pub progress: Arc<ReplicaProgress>,
    /// Backlog for the new primary after promotion (empty until promote / attach).
    pub backlog: Arc<Mutex<ReplicationBacklog>>,
}

/// Build a replica that can be promoted by the failover supervisor.
///
/// Returns handles plus a future that runs RESP + cancellable replica wire.
/// After promotion stops the wire loop, RESP keeps serving as the new primary.
pub fn serve_replica_ha(
    resp_listener: TcpListener,
    replica_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<(
    HaReplicaHandles,
    impl std::future::Future<Output = io::Result<()>>,
)> {
    let mut kernel = build_kernel(dbfile, wal)?;
    kernel.set_accepts_writes(false);
    let kernel = Arc::new(Mutex::new(kernel));
    let apply_stream = Arc::new(AtomicBool::new(true));
    let progress = Arc::new(ReplicaProgress::new());
    let backlog = Arc::new(Mutex::new(ReplicationBacklog::default()));
    let (stop_tx, stop_rx) = watch::channel(false);
    let handles = HaReplicaHandles {
        kernel: Arc::clone(&kernel),
        apply_stream: Arc::clone(&apply_stream),
        stop_apply: stop_tx,
        progress: Arc::clone(&progress),
        backlog: Arc::clone(&backlog),
    };
    let fut = async move {
        let resp = janus_transport::accept_loop(resp_listener, Arc::clone(&kernel));
        let replica = janus_replication::accept_loop_until(
            replica_listener,
            kernel,
            apply_stream,
            progress,
            stop_rx,
        );
        tokio::pin!(resp);
        tokio::pin!(replica);
        tokio::select! {
            result = &mut replica => {
                result?;
                // Wire apply stopped (promotion): keep RESP as the writable primary.
                resp.await
            }
            result = &mut resp => result,
        }
    };
    Ok((handles, fut))
}

/// Build a promotable replica with configured slot ownership and RESP endpoints.
pub fn serve_replica_ha_with_cluster_config(
    resp_listener: TcpListener,
    replica_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
) -> io::Result<(
    HaReplicaHandles,
    impl std::future::Future<Output = io::Result<()>>,
)> {
    let mut kernel = build_kernel(dbfile, wal)?;
    if !owned_slots.is_full() {
        kernel.set_owned_slots(owned_slots);
    }
    kernel.set_accepts_writes(false);
    let kernel = Arc::new(Mutex::new(kernel));
    let apply_stream = Arc::new(AtomicBool::new(true));
    let progress = Arc::new(ReplicaProgress::new());
    let backlog = Arc::new(Mutex::new(ReplicationBacklog::default()));
    let (stop_tx, stop_rx) = watch::channel(false);
    let handles = HaReplicaHandles {
        kernel: Arc::clone(&kernel),
        apply_stream: Arc::clone(&apply_stream),
        stop_apply: stop_tx,
        progress: Arc::clone(&progress),
        backlog: Arc::clone(&backlog),
    };
    let map = share_slot_map(slot_map);
    let fut = async move {
        let resp = accept_resp_with_slot_map(resp_listener, Arc::clone(&kernel), map);
        let replica = janus_replication::accept_loop_until(
            replica_listener,
            kernel,
            apply_stream,
            progress,
            stop_rx,
        );
        tokio::pin!(resp);
        tokio::pin!(replica);
        tokio::select! {
            result = &mut replica => {
                result?;
                resp.await
            }
            result = &mut resp => result,
        }
    };
    Ok((handles, fut))
}

/// Promote a replica built with [`serve_replica_ha`]: stop stream apply, accept
/// writes, bump replication epoch, publish endpoint on `authority`.
pub fn promote_ha_replica(
    handles: &HaReplicaHandles,
    authority: &janus_replication::ConfigAuthority,
    new_primary_endpoint: impl Into<String>,
) -> io::Result<()> {
    janus_replication::promote_replica_with_stream(
        &handles.kernel,
        &handles.apply_stream,
        &handles.stop_apply,
        authority,
        new_primary_endpoint,
        &handles.backlog,
        &handles.progress,
    )
}

/// Bind and accept forever (Tokio tasks per connection).
pub async fn listen(bind: &str, dbfile: Option<PathBuf>, wal: Option<PathBuf>) -> io::Result<()> {
    let listener = TcpListener::bind(bind).await?;
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    eprintln!("janus: listening on {bind}");
    janus_transport::accept_loop(listener, kernel).await
}

/// Accept forever on an already-bound Tokio listener (e2e / tests).
pub async fn serve(
    listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    janus_transport::accept_loop(listener, kernel).await
}

/// Accept RESP with configured slot ownership and optional client endpoints.
///
/// Slot ownership is applied to the shared Kernel before the listener accepts
/// connections. The endpoint map is attached only to RESP protocol instances.
pub async fn serve_with_cluster_config(
    listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
) -> io::Result<()> {
    let kernel = build_cluster_kernel(dbfile, wal, owned_slots)?;
    accept_resp_with_slot_map(listener, kernel, share_slot_map(slot_map)).await
}

/// Bind the RESP listener with configured slot ownership and client endpoints.
pub async fn listen_with_cluster_config(
    bind: &str,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
) -> io::Result<()> {
    let listener = TcpListener::bind(bind).await?;
    eprintln!("janus: listening on {bind}");
    serve_with_cluster_config(listener, dbfile, wal, owned_slots, slot_map).await
}

#[cfg(feature = "rest")]
pub async fn serve_with_rest_cluster_config(
    listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
) -> io::Result<()> {
    let kernel = build_cluster_kernel(dbfile, wal, owned_slots)?;
    janus_rest::accept_loop(listener, kernel).await
}

#[cfg(feature = "rest")]
pub async fn serve_with_resp_and_rest_cluster_config(
    resp_listener: TcpListener,
    rest_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
) -> io::Result<()> {
    let kernel = build_cluster_kernel(dbfile, wal, owned_slots)?;
    let map = share_slot_map(slot_map);
    let resp = accept_resp_with_slot_map(resp_listener, Arc::clone(&kernel), map);
    let rest = janus_rest::accept_loop(rest_listener, kernel);
    tokio::try_join!(resp, rest)?;
    Ok(())
}

#[cfg(feature = "capnp")]
pub async fn serve_with_capnp_cluster_config(
    listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
) -> io::Result<()> {
    let kernel = build_cluster_kernel(dbfile, wal, owned_slots)?;
    LocalSet::new()
        .run_until(janus_capnp_rpc::accept_loop(listener, kernel))
        .await
}

#[cfg(feature = "capnp")]
pub async fn serve_with_protocols_cluster_config(
    resp_listener: TcpListener,
    capnp_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
) -> io::Result<()> {
    let kernel = build_cluster_kernel(dbfile, wal, owned_slots)?;
    let map = share_slot_map(slot_map);
    LocalSet::new()
        .run_until(async move {
            let resp = accept_resp_with_slot_map(resp_listener, Arc::clone(&kernel), map);
            let capnp = janus_capnp_rpc::accept_loop(capnp_listener, kernel);
            tokio::try_join!(resp, capnp)?;
            Ok(())
        })
        .await
}

#[cfg(feature = "grpc")]
pub async fn serve_with_grpc_cluster_config(
    listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
) -> io::Result<()> {
    let kernel = build_cluster_kernel(dbfile, wal, owned_slots)?;
    janus_grpc::rpc::accept_loop(listener, kernel).await
}

#[cfg(feature = "grpc")]
pub async fn serve_with_resp_and_grpc_cluster_config(
    resp_listener: TcpListener,
    grpc_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
) -> io::Result<()> {
    let kernel = build_cluster_kernel(dbfile, wal, owned_slots)?;
    let map = share_slot_map(slot_map);
    let resp = accept_resp_with_slot_map(resp_listener, Arc::clone(&kernel), map);
    let grpc = janus_grpc::rpc::accept_loop(grpc_listener, kernel);
    tokio::try_join!(resp, grpc)?;
    Ok(())
}

#[cfg(all(feature = "capnp", feature = "grpc", feature = "rest"))]
pub async fn serve_with_all_protocols_cluster_config(
    resp_listener: TcpListener,
    capnp_listener: TcpListener,
    grpc_listener: TcpListener,
    rest_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
) -> io::Result<()> {
    let kernel = build_cluster_kernel(dbfile, wal, owned_slots)?;
    let map = share_slot_map(slot_map);
    LocalSet::new()
        .run_until(async move {
            let resp = accept_resp_with_slot_map(resp_listener, Arc::clone(&kernel), map);
            let capnp = janus_capnp_rpc::accept_loop(capnp_listener, Arc::clone(&kernel));
            let grpc = janus_grpc::rpc::accept_loop(grpc_listener, Arc::clone(&kernel));
            let rest = janus_rest::accept_loop(rest_listener, kernel);
            tokio::try_join!(resp, capnp, grpc, rest)?;
            Ok(())
        })
        .await
}

fn build_cluster_kernel(
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    owned_slots: SlotOwnership,
) -> io::Result<Arc<Mutex<Kernel>>> {
    let mut kernel = build_kernel(dbfile, wal)?;
    if !owned_slots.is_full() {
        kernel.set_owned_slots(owned_slots);
    }
    Ok(Arc::new(Mutex::new(kernel)))
}

fn share_slot_map(map: Option<SlotEndpointMap>) -> Option<Arc<Mutex<SlotEndpointMap>>> {
    map.map(|map| Arc::new(Mutex::new(map)))
}

fn accept_resp_with_slot_map(
    listener: TcpListener,
    kernel: Arc<Mutex<Kernel>>,
    slot_map: Option<Arc<Mutex<SlotEndpointMap>>>,
) -> impl std::future::Future<Output = io::Result<()>> + Send + 'static {
    janus_transport::accept_loop_with_protocol(listener, kernel, move |kernel| {
        let protocol = RespProtocol::shared(kernel, RespSerializer);
        match &slot_map {
            Some(map) => protocol.with_slot_map(Arc::clone(map)),
            None => protocol,
        }
    })
}

/// Bind and accept forever with a caller-provided protocol factory.
///
/// The factory is called once for each TCP connection and receives the shared
/// Kernel. The default [`listen`] entry point continues to use RESP.
pub async fn listen_with_protocol<P, F>(
    bind: &str,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    factory: F,
) -> io::Result<()>
where
    P: janus_transport::Protocol + Send + 'static,
    F: Fn(Arc<Mutex<Kernel>>) -> P + Send + 'static,
{
    let listener = TcpListener::bind(bind).await?;
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    eprintln!("janus: listening on {bind}");
    janus_transport::accept_loop_with_protocol(listener, kernel, factory).await
}

/// Accept on an already-bound listener with a caller-provided protocol
/// factory. The storage and persistence composition matches [`serve`].
pub async fn serve_with_protocol<P, F>(
    listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    factory: F,
) -> io::Result<()>
where
    P: janus_transport::Protocol + Send + 'static,
    F: Fn(Arc<Mutex<Kernel>>) -> P + Send + 'static,
{
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    janus_transport::accept_loop_with_protocol(listener, kernel, factory).await
}

/// Serve RESP over TCP and HTTP/3 over a caller-configured QUIC endpoint.
/// Both interfaces share the same Kernel; HTTP/3 remains opt-in and library-only.
pub async fn serve_with_http3(
    tcp_listener: TcpListener,
    endpoint: Endpoint,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    let tcp = janus_transport::accept_loop(tcp_listener, Arc::clone(&kernel));
    let http3 = janus_http3::accept_loop(endpoint, move || {
        HttpKvProtocol::shared(Arc::clone(&kernel))
    });
    tokio::try_join!(tcp, http3)?;
    Ok(())
}

/// Accept REST requests on an already-bound listener.
#[cfg(feature = "rest")]
pub async fn serve_with_rest(
    listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    janus_rest::accept_loop(listener, kernel).await
}

/// Serve RESP and REST on separate TCP listeners with one Kernel.
#[cfg(feature = "rest")]
pub async fn serve_with_resp_and_rest(
    resp_listener: TcpListener,
    rest_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    let resp = janus_transport::accept_loop(resp_listener, Arc::clone(&kernel));
    let rest = janus_rest::accept_loop(rest_listener, kernel);
    tokio::try_join!(resp, rest)?;
    Ok(())
}

/// Accept Cap'n Proto RPC sessions on an already-bound TCP listener.
///
/// This API is available when the crate is built with the `capnp` feature.
/// RESP remains the default listener and both protocols may be composed with
/// [`serve_with_protocols`].
#[cfg(feature = "capnp")]
pub async fn serve_with_capnp(
    listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    LocalSet::new()
        .run_until(janus_capnp_rpc::accept_loop(listener, kernel))
        .await
}

/// Serve RESP and Cap'n Proto RPC on separate TCP listeners with one Kernel.
#[cfg(feature = "capnp")]
pub async fn serve_with_protocols(
    resp_listener: TcpListener,
    capnp_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    LocalSet::new()
        .run_until(async move {
            let resp = janus_transport::accept_loop(resp_listener, Arc::clone(&kernel));
            let capnp = janus_capnp_rpc::accept_loop(capnp_listener, kernel);
            tokio::try_join!(resp, capnp)?;
            Ok(())
        })
        .await
}

/// Accept gRPC sessions on an already-bound TCP listener.
#[cfg(feature = "grpc")]
pub async fn serve_with_grpc(
    listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    janus_grpc::rpc::accept_loop(listener, kernel).await
}

/// Serve RESP and gRPC on separate TCP listeners with one Kernel.
#[cfg(feature = "grpc")]
pub async fn serve_with_resp_and_grpc(
    resp_listener: TcpListener,
    grpc_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    let resp = janus_transport::accept_loop(resp_listener, Arc::clone(&kernel));
    let grpc = janus_grpc::rpc::accept_loop(grpc_listener, kernel);
    tokio::try_join!(resp, grpc)?;
    Ok(())
}

/// Serve RESP, Cap'n Proto RPC and gRPC on separate listeners with one Kernel.
#[cfg(all(feature = "capnp", feature = "grpc", feature = "rest"))]
pub async fn serve_with_all_protocols(
    resp_listener: TcpListener,
    capnp_listener: TcpListener,
    grpc_listener: TcpListener,
    rest_listener: TcpListener,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> io::Result<()> {
    let kernel = Arc::new(Mutex::new(build_kernel(dbfile, wal)?));
    LocalSet::new()
        .run_until(async move {
            let resp = janus_transport::accept_loop(resp_listener, Arc::clone(&kernel));
            let capnp = janus_capnp_rpc::accept_loop(capnp_listener, Arc::clone(&kernel));
            let grpc = janus_grpc::rpc::accept_loop(grpc_listener, Arc::clone(&kernel));
            let rest = janus_rest::accept_loop(rest_listener, kernel);
            tokio::try_join!(resp, capnp, grpc, rest)?;
            Ok(())
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use janus_types::{Command, Response};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    #[test]
    fn build_storage_default_supports_set_get() {
        let mut kernel = Kernel::from_boxed(build_storage());
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"k",
                value: b"v",
            }),
            Response::Empty
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: b"k" }),
            Response::Value(Some(b"v".to_vec()))
        );
    }

    #[tokio::test]
    async fn listen_accepts_one_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr").to_string();
        tokio::spawn(async move {
            let _ = serve(listener, None, None).await;
        });

        let mut client = TcpStream::connect(&addr).await.expect("connect");
        client
            .write_all(b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n")
            .await
            .expect("write");
        let mut ok = [0u8; 5];
        client.read_exact(&mut ok).await.expect("read");
        assert_eq!(&ok, b"+OK\r\n");
    }
}
