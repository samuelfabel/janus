use janus_kernel::{SlotOwnership, SLOT_COUNT};
use janus_protocol::SlotEndpointMap;
use std::{env, path::PathBuf, process};
#[cfg(any(feature = "capnp", feature = "grpc", feature = "rest"))]
use tokio::net::TcpListener;

const DEFAULT_BIND: &str = "0.0.0.0:6380";
const DEFAULT_CAPNP_BIND: &str = "0.0.0.0:6381";
const DEFAULT_GRPC_BIND: &str = "0.0.0.0:6382";
const DEFAULT_REST_BIND: &str = "0.0.0.0:6383";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Single,
    Primary,
    Replica,
}

#[derive(Debug)]
struct Config {
    protocol: String,
    bind: String,
    capnp_bind: String,
    grpc_bind: String,
    rest_bind: String,
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
    role: Role,
    replica_bind: Option<String>,
    replica_peer: Option<String>,
    owned_slots: SlotOwnership,
    slot_map: Option<SlotEndpointMap>,
}

#[tokio::main]
async fn main() {
    let config = match resolve_config(env::args().skip(1).collect()) {
        Ok(cfg) => cfg,
        Err(code) => process::exit(code),
    };

    #[cfg(not(feature = "capnp"))]
    if matches!(config.protocol.as_str(), "capnp" | "both" | "all") {
        eprintln!(
            "janus: protocol '{}' requires a build with --features capnp",
            config.protocol,
        );
        process::exit(2);
    }
    #[cfg(not(feature = "grpc"))]
    if matches!(config.protocol.as_str(), "grpc" | "resp+grpc" | "all") {
        eprintln!(
            "janus: protocol '{}' requires a build with --features grpc",
            config.protocol,
        );
        process::exit(2);
    }
    #[cfg(not(feature = "rest"))]
    if matches!(config.protocol.as_str(), "rest" | "resp+rest" | "all") {
        eprintln!(
            "janus: protocol '{}' requires a build with --features rest",
            config.protocol,
        );
        process::exit(2);
    }
    #[cfg(not(any(feature = "capnp", feature = "grpc", feature = "rest")))]
    let _ = (&config.capnp_bind, &config.grpc_bind, &config.rest_bind);
    #[cfg(all(feature = "rest", not(feature = "capnp"), not(feature = "grpc")))]
    let _ = (&config.capnp_bind, &config.grpc_bind);
    #[cfg(all(feature = "capnp", not(feature = "grpc")))]
    let _ = &config.grpc_bind;
    #[cfg(all(feature = "grpc", not(feature = "capnp")))]
    let _ = &config.capnp_bind;
    #[cfg(not(feature = "rest"))]
    let _ = &config.rest_bind;

    if config.role != Role::Single && config.protocol != "resp" {
        eprintln!("janus: --role primary|replica currently supports --protocol resp only");
        process::exit(2);
    }

    let result = match config.role {
        Role::Primary => {
            let peer = config
                .replica_peer
                .as_deref()
                .expect("primary requires replica peer");
            eprintln!("janus: primary RESP listening on {}", config.bind);
            eprintln!("janus: replicating to {peer}");
            janus::listen_primary_with_cluster_config(
                &config.bind,
                peer,
                config.dbfile,
                config.wal,
                config.owned_slots,
                config.slot_map,
            )
            .await
        }
        Role::Replica => {
            let replica_bind = config
                .replica_bind
                .as_deref()
                .expect("replica requires replica bind");
            eprintln!("janus: replica RESP listening on {}", config.bind);
            eprintln!("janus: replica wire listening on {replica_bind}");
            janus::listen_replica_with_cluster_config(
                &config.bind,
                replica_bind,
                config.dbfile,
                config.wal,
                config.owned_slots,
                config.slot_map,
            )
            .await
        }
        Role::Single => match config.protocol.as_str() {
            "resp" => {
                janus::listen_with_cluster_config(
                    &config.bind,
                    config.dbfile,
                    config.wal,
                    config.owned_slots,
                    config.slot_map,
                )
                .await
            }
            #[cfg(feature = "rest")]
            "rest" => match TcpListener::bind(&config.rest_bind).await {
                Ok(listener) => {
                    eprintln!("janus: REST listening on {}", config.rest_bind);
                    janus::serve_with_rest_cluster_config(
                        listener,
                        config.dbfile,
                        config.wal,
                        config.owned_slots,
                    )
                    .await
                }
                Err(error) => Err(error),
            },
            #[cfg(feature = "rest")]
            "resp+rest" => {
                let resp_listener = bind_or_exit(&config.bind, "RESP").await;
                let rest_listener = bind_or_exit(&config.rest_bind, "REST").await;
                eprintln!("janus: RESP listening on {}", config.bind);
                eprintln!("janus: REST listening on {}", config.rest_bind);
                janus::serve_with_resp_and_rest_cluster_config(
                    resp_listener,
                    rest_listener,
                    config.dbfile,
                    config.wal,
                    config.owned_slots,
                    config.slot_map,
                )
                .await
            }
            #[cfg(feature = "capnp")]
            "capnp" => match TcpListener::bind(&config.capnp_bind).await {
                Ok(listener) => {
                    eprintln!("janus: Cap'n Proto RPC listening on {}", config.capnp_bind);
                    janus::serve_with_capnp_cluster_config(
                        listener,
                        config.dbfile,
                        config.wal,
                        config.owned_slots,
                    )
                    .await
                }
                Err(error) => Err(error),
            },
            #[cfg(feature = "capnp")]
            "both" => {
                let resp_listener = bind_or_exit(&config.bind, "RESP").await;
                let capnp_listener = bind_or_exit(&config.capnp_bind, "Cap'n Proto RPC").await;
                eprintln!("janus: RESP listening on {}", config.bind);
                eprintln!("janus: Cap'n Proto RPC listening on {}", config.capnp_bind);
                janus::serve_with_protocols_cluster_config(
                    resp_listener,
                    capnp_listener,
                    config.dbfile,
                    config.wal,
                    config.owned_slots,
                    config.slot_map,
                )
                .await
            }
            #[cfg(feature = "grpc")]
            "grpc" => match TcpListener::bind(&config.grpc_bind).await {
                Ok(listener) => {
                    eprintln!("janus: gRPC listening on {}", config.grpc_bind);
                    janus::serve_with_grpc_cluster_config(
                        listener,
                        config.dbfile,
                        config.wal,
                        config.owned_slots,
                    )
                    .await
                }
                Err(error) => Err(error),
            },
            #[cfg(feature = "grpc")]
            "resp+grpc" => {
                let resp_listener = bind_or_exit(&config.bind, "RESP").await;
                let grpc_listener = bind_or_exit(&config.grpc_bind, "gRPC").await;
                eprintln!("janus: RESP listening on {}", config.bind);
                eprintln!("janus: gRPC listening on {}", config.grpc_bind);
                janus::serve_with_resp_and_grpc_cluster_config(
                    resp_listener,
                    grpc_listener,
                    config.dbfile,
                    config.wal,
                    config.owned_slots,
                    config.slot_map,
                )
                .await
            }
            #[cfg(all(feature = "capnp", feature = "grpc", feature = "rest"))]
            "all" => {
                let resp_listener = bind_or_exit(&config.bind, "RESP").await;
                let capnp_listener = bind_or_exit(&config.capnp_bind, "Cap'n Proto RPC").await;
                let grpc_listener = bind_or_exit(&config.grpc_bind, "gRPC").await;
                let rest_listener = bind_or_exit(&config.rest_bind, "REST").await;
                eprintln!("janus: RESP listening on {}", config.bind);
                eprintln!("janus: Cap'n Proto RPC listening on {}", config.capnp_bind);
                eprintln!("janus: gRPC listening on {}", config.grpc_bind);
                eprintln!("janus: REST listening on {}", config.rest_bind);
                janus::serve_with_all_protocols_cluster_config(
                    resp_listener,
                    capnp_listener,
                    grpc_listener,
                    rest_listener,
                    config.dbfile,
                    config.wal,
                    config.owned_slots,
                    config.slot_map,
                )
                .await
            }
            _ => unreachable!("protocol validated by resolve_config"),
        },
    };

    if let Err(err) = result {
        eprintln!("janus: server failed: {err}");
        process::exit(1);
    }
}

#[cfg(any(feature = "capnp", feature = "grpc", feature = "rest"))]
async fn bind_or_exit(address: &str, protocol: &str) -> TcpListener {
    match TcpListener::bind(address).await {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("janus: failed to bind {protocol} listener on {address}: {error}");
            process::exit(1);
        }
    }
}

/// Resolve bind + optional persistence: CLI flags, else env, else defaults.
///
/// `--dbfile` / `JANUS_DBFILE` and `--wal` / `JANUS_WAL` cannot both be set
/// (`ERR conflicting persistence`).
fn resolve_config(args: Vec<String>) -> Result<Config, i32> {
    resolve_config_with_env(args, |key| env::var(key).ok())
}

fn resolve_config_with_env(
    args: Vec<String>,
    mut env_value: impl FnMut(&str) -> Option<String>,
) -> Result<Config, i32> {
    let mut protocol_from_cli: Option<String> = None;
    let mut bind_from_cli: Option<String> = None;
    let mut capnp_bind_from_cli: Option<String> = None;
    let mut grpc_bind_from_cli: Option<String> = None;
    let mut rest_bind_from_cli: Option<String> = None;
    let mut dbfile_from_cli: Option<PathBuf> = None;
    let mut wal_from_cli: Option<PathBuf> = None;
    let mut role_from_cli: Option<String> = None;
    let mut replica_bind_from_cli: Option<String> = None;
    let mut replica_peer_from_cli: Option<String> = None;
    let mut owned_slots_from_cli: Option<String> = None;
    let mut slot_map_from_cli: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--help" | "-h" => {
                print_help();
                return Err(0);
            }
            "--bind" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --bind requires an address (example: 0.0.0.0:6380)");
                    2
                })?;
                bind_from_cli = Some(value);
                i += 2;
            }
            other if other.starts_with("--bind=") => {
                bind_from_cli = Some(other.trim_start_matches("--bind=").to_string());
                i += 1;
            }
            "--protocol" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --protocol requires a supported listener mode");
                    2
                })?;
                protocol_from_cli = Some(value);
                i += 2;
            }
            other if other.starts_with("--protocol=") => {
                protocol_from_cli = Some(other.trim_start_matches("--protocol=").to_string());
                i += 1;
            }
            "--capnp-bind" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --capnp-bind requires an address (example: 0.0.0.0:6381)");
                    2
                })?;
                capnp_bind_from_cli = Some(value);
                i += 2;
            }
            other if other.starts_with("--capnp-bind=") => {
                capnp_bind_from_cli = Some(other.trim_start_matches("--capnp-bind=").to_string());
                i += 1;
            }
            "--grpc-bind" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --grpc-bind requires an address (example: 0.0.0.0:6382)");
                    2
                })?;
                grpc_bind_from_cli = Some(value);
                i += 2;
            }
            other if other.starts_with("--grpc-bind=") => {
                grpc_bind_from_cli = Some(other.trim_start_matches("--grpc-bind=").to_string());
                i += 1;
            }
            "--rest-bind" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --rest-bind requires an address (example: 0.0.0.0:6383)");
                    2
                })?;
                rest_bind_from_cli = Some(value);
                i += 2;
            }
            other if other.starts_with("--rest-bind=") => {
                rest_bind_from_cli = Some(other.trim_start_matches("--rest-bind=").to_string());
                i += 1;
            }
            "--role" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --role requires primary or replica");
                    2
                })?;
                role_from_cli = Some(value);
                i += 2;
            }
            other if other.starts_with("--role=") => {
                role_from_cli = Some(other.trim_start_matches("--role=").to_string());
                i += 1;
            }
            "--replica-bind" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --replica-bind requires an address");
                    2
                })?;
                replica_bind_from_cli = Some(value);
                i += 2;
            }
            other if other.starts_with("--replica-bind=") => {
                replica_bind_from_cli =
                    Some(other.trim_start_matches("--replica-bind=").to_string());
                i += 1;
            }
            "--replica-peer" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --replica-peer requires an address");
                    2
                })?;
                replica_peer_from_cli = Some(value);
                i += 2;
            }
            other if other.starts_with("--replica-peer=") => {
                replica_peer_from_cli =
                    Some(other.trim_start_matches("--replica-peer=").to_string());
                i += 1;
            }
            "--owned-slots" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --owned-slots requires slot numbers or ranges");
                    2
                })?;
                owned_slots_from_cli = Some(value);
                i += 2;
            }
            other if other.starts_with("--owned-slots=") => {
                owned_slots_from_cli = Some(other.trim_start_matches("--owned-slots=").to_string());
                i += 1;
            }
            "--slot-map" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --slot-map requires ranges in start-end=host:port form");
                    2
                })?;
                slot_map_from_cli = Some(value);
                i += 2;
            }
            other if other.starts_with("--slot-map=") => {
                slot_map_from_cli = Some(other.trim_start_matches("--slot-map=").to_string());
                i += 1;
            }
            "--dbfile" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --dbfile requires a path");
                    2
                })?;
                dbfile_from_cli = Some(PathBuf::from(value));
                i += 2;
            }
            other if other.starts_with("--dbfile=") => {
                dbfile_from_cli = Some(PathBuf::from(other.trim_start_matches("--dbfile=")));
                i += 1;
            }
            "--wal" => {
                let value = args.get(i + 1).cloned().ok_or_else(|| {
                    eprintln!("janus: --wal requires a path");
                    2
                })?;
                wal_from_cli = Some(PathBuf::from(value));
                i += 2;
            }
            other if other.starts_with("--wal=") => {
                wal_from_cli = Some(PathBuf::from(other.trim_start_matches("--wal=")));
                i += 1;
            }
            other => {
                eprintln!("janus: unknown argument: {other}");
                print_help();
                return Err(2);
            }
        }
    }

    let bind = bind_from_cli
        .or_else(|| env_value("JANUS_BIND"))
        .unwrap_or_else(|| DEFAULT_BIND.to_string());

    let protocol = protocol_from_cli
        .or_else(|| env_value("JANUS_PROTOCOL"))
        .unwrap_or_else(|| "resp".to_string());
    if !matches!(
        protocol.as_str(),
        "resp" | "capnp" | "grpc" | "rest" | "both" | "resp+grpc" | "resp+rest" | "all"
    ) {
        eprintln!("janus: invalid protocol '{protocol}'");
        return Err(2);
    }
    let capnp_bind = capnp_bind_from_cli
        .or_else(|| env_value("JANUS_CAPNP_BIND"))
        .unwrap_or_else(|| DEFAULT_CAPNP_BIND.to_string());
    let grpc_bind = grpc_bind_from_cli
        .or_else(|| env_value("JANUS_GRPC_BIND"))
        .unwrap_or_else(|| DEFAULT_GRPC_BIND.to_string());
    let rest_bind = rest_bind_from_cli
        .or_else(|| env_value("JANUS_REST_BIND"))
        .unwrap_or_else(|| DEFAULT_REST_BIND.to_string());

    let dbfile = dbfile_from_cli.or_else(|| env_value("JANUS_DBFILE").map(PathBuf::from));
    let wal = wal_from_cli.or_else(|| env_value("JANUS_WAL").map(PathBuf::from));

    if dbfile.is_some() && wal.is_some() {
        eprintln!("janus: ERR conflicting persistence (--dbfile and --wal)");
        return Err(2);
    }

    let role_raw = role_from_cli.or_else(|| env_value("JANUS_ROLE"));
    let role = match role_raw.as_deref() {
        None => Role::Single,
        Some("primary") => Role::Primary,
        Some("replica") => Role::Replica,
        Some(other) => {
            eprintln!("janus: invalid role '{other}' (expected primary or replica)");
            return Err(2);
        }
    };

    let replica_bind = replica_bind_from_cli.or_else(|| env_value("JANUS_REPLICA_BIND"));
    let replica_peer = replica_peer_from_cli.or_else(|| env_value("JANUS_REPLICA_PEER"));

    let owned_slots_raw = cli_or_env(owned_slots_from_cli, env_value("JANUS_OWNED_SLOTS"));
    let owned_slots = match owned_slots_raw
        .as_deref()
        .map(parse_owned_slots)
        .transpose()
    {
        Ok(Some(ownership)) => ownership,
        Ok(None) => SlotOwnership::all(),
        Err(error) => {
            eprintln!("janus: invalid --owned-slots / JANUS_OWNED_SLOTS: {error}");
            return Err(2);
        }
    };
    let slot_map_raw = cli_or_env(slot_map_from_cli, env_value("JANUS_SLOT_MAP"));
    let slot_map = match slot_map_raw.as_deref().map(parse_slot_map).transpose() {
        Ok(map) => map.flatten(),
        Err(error) => {
            eprintln!("janus: invalid --slot-map / JANUS_SLOT_MAP: {error}");
            return Err(2);
        }
    };

    if slot_map.is_some()
        && !matches!(
            protocol.as_str(),
            "resp" | "both" | "resp+grpc" | "resp+rest" | "all"
        )
    {
        eprintln!("janus: --slot-map requires a protocol mode with RESP");
        return Err(2);
    }
    match role {
        Role::Single => {
            if replica_bind.is_some() || replica_peer.is_some() {
                eprintln!("janus: --replica-bind / --replica-peer require --role primary|replica");
                return Err(2);
            }
        }
        Role::Primary => {
            if replica_peer.is_none() {
                eprintln!("janus: --role primary requires --replica-peer / JANUS_REPLICA_PEER");
                return Err(2);
            }
            if replica_bind.is_some() {
                eprintln!("janus: --replica-bind is only valid with --role replica");
                return Err(2);
            }
        }
        Role::Replica => {
            if replica_bind.is_none() {
                eprintln!("janus: --role replica requires --replica-bind / JANUS_REPLICA_BIND");
                return Err(2);
            }
            if replica_peer.is_some() {
                eprintln!("janus: --replica-peer is only valid with --role primary");
                return Err(2);
            }
        }
    }

    Ok(Config {
        protocol,
        bind,
        capnp_bind,
        grpc_bind,
        rest_bind,
        dbfile,
        wal,
        role,
        replica_bind,
        replica_peer,
        owned_slots,
        slot_map,
    })
}

fn cli_or_env(cli: Option<String>, env: Option<String>) -> Option<String> {
    cli.or(env).filter(|value| !value.trim().is_empty())
}

fn parse_owned_slots(value: &str) -> Result<SlotOwnership, String> {
    let mut owned = vec![false; usize::from(SLOT_COUNT)];
    for item in value.split(',') {
        let item = item.trim();
        if item.is_empty() {
            return Err("empty slot range".into());
        }
        let (start, end) = parse_slot_range(item)?;
        for slot in start..=end {
            let entry = &mut owned[usize::from(slot)];
            if *entry {
                return Err(format!("owned slot ranges overlap at slot {slot}"));
            }
            *entry = true;
        }
    }
    Ok(SlotOwnership::from_slots(
        owned
            .into_iter()
            .enumerate()
            .filter_map(|(slot, owns)| owns.then_some(slot as u16)),
    ))
}

fn parse_slot_map(value: &str) -> Result<Option<SlotEndpointMap>, String> {
    if value.trim().is_empty() {
        return Ok(None);
    }
    let mut ranges = Vec::new();
    for item in value.split(',') {
        let item = item.trim();
        if item.matches('=').count() != 1 {
            return Err(format!("expected start-end=host:port, found '{item}'"));
        }
        let (range, endpoint) = item
            .split_once('=')
            .ok_or_else(|| format!("expected start-end=host:port, found '{item}'"))?;
        if range.matches('-').count() != 1 {
            return Err(format!("expected slot range start-end, found '{range}'"));
        }
        let (start, end) = parse_slot_range(range)?;
        validate_endpoint(endpoint)?;
        ranges.push((start, end, endpoint.trim().to_string()));
    }
    Ok(Some(SlotEndpointMap::from_ranges(ranges)))
}

fn parse_slot_range(value: &str) -> Result<(u16, u16), String> {
    let (start, end) = match value.split_once('-') {
        Some((start, end)) => (parse_slot_number(start)?, parse_slot_number(end)?),
        None => {
            let slot = parse_slot_number(value)?;
            (slot, slot)
        }
    };
    if start > end {
        return Err(format!("range start {start} exceeds end {end}"));
    }
    Ok((start, end))
}

fn parse_slot_number(value: &str) -> Result<u16, String> {
    let slot: u32 = value
        .parse()
        .map_err(|_| format!("invalid slot number '{value}'"))?;
    if slot >= u32::from(SLOT_COUNT) {
        return Err(format!("slot {slot} exceeds {}", SLOT_COUNT - 1));
    }
    Ok(slot as u16)
}

fn validate_endpoint(value: &str) -> Result<(), String> {
    let endpoint = value.trim();
    let (host, port) = endpoint
        .rsplit_once(':')
        .ok_or_else(|| format!("endpoint '{endpoint}' must use host:port"))?;
    if host.is_empty() || host.chars().any(char::is_whitespace) {
        return Err(format!(
            "endpoint '{endpoint}' has an empty or invalid host"
        ));
    }
    if host.starts_with('[') != host.ends_with(']') {
        return Err(format!("endpoint '{endpoint}' has invalid bracketed host"));
    }
    let _: u16 = port
        .parse()
        .map_err(|_| format!("endpoint '{endpoint}' has an invalid port"))?;
    Ok(())
}

fn print_help() {
    eprintln!(
        "\
Janus — modular data kernel

USAGE:
    janus [--protocol <resp|capnp|grpc|rest|both|resp+grpc|resp+rest|all>] [--bind <ADDR>] [--capnp-bind <ADDR>] [--grpc-bind <ADDR>] [--rest-bind <ADDR>] [--role <primary|replica>] [--replica-bind <ADDR>] [--replica-peer <ADDR>] [--owned-slots <RANGES>] [--slot-map <RANGES>] [--dbfile <PATH> | --wal <PATH>]

OPTIONS:
    --bind <ADDR>     Listen address (default: {DEFAULT_BIND})
    --protocol <MODE> Listener protocol: resp (default), capnp, grpc, rest, both (RESP + Cap'n Proto), resp+grpc, resp+rest, or all
    --capnp-bind <ADDR> Cap'n Proto RPC address (default: {DEFAULT_CAPNP_BIND})
    --grpc-bind <ADDR> gRPC address (default: {DEFAULT_GRPC_BIND})
    --rest-bind <ADDR> REST address (default: {DEFAULT_REST_BIND})
    --role <MODE>     Runtime role: primary (emit replica wire) or replica (accept + apply); omit for single-node
    --replica-bind <ADDR> Replica-wire listen address (required with --role replica; distinct from --bind)
    --replica-peer <ADDR> Primary connects here to push replica frames (required with --role primary)
    --owned-slots <RANGES> Locally owned slots (for example 0-8191,8192-16383)
    --slot-map <RANGES>   Client-visible RESP map (for example 0-8191=janus-a:6380)
    --dbfile <PATH>   Snapshot file for SAVE / boot load (optional)
    --wal <PATH>      Append-only WAL for mutation replay on boot (optional)
    -h, --help        Show help

ENVIRONMENT:
    JANUS_BIND        Listen address when --bind is not set
    JANUS_PROTOCOL    Listener protocol when --protocol is not set
    JANUS_CAPNP_BIND   Cap'n Proto RPC address when --capnp-bind is not set
    JANUS_GRPC_BIND    gRPC address when --grpc-bind is not set
    JANUS_REST_BIND    REST address when --rest-bind is not set
    JANUS_ROLE         Runtime role when --role is not set
    JANUS_REPLICA_BIND Replica-wire address when --replica-bind is not set
    JANUS_REPLICA_PEER Replica peer when --replica-peer is not set
    JANUS_OWNED_SLOTS  Locally owned slot ranges when --owned-slots is not set
    JANUS_SLOT_MAP     Client-visible RESP slot map when --slot-map is not set
    JANUS_DBFILE      Snapshot path when --dbfile is not set
    JANUS_WAL         WAL path when --wal is not set

`--dbfile` and `--wal` are mutually exclusive (ERR conflicting persistence).
Without either, persistence is disabled and SAVE returns an error.
Without --role, the process stays single-node (no replica channel).
"
    );
}

#[cfg(test)]
mod cli_tests {
    use super::*;

    #[test]
    fn resolve_config_uses_cli_bind_over_default() {
        let cfg = resolve_config(vec!["--bind".into(), "127.0.0.1:7000".into()]).unwrap();
        assert_eq!(cfg.bind, "127.0.0.1:7000");
        assert_eq!(cfg.protocol, "resp");
        assert_eq!(cfg.capnp_bind, DEFAULT_CAPNP_BIND);
        assert_eq!(cfg.grpc_bind, DEFAULT_GRPC_BIND);
        assert_eq!(cfg.rest_bind, DEFAULT_REST_BIND);
        assert!(cfg.dbfile.is_none());
        assert!(cfg.wal.is_none());
        assert_eq!(cfg.role, Role::Single);
        assert!(cfg.replica_bind.is_none());
        assert!(cfg.replica_peer.is_none());
        assert!(cfg.owned_slots.is_full());
        assert!(cfg.slot_map.is_none());
    }

    #[test]
    fn resolve_config_accepts_capnp_modes_and_bind() {
        let cfg = resolve_config(vec![
            "--protocol=both".into(),
            "--capnp-bind".into(),
            "127.0.0.1:7001".into(),
        ])
        .unwrap();
        assert_eq!(cfg.protocol, "both");
        assert_eq!(cfg.capnp_bind, "127.0.0.1:7001");
    }

    #[test]
    fn resolve_config_accepts_grpc_modes_and_bind() {
        let cfg = resolve_config(vec![
            "--protocol=resp+grpc".into(),
            "--grpc-bind".into(),
            "127.0.0.1:7002".into(),
        ])
        .unwrap();
        assert_eq!(cfg.protocol, "resp+grpc");
        assert_eq!(cfg.grpc_bind, "127.0.0.1:7002");
    }

    #[test]
    fn resolve_config_accepts_rest_modes_and_bind() {
        let cfg = resolve_config(vec![
            "--protocol=resp+rest".into(),
            "--rest-bind".into(),
            "127.0.0.1:7003".into(),
        ])
        .unwrap();
        assert_eq!(cfg.protocol, "resp+rest");
        assert_eq!(cfg.rest_bind, "127.0.0.1:7003");
    }

    #[test]
    fn resolve_config_rejects_unknown_protocol() {
        assert_eq!(
            resolve_config(vec!["--protocol=auto".into()]).unwrap_err(),
            2
        );
    }

    #[test]
    fn resolve_config_supports_equals_forms() {
        let cfg = resolve_config(vec![
            "--bind=127.0.0.1:7001".into(),
            "--dbfile=/tmp/janus.snap".into(),
        ])
        .unwrap();
        assert_eq!(cfg.bind, "127.0.0.1:7001");
        assert_eq!(
            cfg.dbfile.as_deref(),
            Some(std::path::Path::new("/tmp/janus.snap"))
        );
        assert!(cfg.wal.is_none());
    }

    #[test]
    fn resolve_config_supports_wal() {
        let cfg = resolve_config(vec!["--wal=/tmp/janus.wal".into()]).unwrap();
        assert_eq!(
            cfg.wal.as_deref(),
            Some(std::path::Path::new("/tmp/janus.wal"))
        );
        assert!(cfg.dbfile.is_none());
    }

    #[test]
    fn resolve_config_rejects_dbfile_and_wal() {
        let err = resolve_config(vec![
            "--dbfile=/tmp/janus.snap".into(),
            "--wal=/tmp/janus.wal".into(),
        ])
        .unwrap_err();
        assert_eq!(err, 2);
    }

    #[test]
    fn resolve_config_accepts_owned_slots_and_slot_map() {
        let cfg = resolve_config(vec![
            "--owned-slots=0-100,200,300-400".into(),
            "--slot-map=0-8191=janus-a:6380,8192-16383=janus-b:6380".into(),
        ])
        .unwrap();
        assert!(cfg.owned_slots.contains(0));
        assert!(cfg.owned_slots.contains(200));
        assert!(!cfg.owned_slots.contains(201));
        let map = cfg.slot_map.expect("slot map");
        assert_eq!(map.endpoint_for_slot(0), Some("janus-a:6380"));
        assert_eq!(map.endpoint_for_slot(8192), Some("janus-b:6380"));
    }

    #[test]
    fn ownership_can_be_configured_without_a_resp_edge() {
        let cfg = resolve_config_with_env(
            vec!["--protocol=rest".into(), "--owned-slots=0-8191".into()],
            |_| None,
        )
        .unwrap();
        assert!(cfg.owned_slots.contains(0));
        assert!(!cfg.owned_slots.contains(8192));
        assert!(cfg.slot_map.is_none());
    }

    #[test]
    fn endpoint_map_requires_a_resp_edge() {
        let result = resolve_config_with_env(
            vec![
                "--protocol=rest".into(),
                "--slot-map=0-16383=node:6380".into(),
            ],
            |_| None,
        );
        assert_eq!(result.unwrap_err(), 2);
    }

    #[test]
    fn cli_value_takes_precedence_over_environment_value() {
        assert_eq!(
            cli_or_env(Some("1-10".into()), Some("11-20".into())),
            Some("1-10".into())
        );
        assert_eq!(cli_or_env(None, Some("11-20".into())), Some("11-20".into()));
        assert_eq!(cli_or_env(None, Some("  ".into())), None);
    }

    #[test]
    fn slot_config_reads_environment_and_cli_overrides_it() {
        let env_value = |key: &str| match key {
            "JANUS_OWNED_SLOTS" => Some("0-10".into()),
            "JANUS_SLOT_MAP" => Some("0-16383=env-node:6380".into()),
            _ => None,
        };
        let from_env = resolve_config_with_env(vec![], env_value).unwrap();
        assert!(from_env.owned_slots.contains(10));
        assert!(!from_env.owned_slots.contains(11));
        assert_eq!(
            from_env.slot_map.unwrap().endpoint_for_slot(0),
            Some("env-node:6380")
        );

        let from_cli = resolve_config_with_env(
            vec![
                "--owned-slots=20-30".into(),
                "--slot-map=0-16383=cli-node:6380".into(),
            ],
            env_value,
        )
        .unwrap();
        assert!(!from_cli.owned_slots.contains(10));
        assert!(from_cli.owned_slots.contains(20));
        assert_eq!(
            from_cli.slot_map.unwrap().endpoint_for_slot(0),
            Some("cli-node:6380")
        );
    }

    #[test]
    fn invalid_slot_config_is_rejected_during_config_resolution() {
        let result = resolve_config_with_env(vec!["--owned-slots=0-16384".into()], |_| None);
        assert_eq!(result.unwrap_err(), 2);
    }

    #[test]
    fn owned_slots_parser_rejects_invalid_and_overlapping_ranges() {
        for value in ["8-2", "16384", "0-10,10-20", "1,,2", "abc"] {
            assert!(parse_owned_slots(value).is_err(), "accepted {value}");
        }
    }

    #[test]
    fn slot_map_parser_rejects_invalid_ranges_and_endpoints() {
        for value in [
            "8-2=janus:6380",
            "16384-16385=janus:6380",
            "0-10=janus",
            "0-10=:6380",
            "0-10=janus:port",
            "0=janus:6380",
            "0-10=janus=name:6380",
        ] {
            assert!(parse_slot_map(value).is_err(), "accepted {value}");
        }
    }

    #[test]
    fn empty_slot_map_is_unconfigured() {
        assert!(parse_slot_map("").unwrap().is_none());
    }

    #[test]
    fn resolve_config_help_exits_zero() {
        assert_eq!(resolve_config(vec!["--help".into()]).unwrap_err(), 0);
    }

    #[test]
    fn resolve_config_accepts_primary_role() {
        let cfg = resolve_config(vec![
            "--role=primary".into(),
            "--replica-peer=127.0.0.1:7004".into(),
        ])
        .unwrap();
        assert_eq!(cfg.role, Role::Primary);
        assert_eq!(cfg.replica_peer.as_deref(), Some("127.0.0.1:7004"));
    }

    #[test]
    fn resolve_config_accepts_replica_role() {
        let cfg = resolve_config(vec![
            "--role".into(),
            "replica".into(),
            "--replica-bind".into(),
            "127.0.0.1:7005".into(),
        ])
        .unwrap();
        assert_eq!(cfg.role, Role::Replica);
        assert_eq!(cfg.replica_bind.as_deref(), Some("127.0.0.1:7005"));
    }

    #[test]
    fn resolve_config_rejects_primary_without_peer() {
        assert_eq!(
            resolve_config(vec!["--role=primary".into()]).unwrap_err(),
            2
        );
    }

    #[test]
    fn resolve_config_rejects_replica_flags_without_role() {
        assert_eq!(
            resolve_config(vec!["--replica-peer=127.0.0.1:1".into()]).unwrap_err(),
            2
        );
    }
}
