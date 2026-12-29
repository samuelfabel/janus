//! RESP2 subset codec for SET / GET / DEL(DELETE) / EXPIRE / TTL / SCAN / SAVE /
//! MULTI / EXEC / DISCARD / INFO / TRACES / AUTH / CLUSTER SLOTS / ASKING /
//! WAIT.

use janus_types::{Command, Response};

use crate::{
    framing::{count_digits, find_crlf, parse_integer},
    DecodeOutcome, Serializer,
};

/// RESP serializer for the v1 command subset.
#[derive(Debug, Default, Clone, Copy)]
pub struct RespSerializer;

impl Serializer for RespSerializer {
    fn encode(&self, response: &Response) -> Vec<u8> {
        match response {
            Response::Empty => b"+OK\r\n".to_vec(),
            Response::Queued => b"+QUEUED\r\n".to_vec(),
            Response::Value(None) => b"$-1\r\n".to_vec(),
            Response::Deleted(true) => b":1\r\n".to_vec(),
            Response::Deleted(false) => b":0\r\n".to_vec(),
            Response::Integer(n) => {
                let mut buffer = Vec::new();
                buffer.push(b':');
                buffer.extend_from_slice(n.to_string().as_bytes());
                buffer.extend_from_slice(b"\r\n");
                buffer
            }
            Response::Error(message) => {
                let mut buffer = Vec::with_capacity(1 + message.len() + 2);
                buffer.push(b'-');
                buffer.extend_from_slice(message.as_bytes());
                buffer.extend_from_slice(b"\r\n");
                buffer
            }
            Response::Value(Some(payload)) => {
                let digits = count_digits(payload.len());
                let mut buffer = Vec::with_capacity(1 + digits + 2 + payload.len() + 2);
                buffer.push(b'$');
                buffer.extend_from_slice(payload.len().to_string().as_bytes());
                buffer.extend_from_slice(b"\r\n");
                buffer.extend_from_slice(payload);
                buffer.extend_from_slice(b"\r\n");
                buffer
            }
            Response::Array(items) => {
                let mut buffer = Vec::new();
                buffer.push(b'*');
                buffer.extend_from_slice(items.len().to_string().as_bytes());
                buffer.extend_from_slice(b"\r\n");
                for item in items {
                    buffer.extend_from_slice(&self.encode(item));
                }
                buffer
            }
        }
    }

    fn decode_one<'a>(&self, input: &'a [u8]) -> DecodeOutcome<'a> {
        if input.is_empty() {
            return DecodeOutcome::Incomplete;
        }
        if input[0] != b'*' {
            return DecodeOutcome::Invalid {
                message: "expected array",
            };
        }

        let mut cursor = 1usize;
        let Some(crlf) = find_crlf(&input[cursor..]) else {
            return DecodeOutcome::Incomplete;
        };
        let Ok(arg_count) = parse_integer(&input[cursor..cursor + crlf]) else {
            return DecodeOutcome::Invalid {
                message: "invalid array length",
            };
        };
        cursor += crlf + 2;

        if arg_count == 0 {
            return DecodeOutcome::Invalid {
                message: "empty array",
            };
        }

        let verb = match read_bulk(input, &mut cursor) {
            BulkRead::Ok(v) => v,
            BulkRead::Incomplete => return DecodeOutcome::Incomplete,
            BulkRead::Invalid => {
                return DecodeOutcome::Invalid {
                    message: "invalid bulk verb",
                }
            }
        };

        let verb_upper = normalize_verb(verb);

        match verb_upper.as_slice() {
            b"SET" => {
                if arg_count != 3 {
                    return DecodeOutcome::Invalid {
                        message: "SET arity",
                    };
                }
                let key = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(v) => v,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid SET key",
                        }
                    }
                };
                let value = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(v) => v,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid SET value",
                        }
                    }
                };
                DecodeOutcome::Ok {
                    command: Command::Set { key, value },
                    consumed: cursor,
                }
            }
            b"GET" => {
                if arg_count != 2 {
                    return DecodeOutcome::Invalid {
                        message: "GET arity",
                    };
                }
                let key = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(v) => v,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid GET key",
                        }
                    }
                };
                DecodeOutcome::Ok {
                    command: Command::Get { key },
                    consumed: cursor,
                }
            }
            b"DEL" | b"DELETE" => {
                if arg_count != 2 {
                    return DecodeOutcome::Invalid {
                        message: "DEL arity",
                    };
                }
                let key = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(v) => v,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid DEL key",
                        }
                    }
                };
                DecodeOutcome::Ok {
                    command: Command::Delete { key },
                    consumed: cursor,
                }
            }
            b"EXPIRE" => {
                if arg_count != 3 {
                    return DecodeOutcome::Invalid {
                        message: "EXPIRE arity",
                    };
                }
                let key = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(v) => v,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid EXPIRE key",
                        }
                    }
                };
                let seconds_bytes = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(v) => v,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid EXPIRE seconds",
                        }
                    }
                };
                let Ok(seconds) = parse_u64_decimal(seconds_bytes) else {
                    return DecodeOutcome::Invalid {
                        message: "EXPIRE seconds parse",
                    };
                };
                DecodeOutcome::Ok {
                    command: Command::Expire { key, seconds },
                    consumed: cursor,
                }
            }
            b"TTL" => {
                if arg_count != 2 {
                    return DecodeOutcome::Invalid {
                        message: "TTL arity",
                    };
                }
                let key = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(v) => v,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid TTL key",
                        }
                    }
                };
                DecodeOutcome::Ok {
                    command: Command::Ttl { key },
                    consumed: cursor,
                }
            }
            b"SCAN" => {
                if arg_count != 2 && arg_count != 4 {
                    return DecodeOutcome::Invalid {
                        message: "SCAN arity",
                    };
                }
                let cursor_bytes = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(value) => value,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid SCAN cursor",
                        }
                    }
                };
                let Ok(scan_cursor) = parse_u64_decimal(cursor_bytes) else {
                    return DecodeOutcome::Invalid {
                        message: "SCAN cursor parse",
                    };
                };
                let count = if arg_count == 2 {
                    10
                } else {
                    let option = match read_bulk(input, &mut cursor) {
                        BulkRead::Ok(value) => value,
                        BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                        BulkRead::Invalid => {
                            return DecodeOutcome::Invalid {
                                message: "invalid SCAN COUNT option",
                            }
                        }
                    };
                    if normalize_verb(option).as_slice() != b"COUNT" {
                        return DecodeOutcome::Invalid {
                            message: "SCAN COUNT keyword",
                        };
                    }
                    let count_bytes = match read_bulk(input, &mut cursor) {
                        BulkRead::Ok(value) => value,
                        BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                        BulkRead::Invalid => {
                            return DecodeOutcome::Invalid {
                                message: "invalid SCAN COUNT value",
                            }
                        }
                    };
                    let Ok(count) = parse_u64_decimal(count_bytes) else {
                        return DecodeOutcome::Invalid {
                            message: "SCAN COUNT parse",
                        };
                    };
                    if !(1..=1000).contains(&count) {
                        return DecodeOutcome::Invalid {
                            message: "SCAN COUNT range",
                        };
                    }
                    count as usize
                };
                DecodeOutcome::Ok {
                    command: Command::Scan {
                        cursor: scan_cursor,
                        count,
                    },
                    consumed: cursor,
                }
            }
            b"SAVE" => {
                if arg_count != 1 {
                    return DecodeOutcome::Invalid {
                        message: "SAVE arity",
                    };
                }
                DecodeOutcome::Ok {
                    command: Command::Save,
                    consumed: cursor,
                }
            }
            b"MULTI" => {
                if arg_count != 1 {
                    return DecodeOutcome::Invalid {
                        message: "MULTI arity",
                    };
                }
                DecodeOutcome::Ok {
                    command: Command::Multi,
                    consumed: cursor,
                }
            }
            b"EXEC" => {
                if arg_count != 1 {
                    return DecodeOutcome::Invalid {
                        message: "EXEC arity",
                    };
                }
                DecodeOutcome::Ok {
                    command: Command::Exec,
                    consumed: cursor,
                }
            }
            b"DISCARD" => {
                if arg_count != 1 {
                    return DecodeOutcome::Invalid {
                        message: "DISCARD arity",
                    };
                }
                DecodeOutcome::Ok {
                    command: Command::Discard,
                    consumed: cursor,
                }
            }
            b"INFO" => {
                if arg_count != 1 {
                    return DecodeOutcome::Invalid {
                        message: "INFO arity",
                    };
                }
                DecodeOutcome::Ok {
                    command: Command::Info,
                    consumed: cursor,
                }
            }
            b"TRACES" => {
                if arg_count != 1 {
                    return DecodeOutcome::Invalid {
                        message: "TRACES arity",
                    };
                }
                DecodeOutcome::Ok {
                    command: Command::Traces,
                    consumed: cursor,
                }
            }
            b"AUTH" => {
                // Password only; the `AUTH username password` form (arity 3) is not supported.
                if arg_count != 2 {
                    return DecodeOutcome::Invalid {
                        message: "AUTH arity",
                    };
                }
                let password = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(v) => v,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid AUTH password",
                        }
                    }
                };
                DecodeOutcome::Ok {
                    command: Command::Auth { password },
                    consumed: cursor,
                }
            }
            b"CLUSTER" => {
                if arg_count != 2 {
                    return DecodeOutcome::Invalid {
                        message: "CLUSTER arity",
                    };
                }
                let sub = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(v) => v,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid CLUSTER subcommand",
                        }
                    }
                };
                let sub_upper = normalize_verb(sub);
                if sub_upper.as_slice() != b"SLOTS" {
                    return DecodeOutcome::UnknownCommand {
                        name: format!("CLUSTER {}", String::from_utf8_lossy(sub)).into_bytes(),
                    };
                }
                DecodeOutcome::Ok {
                    command: Command::ClusterSlots,
                    consumed: cursor,
                }
            }
            b"ASKING" => {
                if arg_count != 1 {
                    return DecodeOutcome::Invalid {
                        message: "ASKING arity",
                    };
                }
                DecodeOutcome::Ok {
                    command: Command::Asking,
                    consumed: cursor,
                }
            }
            b"WAIT" => {
                if arg_count != 3 {
                    return DecodeOutcome::Invalid {
                        message: "WAIT arity",
                    };
                }
                let numreplicas_bytes = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(v) => v,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid WAIT numreplicas",
                        }
                    }
                };
                let timeout_bytes = match read_bulk(input, &mut cursor) {
                    BulkRead::Ok(v) => v,
                    BulkRead::Incomplete => return DecodeOutcome::Incomplete,
                    BulkRead::Invalid => {
                        return DecodeOutcome::Invalid {
                            message: "invalid WAIT timeout",
                        }
                    }
                };
                let Ok(numreplicas) = parse_u64_decimal(numreplicas_bytes) else {
                    return DecodeOutcome::Invalid {
                        message: "WAIT numreplicas parse",
                    };
                };
                let Ok(timeout_ms) = parse_u64_decimal(timeout_bytes) else {
                    return DecodeOutcome::Invalid {
                        message: "WAIT timeout parse",
                    };
                };
                DecodeOutcome::Ok {
                    command: Command::Wait {
                        numreplicas,
                        timeout_ms,
                    },
                    consumed: cursor,
                }
            }
            _ => DecodeOutcome::UnknownCommand {
                name: verb.to_vec(),
            },
        }
    }
}

enum BulkRead<'a> {
    Ok(&'a [u8]),
    Incomplete,
    Invalid,
}

fn read_bulk<'a>(input: &'a [u8], cursor: &mut usize) -> BulkRead<'a> {
    if *cursor >= input.len() {
        return BulkRead::Incomplete;
    }
    if input[*cursor] != b'$' {
        return BulkRead::Invalid;
    }
    let after_dollar = *cursor + 1;
    let Some(crlf) = find_crlf(&input[after_dollar..]) else {
        return BulkRead::Incomplete;
    };
    let Ok(len) = parse_integer(&input[after_dollar..after_dollar + crlf]) else {
        return BulkRead::Invalid;
    };
    let payload_start = after_dollar + crlf + 2;
    if payload_start + len + 2 > input.len() {
        return BulkRead::Incomplete;
    }
    if &input[payload_start + len..payload_start + len + 2] != b"\r\n" {
        return BulkRead::Invalid;
    }
    let payload = &input[payload_start..payload_start + len];
    *cursor = payload_start + len + 2;
    BulkRead::Ok(payload)
}

fn normalize_verb(verb: &[u8]) -> Vec<u8> {
    verb.iter().map(|b| b.to_ascii_uppercase()).collect()
}

/// Parse an unsigned decimal integer from ASCII digits (EXPIRE seconds).
fn parse_u64_decimal(slice: &[u8]) -> Result<u64, ()> {
    if slice.is_empty() {
        return Err(());
    }
    let mut num: u64 = 0;
    for &b in slice {
        if !b.is_ascii_digit() {
            return Err(());
        }
        num = num
            .checked_mul(10)
            .and_then(|n| n.checked_add((b - b'0') as u64))
            .ok_or(())?;
    }
    Ok(num)
}

#[cfg(test)]
mod tests {
    use super::*;
    use janus_storage::memory::MemoryStorageEngine;

    use janus_kernel::Kernel;

    const SET_FIXTURE: &[u8] = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
    const GET_FIXTURE: &[u8] = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
    const DEL_FIXTURE: &[u8] = b"*2\r\n$3\r\nDEL\r\n$3\r\nkey\r\n";
    const EXPIRE_FIXTURE: &[u8] = b"*3\r\n$6\r\nEXPIRE\r\n$3\r\nkey\r\n$2\r\n10\r\n";
    const TTL_FIXTURE: &[u8] = b"*2\r\n$3\r\nTTL\r\n$3\r\nkey\r\n";
    const SCAN_DEFAULT_FIXTURE: &[u8] = b"*2\r\n$4\r\nSCAN\r\n$1\r\n7\r\n";
    const SCAN_COUNT_FIXTURE: &[u8] =
        b"*4\r\n$4\r\nSCAN\r\n$1\r\n7\r\n$5\r\ncount\r\n$2\r\n25\r\n";
    const SCAN_MAX_COUNT_FIXTURE: &[u8] =
        b"*4\r\n$4\r\nSCAN\r\n$1\r\n7\r\n$5\r\nCOUNT\r\n$4\r\n1000\r\n";
    const SAVE_FIXTURE: &[u8] = b"*1\r\n$4\r\nSAVE\r\n";
    const MULTI_FIXTURE: &[u8] = b"*1\r\n$5\r\nMULTI\r\n";
    const EXEC_FIXTURE: &[u8] = b"*1\r\n$4\r\nEXEC\r\n";
    const DISCARD_FIXTURE: &[u8] = b"*1\r\n$7\r\nDISCARD\r\n";
    const INFO_FIXTURE: &[u8] = b"*1\r\n$4\r\nINFO\r\n";
    const TRACES_FIXTURE: &[u8] = b"*1\r\n$6\r\nTRACES\r\n";
    const AUTH_FIXTURE: &[u8] = b"*2\r\n$4\r\nAUTH\r\n$6\r\ns3cret\r\n";
    const CLUSTER_SLOTS_FIXTURE: &[u8] = b"*2\r\n$7\r\nCLUSTER\r\n$5\r\nSLOTS\r\n";

    #[test]
    fn decode_set_fixture() {
        let s = RespSerializer;
        match s.decode_one(SET_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Set { key, value },
                consumed,
            } => {
                assert_eq!(key, b"key");
                assert_eq!(value, b"value");
                assert_eq!(consumed, SET_FIXTURE.len());
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn decode_get_and_del_fixtures() {
        let s = RespSerializer;
        match s.decode_one(GET_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Get { key },
                consumed,
            } => {
                assert_eq!(key, b"key");
                assert_eq!(consumed, GET_FIXTURE.len());
            }
            other => panic!("unexpected {other:?}"),
        }
        match s.decode_one(DEL_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Delete { key },
                ..
            } => assert_eq!(key, b"key"),
            other => panic!("unexpected {other:?}"),
        }
        let delete = b"*2\r\n$6\r\nDELETE\r\n$3\r\nkey\r\n";
        assert!(matches!(
            s.decode_one(delete),
            DecodeOutcome::Ok {
                command: Command::Delete { .. },
                ..
            }
        ));
    }

    #[test]
    fn encode_response_variants() {
        let s = RespSerializer;
        assert_eq!(s.encode(&Response::Empty), b"+OK\r\n");
        assert_eq!(s.encode(&Response::Queued), b"+QUEUED\r\n");
        assert_eq!(s.encode(&Response::Value(None)), b"$-1\r\n");
        assert_eq!(s.encode(&Response::Deleted(true)), b":1\r\n");
        assert_eq!(s.encode(&Response::Deleted(false)), b":0\r\n");
        assert_eq!(s.encode(&Response::Integer(1)), b":1\r\n");
        assert_eq!(s.encode(&Response::Integer(-1)), b":-1\r\n");
        assert_eq!(s.encode(&Response::Integer(-2)), b":-2\r\n");
        assert_eq!(
            s.encode(&Response::Error("ERR save failed".into())),
            b"-ERR save failed\r\n"
        );
        assert_eq!(
            s.encode(&Response::Value(Some(b"value".to_vec()))),
            b"$5\r\nvalue\r\n"
        );
        assert_eq!(
            s.encode(&Response::Value(Some(b"a\r\nb".to_vec()))),
            b"$4\r\na\r\nb\r\n"
        );
        assert_eq!(
            s.encode(&Response::Array(vec![Response::Empty, Response::Integer(1)])),
            b"*2\r\n+OK\r\n:1\r\n"
        );
        assert_eq!(
            s.encode(&Response::Array(vec![
                Response::Value(Some(b"2".to_vec())),
                Response::Array(vec![
                    Response::Value(Some(b"alpha".to_vec())),
                    Response::Value(Some(b"beta".to_vec())),
                ]),
            ])),
            b"*2\r\n$1\r\n2\r\n*2\r\n$5\r\nalpha\r\n$4\r\nbeta\r\n"
        );
    }

    #[test]
    fn decode_expire_fixture() {
        let s = RespSerializer;
        match s.decode_one(EXPIRE_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Expire { key, seconds },
                consumed,
            } => {
                assert_eq!(key, b"key");
                assert_eq!(seconds, 10);
                assert_eq!(consumed, EXPIRE_FIXTURE.len());
            }
            other => panic!("unexpected {other:?}"),
        }
        let lower = b"*3\r\n$6\r\nexpire\r\n$3\r\nkey\r\n$1\r\n0\r\n";
        assert!(matches!(
            s.decode_one(lower),
            DecodeOutcome::Ok {
                command: Command::Expire { seconds: 0, .. },
                ..
            }
        ));
    }

    #[test]
    fn decode_ttl_fixture() {
        let s = RespSerializer;
        match s.decode_one(TTL_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Ttl { key },
                consumed,
            } => {
                assert_eq!(key, b"key");
                assert_eq!(consumed, TTL_FIXTURE.len());
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn decode_scan_default_and_count_fixtures() {
        let s = RespSerializer;
        assert!(matches!(
            s.decode_one(SCAN_DEFAULT_FIXTURE),
            DecodeOutcome::Ok {
                command: Command::Scan { cursor: 7, count: 10 },
                consumed
            } if consumed == SCAN_DEFAULT_FIXTURE.len()
        ));
        assert!(matches!(
            s.decode_one(SCAN_COUNT_FIXTURE),
            DecodeOutcome::Ok {
                command: Command::Scan { cursor: 7, count: 25 },
                consumed
            } if consumed == SCAN_COUNT_FIXTURE.len()
        ));
        assert!(matches!(
            s.decode_one(SCAN_MAX_COUNT_FIXTURE),
            DecodeOutcome::Ok {
                command: Command::Scan { cursor: 7, count: 1000 },
                consumed
            } if consumed == SCAN_MAX_COUNT_FIXTURE.len()
        ));
    }

    #[test]
    fn scan_invalid_arguments_have_stable_errors() {
        let s = RespSerializer;
        for (input, expected) in [
            (b"*1\r\n$4\r\nSCAN\r\n".as_slice(), "SCAN arity"),
            (
                b"*2\r\n$4\r\nSCAN\r\n$1\r\nx\r\n".as_slice(),
                "SCAN cursor parse",
            ),
            (
                b"*2\r\n$4\r\nSCAN\r\n$20\r\n18446744073709551616\r\n".as_slice(),
                "SCAN cursor parse",
            ),
            (
                b"*4\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nMATCH\r\n$1\r\nx\r\n".as_slice(),
                "SCAN COUNT keyword",
            ),
            (
                b"*4\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nCOUNT\r\n$1\r\n0\r\n".as_slice(),
                "SCAN COUNT range",
            ),
            (
                b"*4\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nCOUNT\r\n$4\r\n1001\r\n".as_slice(),
                "SCAN COUNT range",
            ),
            (
                b"*4\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nCOUNT\r\n$1\r\nx\r\n".as_slice(),
                "SCAN COUNT parse",
            ),
        ] {
            assert_eq!(
                s.decode_one(input),
                DecodeOutcome::Invalid { message: expected }
            );
        }
    }

    #[test]
    fn scan_round_trip_encodes_multiple_pages() {
        let s = RespSerializer;
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        for key in [b"alpha".as_slice(), b"beta".as_slice()] {
            kernel.execute(&Command::Set { key, value: b"v" });
        }

        let DecodeOutcome::Ok { command, .. } = s.decode_one(
            b"*4\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nCOUNT\r\n$1\r\n1\r\n",
        ) else {
            panic!("first SCAN decode");
        };
        assert_eq!(
            s.encode(&kernel.execute(&command)),
            b"*2\r\n$1\r\n1\r\n*1\r\n$5\r\nalpha\r\n"
        );

        let DecodeOutcome::Ok { command, .. } = s.decode_one(
            b"*4\r\n$4\r\nSCAN\r\n$1\r\n1\r\n$5\r\nCOUNT\r\n$1\r\n1\r\n",
        ) else {
            panic!("continuation SCAN decode");
        };
        assert_eq!(
            s.encode(&kernel.execute(&command)),
            b"*2\r\n$1\r\n0\r\n*1\r\n$4\r\nbeta\r\n"
        );
    }

    #[test]
    fn decode_save_fixture() {
        let s = RespSerializer;
        match s.decode_one(SAVE_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Save,
                consumed,
            } => assert_eq!(consumed, SAVE_FIXTURE.len()),
            other => panic!("unexpected {other:?}"),
        }
        let lower = b"*1\r\n$4\r\nsave\r\n";
        assert!(matches!(
            s.decode_one(lower),
            DecodeOutcome::Ok {
                command: Command::Save,
                ..
            }
        ));
        let mixed = b"*1\r\n$4\r\nSave\r\n";
        assert!(matches!(
            s.decode_one(mixed),
            DecodeOutcome::Ok {
                command: Command::Save,
                ..
            }
        ));
    }

    #[test]
    fn decode_multi_exec_discard_fixtures() {
        let s = RespSerializer;
        match s.decode_one(MULTI_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Multi,
                consumed,
            } => assert_eq!(consumed, MULTI_FIXTURE.len()),
            other => panic!("unexpected {other:?}"),
        }
        match s.decode_one(EXEC_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Exec,
                consumed,
            } => assert_eq!(consumed, EXEC_FIXTURE.len()),
            other => panic!("unexpected {other:?}"),
        }
        match s.decode_one(DISCARD_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Discard,
                consumed,
            } => assert_eq!(consumed, DISCARD_FIXTURE.len()),
            other => panic!("unexpected {other:?}"),
        }
        assert!(matches!(
            s.decode_one(b"*1\r\n$5\r\nmulti\r\n"),
            DecodeOutcome::Ok {
                command: Command::Multi,
                ..
            }
        ));
        assert!(matches!(
            s.decode_one(b"*1\r\n$4\r\nExec\r\n"),
            DecodeOutcome::Ok {
                command: Command::Exec,
                ..
            }
        ));
        assert!(matches!(
            s.decode_one(b"*1\r\n$7\r\ndiscard\r\n"),
            DecodeOutcome::Ok {
                command: Command::Discard,
                ..
            }
        ));
    }

    #[test]
    fn multi_exec_discard_wrong_arity_is_invalid() {
        let s = RespSerializer;
        assert!(matches!(
            s.decode_one(b"*2\r\n$5\r\nMULTI\r\n$3\r\nkey\r\n"),
            DecodeOutcome::Invalid {
                message: "MULTI arity"
            }
        ));
        assert!(matches!(
            s.decode_one(b"*2\r\n$4\r\nEXEC\r\n$3\r\nkey\r\n"),
            DecodeOutcome::Invalid {
                message: "EXEC arity"
            }
        ));
        assert!(matches!(
            s.decode_one(b"*2\r\n$7\r\nDISCARD\r\n$3\r\nkey\r\n"),
            DecodeOutcome::Invalid {
                message: "DISCARD arity"
            }
        ));
    }

    #[test]
    fn decode_info_fixture() {
        let s = RespSerializer;
        match s.decode_one(INFO_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Info,
                consumed,
            } => assert_eq!(consumed, INFO_FIXTURE.len()),
            other => panic!("unexpected {other:?}"),
        }
        assert!(matches!(
            s.decode_one(b"*1\r\n$4\r\ninfo\r\n"),
            DecodeOutcome::Ok {
                command: Command::Info,
                ..
            }
        ));
        assert!(matches!(
            s.decode_one(b"*1\r\n$4\r\nInfo\r\n"),
            DecodeOutcome::Ok {
                command: Command::Info,
                ..
            }
        ));
    }

    #[test]
    fn info_wrong_arity_is_invalid() {
        let s = RespSerializer;
        assert!(matches!(
            s.decode_one(b"*2\r\n$4\r\nINFO\r\n$7\r\ndefault\r\n"),
            DecodeOutcome::Invalid {
                message: "INFO arity"
            }
        ));
    }

    #[test]
    fn encode_info_value_is_bulk_string() {
        let s = RespSerializer;
        let payload = b"# Stats\ntotal_commands:1\nkeyspace_hits:0\nkeyspace_misses:0\n";
        let encoded = s.encode(&Response::Value(Some(payload.to_vec())));
        let mut expected = Vec::new();
        expected.extend_from_slice(format!("${}\r\n", payload.len()).as_bytes());
        expected.extend_from_slice(payload);
        expected.extend_from_slice(b"\r\n");
        assert_eq!(encoded, expected);
    }

    #[test]
    fn decode_info_kernel_roundtrip_contains_stats() {
        let s = RespSerializer;
        let mut kernel = Kernel::new(MemoryStorageEngine::new());

        let DecodeOutcome::Ok {
            command: set_cmd, ..
        } = s.decode_one(SET_FIXTURE)
        else {
            panic!("set decode");
        };
        assert_eq!(s.encode(&kernel.execute(&set_cmd)), b"+OK\r\n");

        let DecodeOutcome::Ok {
            command: get_cmd, ..
        } = s.decode_one(GET_FIXTURE)
        else {
            panic!("get decode");
        };
        assert_eq!(s.encode(&kernel.execute(&get_cmd)), b"$5\r\nvalue\r\n");

        let DecodeOutcome::Ok {
            command: info_cmd, ..
        } = s.decode_one(INFO_FIXTURE)
        else {
            panic!("info decode");
        };
        let encoded = s.encode(&kernel.execute(&info_cmd));
        assert!(encoded.starts_with(b"$"), "expected bulk string, got {encoded:?}");
        let body = String::from_utf8_lossy(&encoded);
        assert!(body.contains("total_commands:"), "{body}");
        assert!(body.contains("keyspace_hits:1"), "{body}");
        assert!(body.contains("# Stats\n") || body.contains("# Stats\r\n"), "{body}");
    }

    #[test]
    fn decode_traces_fixture() {
        let s = RespSerializer;
        match s.decode_one(TRACES_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Traces,
                consumed,
            } => assert_eq!(consumed, TRACES_FIXTURE.len()),
            other => panic!("unexpected {other:?}"),
        }
        assert!(matches!(
            s.decode_one(b"*1\r\n$6\r\ntraces\r\n"),
            DecodeOutcome::Ok {
                command: Command::Traces,
                ..
            }
        ));
        assert!(matches!(
            s.decode_one(b"*1\r\n$6\r\nTraces\r\n"),
            DecodeOutcome::Ok {
                command: Command::Traces,
                ..
            }
        ));
    }

    #[test]
    fn traces_wrong_arity_is_invalid() {
        let s = RespSerializer;
        assert!(matches!(
            s.decode_one(b"*2\r\n$6\r\nTRACES\r\n$3\r\nall\r\n"),
            DecodeOutcome::Invalid {
                message: "TRACES arity"
            }
        ));
    }

    #[test]
    fn encode_traces_value_is_bulk_string() {
        let s = RespSerializer;
        let payload = b"# Traces\n1 SET\n2 GET\n";
        let encoded = s.encode(&Response::Value(Some(payload.to_vec())));
        let mut expected = Vec::new();
        expected.extend_from_slice(format!("${}\r\n", payload.len()).as_bytes());
        expected.extend_from_slice(payload);
        expected.extend_from_slice(b"\r\n");
        assert_eq!(encoded, expected);
    }

    #[test]
    fn decode_traces_kernel_roundtrip_contains_spans() {
        let s = RespSerializer;
        let mut kernel = Kernel::new(MemoryStorageEngine::new());

        let DecodeOutcome::Ok {
            command: set_cmd, ..
        } = s.decode_one(SET_FIXTURE)
        else {
            panic!("set decode");
        };
        assert_eq!(s.encode(&kernel.execute(&set_cmd)), b"+OK\r\n");

        let DecodeOutcome::Ok {
            command: get_cmd, ..
        } = s.decode_one(GET_FIXTURE)
        else {
            panic!("get decode");
        };
        assert_eq!(s.encode(&kernel.execute(&get_cmd)), b"$5\r\nvalue\r\n");

        let DecodeOutcome::Ok {
            command: traces_cmd, ..
        } = s.decode_one(TRACES_FIXTURE)
        else {
            panic!("traces decode");
        };
        let encoded = s.encode(&kernel.execute(&traces_cmd));
        assert!(encoded.starts_with(b"$"), "expected bulk string, got {encoded:?}");
        let body = String::from_utf8_lossy(&encoded);
        assert!(body.contains("# Traces\n") || body.contains("# Traces\r\n"), "{body}");
        assert!(body.contains("SET"), "{body}");
        assert!(body.contains("GET"), "{body}");
        assert!(body.contains("TRACES"), "{body}");
    }

    #[test]
    fn encode_queued_and_array_exec_results() {
        let s = RespSerializer;
        assert_eq!(s.encode(&Response::Queued), b"+QUEUED\r\n");
        assert_eq!(s.encode(&Response::Array(vec![])), b"*0\r\n");
        assert_eq!(
            s.encode(&Response::Array(vec![
                Response::Empty,
                Response::Value(Some(b"v".to_vec())),
                Response::Integer(1),
            ])),
            b"*3\r\n+OK\r\n$1\r\nv\r\n:1\r\n"
        );
    }

    #[test]
    fn decode_multi_set_exec_kernel_roundtrip() {
        let s = RespSerializer;
        let mut kernel = Kernel::new(MemoryStorageEngine::new());

        let DecodeOutcome::Ok {
            command: multi, ..
        } = s.decode_one(MULTI_FIXTURE)
        else {
            panic!("multi decode");
        };
        assert_eq!(s.encode(&kernel.execute(&multi)), b"+OK\r\n");

        let DecodeOutcome::Ok {
            command: set_cmd, ..
        } = s.decode_one(SET_FIXTURE)
        else {
            panic!("set decode");
        };
        assert_eq!(s.encode(&kernel.execute(&set_cmd)), b"+QUEUED\r\n");

        let DecodeOutcome::Ok {
            command: exec, ..
        } = s.decode_one(EXEC_FIXTURE)
        else {
            panic!("exec decode");
        };
        assert_eq!(
            s.encode(&kernel.execute(&exec)),
            b"*1\r\n+OK\r\n"
        );

        let DecodeOutcome::Ok {
            command: get_cmd, ..
        } = s.decode_one(GET_FIXTURE)
        else {
            panic!("get decode");
        };
        assert_eq!(s.encode(&kernel.execute(&get_cmd)), b"$5\r\nvalue\r\n");
    }

    #[test]
    fn save_wrong_arity_is_invalid() {
        let s = RespSerializer;
        let arity = b"*2\r\n$4\r\nSAVE\r\n$3\r\nkey\r\n";
        assert!(matches!(
            s.decode_one(arity),
            DecodeOutcome::Invalid {
                message: "SAVE arity"
            }
        ));
    }

    #[test]
    fn expire_wrong_arity_and_bad_seconds_are_invalid() {
        let s = RespSerializer;
        let arity = b"*2\r\n$6\r\nEXPIRE\r\n$3\r\nkey\r\n";
        assert!(matches!(
            s.decode_one(arity),
            DecodeOutcome::Invalid {
                message: "EXPIRE arity"
            }
        ));
        let bad_secs = b"*3\r\n$6\r\nEXPIRE\r\n$3\r\nkey\r\n$3\r\nabc\r\n";
        assert!(matches!(
            s.decode_one(bad_secs),
            DecodeOutcome::Invalid {
                message: "EXPIRE seconds parse"
            }
        ));
        let ttl_arity = b"*3\r\n$3\r\nTTL\r\n$3\r\nkey\r\n$1\r\nx\r\n";
        assert!(matches!(
            s.decode_one(ttl_arity),
            DecodeOutcome::Invalid {
                message: "TTL arity"
            }
        ));
    }

    #[test]
    fn truncated_set_is_incomplete() {
        let s = RespSerializer;
        let partial = &SET_FIXTURE[..SET_FIXTURE.len() - 3];
        assert_eq!(s.decode_one(partial), DecodeOutcome::Incomplete);
    }

    #[test]
    fn unknown_verb_is_unknown_command() {
        let s = RespSerializer;
        let input = b"*2\r\n$4\r\nPING\r\n$3\r\nkey\r\n";
        match s.decode_one(input) {
            DecodeOutcome::UnknownCommand { name } => assert_eq!(name, b"PING"),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn wrong_arity_is_invalid() {
        let s = RespSerializer;
        // SET with only one bulk after verb → arity 2 instead of 3
        let input = b"*2\r\n$3\r\nSET\r\n$3\r\nkey\r\n";
        assert!(matches!(
            s.decode_one(input),
            DecodeOutcome::Invalid { message: "SET arity" }
        ));
    }

    #[test]
    fn decode_kernel_encode_roundtrip() {
        let s = RespSerializer;
        let mut kernel = Kernel::new(MemoryStorageEngine::new());

        let DecodeOutcome::Ok {
            command: set_cmd, ..
        } = s.decode_one(SET_FIXTURE)
        else {
            panic!("set decode");
        };
        let set_resp = kernel.execute(&set_cmd);
        assert_eq!(s.encode(&set_resp), b"+OK\r\n");

        let DecodeOutcome::Ok {
            command: get_cmd, ..
        } = s.decode_one(GET_FIXTURE)
        else {
            panic!("get decode");
        };
        let get_resp = kernel.execute(&get_cmd);
        assert_eq!(s.encode(&get_resp), b"$5\r\nvalue\r\n");
    }

    #[test]
    fn decode_auth_fixture() {
        let s = RespSerializer;
        match s.decode_one(AUTH_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::Auth { password },
                consumed,
            } => {
                assert_eq!(password, b"s3cret");
                assert_eq!(consumed, AUTH_FIXTURE.len());
            }
            other => panic!("unexpected {other:?}"),
        }
        assert!(matches!(
            s.decode_one(b"*2\r\n$4\r\nauth\r\n$1\r\nx\r\n"),
            DecodeOutcome::Ok {
                command: Command::Auth { password: b"x" },
                ..
            }
        ));
        assert!(matches!(
            s.decode_one(b"*2\r\n$4\r\nAuth\r\n$0\r\n\r\n"),
            DecodeOutcome::Ok {
                command: Command::Auth { password: b"" },
                ..
            }
        ));
    }

    #[test]
    fn auth_wrong_arity_is_invalid() {
        let s = RespSerializer;
        assert!(matches!(
            s.decode_one(b"*1\r\n$4\r\nAUTH\r\n"),
            DecodeOutcome::Invalid {
                message: "AUTH arity"
            }
        ));
        // `AUTH username password` (ACL form) is rejected in this phase.
        assert!(matches!(
            s.decode_one(b"*3\r\n$4\r\nAUTH\r\n$7\r\ndefault\r\n$6\r\ns3cret\r\n"),
            DecodeOutcome::Invalid {
                message: "AUTH arity"
            }
        ));
    }

    #[test]
    fn truncated_auth_is_incomplete() {
        let s = RespSerializer;
        let partial = &AUTH_FIXTURE[..AUTH_FIXTURE.len() - 3];
        assert_eq!(s.decode_one(partial), DecodeOutcome::Incomplete);
    }

    #[test]
    fn encode_auth_responses() {
        let s = RespSerializer;
        assert_eq!(s.encode(&Response::Empty), b"+OK\r\n");
        assert_eq!(
            s.encode(&Response::Error("ERR invalid password".into())),
            b"-ERR invalid password\r\n"
        );
        assert_eq!(
            s.encode(&Response::Error(
                "ERR AUTH called without any password configured".into()
            )),
            b"-ERR AUTH called without any password configured\r\n"
        );
    }

    #[test]
    fn decode_auth_kernel_roundtrip() {
        let s = RespSerializer;
        let decode = |input: &'static [u8]| match s.decode_one(input) {
            DecodeOutcome::Ok { command, .. } => command,
            other => panic!("unexpected {other:?}"),
        };

        let mut open = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(
            s.encode(&open.execute(&decode(AUTH_FIXTURE))),
            b"-ERR AUTH called without any password configured\r\n"
        );

        let mut protected = Kernel::new(MemoryStorageEngine::new()).with_requirepass("s3cret");
        assert_eq!(
            s.encode(&protected.execute(&decode(b"*2\r\n$4\r\nAUTH\r\n$5\r\nwrong\r\n"))),
            b"-ERR invalid password\r\n"
        );
        assert_eq!(
            s.encode(&protected.execute(&decode(AUTH_FIXTURE))),
            b"+OK\r\n"
        );
    }

    #[test]
    fn decode_cluster_slots_fixture() {
        let s = RespSerializer;
        match s.decode_one(CLUSTER_SLOTS_FIXTURE) {
            DecodeOutcome::Ok {
                command: Command::ClusterSlots,
                consumed,
            } => assert_eq!(consumed, CLUSTER_SLOTS_FIXTURE.len()),
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(
            s.decode_one(b"*2\r\n$7\r\nCLUSTER\r\n$5\r\nNODES\r\n"),
            DecodeOutcome::UnknownCommand {
                name: b"CLUSTER NODES".to_vec()
            }
        );
        assert_eq!(
            s.decode_one(b"*1\r\n$7\r\nCLUSTER\r\n"),
            DecodeOutcome::Invalid {
                message: "CLUSTER arity"
            }
        );
    }

    #[test]
    fn decode_asking_fixture() {
        let s = RespSerializer;
        const ASKING: &[u8] = b"*1\r\n$6\r\nASKING\r\n";
        match s.decode_one(ASKING) {
            DecodeOutcome::Ok {
                command: Command::Asking,
                consumed,
            } => assert_eq!(consumed, ASKING.len()),
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(
            s.decode_one(b"*2\r\n$6\r\nASKING\r\n$3\r\nxxx\r\n"),
            DecodeOutcome::Invalid {
                message: "ASKING arity"
            }
        );
    }

    #[test]
    fn decode_wait_fixture() {
        let s = RespSerializer;
        const WAIT: &[u8] = b"*3\r\n$4\r\nWAIT\r\n$1\r\n1\r\n$4\r\n1000\r\n";
        match s.decode_one(WAIT) {
            DecodeOutcome::Ok {
                command:
                    Command::Wait {
                        numreplicas: 1,
                        timeout_ms: 1000,
                    },
                consumed,
            } => assert_eq!(consumed, WAIT.len()),
            other => panic!("unexpected {other:?}"),
        }
        match s.decode_one(b"*3\r\n$4\r\nwait\r\n$1\r\n2\r\n$1\r\n0\r\n") {
            DecodeOutcome::Ok {
                command:
                    Command::Wait {
                        numreplicas: 2,
                        timeout_ms: 0,
                    },
                ..
            } => {}
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(
            s.decode_one(b"*2\r\n$4\r\nWAIT\r\n$1\r\n1\r\n"),
            DecodeOutcome::Invalid {
                message: "WAIT arity"
            }
        );
        assert_eq!(
            s.encode(&Response::Integer(1)),
            b":1\r\n"
        );
    }

    #[test]
    fn encode_moved_and_crossslot_errors() {
        let s = RespSerializer;
        assert_eq!(
            s.encode(&Response::Error("MOVED 12182 127.0.0.1:7001".into())),
            b"-MOVED 12182 127.0.0.1:7001\r\n"
        );
        assert_eq!(
            s.encode(&Response::Error("ASK 12182 127.0.0.1:7001".into())),
            b"-ASK 12182 127.0.0.1:7001\r\n"
        );
        assert_eq!(
            s.encode(&Response::Error(
                "CROSSSLOT Keys in request don't hash to the same slot".into()
            )),
            b"-CROSSSLOT Keys in request don't hash to the same slot\r\n"
        );
    }

    #[test]
    fn encode_cluster_slots_nested_array() {
        let s = RespSerializer;
        let response = Response::Array(vec![Response::Array(vec![
            Response::Integer(0),
            Response::Integer(8191),
            Response::Array(vec![
                Response::Value(Some(b"127.0.0.1".to_vec())),
                Response::Integer(7000),
            ]),
        ])]);
        assert_eq!(
            s.encode(&response),
            b"*1\r\n*3\r\n:0\r\n:8191\r\n*2\r\n$9\r\n127.0.0.1\r\n:7000\r\n"
        );
    }
}
