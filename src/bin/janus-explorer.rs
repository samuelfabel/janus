use std::{
    env,
    io::{self, BufRead, BufReader, Write},
    net::{SocketAddr, TcpStream, ToSocketAddrs},
    process::ExitCode,
    time::Duration,
};

const DEFAULT_ENDPOINT: &str = "127.0.0.1:6380";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_RESP_LINE: usize = 64 * 1024;
const MAX_RESP_ARRAY_ITEMS: usize = 1_002;
const MAX_RESP_NESTING: usize = 4;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("janus-explorer: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), String> {
    let args: Vec<String> = env::args().skip(1).collect();
    let env_endpoint = env::var("JANUS_ENDPOINT").ok();
    let endpoint = resolve_endpoint(&args, env_endpoint.as_deref())?;
    let mut connection = RespConnection::connect(&endpoint)?;
    let stdin = io::stdin();
    let stdout = io::stdout();
    run_prompt(&mut connection, stdin.lock(), stdout.lock())
}

fn resolve_endpoint(args: &[String], env_endpoint: Option<&str>) -> Result<String, String> {
    let mut cli_endpoint = None;
    let mut index = 0;

    while index < args.len() {
        if args[index] != "--endpoint" {
            return Err(format!(
                "unknown argument '{}'; expected --endpoint HOST:PORT",
                args[index]
            ));
        }
        if cli_endpoint.is_some() {
            return Err("--endpoint may only be provided once".into());
        }
        let value = args
            .get(index + 1)
            .ok_or_else(|| "--endpoint requires HOST:PORT".to_string())?;
        cli_endpoint = Some(value.clone());
        index += 2;
    }

    let endpoint = cli_endpoint
        .or_else(|| env_endpoint.map(str::to_owned))
        .unwrap_or_else(|| DEFAULT_ENDPOINT.to_owned());
    resolve_addresses(&endpoint)?;
    Ok(endpoint)
}

fn resolve_addresses(endpoint: &str) -> Result<Vec<SocketAddr>, String> {
    if endpoint.is_empty() || endpoint.trim() != endpoint {
        return Err(format!("invalid endpoint '{endpoint}'; expected HOST:PORT"));
    }

    let addresses: Vec<SocketAddr> = endpoint
        .to_socket_addrs()
        .map_err(|error| format!("invalid endpoint '{endpoint}': {error}"))?
        .collect();
    if addresses.is_empty() {
        return Err(format!(
            "invalid endpoint '{endpoint}': no addresses resolved"
        ));
    }
    Ok(addresses)
}

struct RespConnection {
    writer: TcpStream,
    reader: BufReader<TcpStream>,
}

impl RespConnection {
    fn connect(endpoint: &str) -> Result<Self, String> {
        let addresses = resolve_addresses(endpoint)?;
        let mut last_error = None;

        for address in addresses {
            match TcpStream::connect_timeout(&address, CONNECT_TIMEOUT) {
                Ok(stream) => {
                    stream
                        .set_read_timeout(Some(IO_TIMEOUT))
                        .map_err(|error| format!("could not configure read timeout: {error}"))?;
                    stream
                        .set_write_timeout(Some(IO_TIMEOUT))
                        .map_err(|error| format!("could not configure write timeout: {error}"))?;
                    let reader = stream
                        .try_clone()
                        .map_err(|error| format!("could not prepare RESP reader: {error}"))?;
                    return Ok(Self {
                        writer: stream,
                        reader: BufReader::new(reader),
                    });
                }
                Err(error) => last_error = Some(error),
            }
        }

        let detail = last_error
            .map(|error| error.to_string())
            .unwrap_or_else(|| "no connection address was available".into());
        Err(format!("could not connect to {endpoint}: {detail}"))
    }

    fn request(&mut self, arguments: &[&[u8]]) -> Result<Reply, String> {
        self.writer
            .write_all(&encode_request(arguments))
            .and_then(|()| self.writer.flush())
            .map_err(|error| format!("RESP write failed: {error}"))?;
        read_reply(&mut self.reader)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Reply {
    Simple,
    Error(Vec<u8>),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<Reply>),
}

fn encode_request(arguments: &[&[u8]]) -> Vec<u8> {
    let mut encoded = format!("*{}\r\n", arguments.len()).into_bytes();
    for argument in arguments {
        encoded.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        encoded.extend_from_slice(argument);
        encoded.extend_from_slice(b"\r\n");
    }
    encoded
}

fn read_reply(reader: &mut impl BufRead) -> Result<Reply, String> {
    read_reply_at_depth(reader, 0)
}

fn read_reply_at_depth(reader: &mut impl BufRead, depth: usize) -> Result<Reply, String> {
    let line = read_crlf_line(reader)?;
    let Some((&marker, payload)) = line.split_first() else {
        return Err("invalid empty RESP response".into());
    };

    match marker {
        b'+' => Ok(Reply::Simple),
        b'-' => Ok(Reply::Error(payload.to_vec())),
        b':' => Ok(Reply::Integer(parse_resp_integer(payload)?)),
        b'$' => {
            let length = parse_resp_integer(payload)?;
            if length == -1 {
                return Ok(Reply::Bulk(None));
            }
            if length < 0 {
                return Err(format!("invalid RESP bulk length {length}"));
            }
            let length = usize::try_from(length)
                .map_err(|_| "RESP bulk length does not fit this platform".to_string())?;
            let mut bytes = Vec::new();
            bytes
                .try_reserve_exact(length)
                .map_err(|error| format!("cannot allocate RESP bulk payload: {error}"))?;
            bytes.resize(length, 0);
            reader
                .read_exact(&mut bytes)
                .map_err(|error| format!("RESP bulk payload read failed: {error}"))?;
            let mut terminator = [0; 2];
            reader
                .read_exact(&mut terminator)
                .map_err(|error| format!("RESP bulk terminator read failed: {error}"))?;
            if terminator != *b"\r\n" {
                return Err("invalid RESP bulk terminator".into());
            }
            Ok(Reply::Bulk(Some(bytes)))
        }
        b'*' => {
            if depth >= MAX_RESP_NESTING {
                return Err("RESP array nesting exceeds the supported depth".into());
            }
            let length = parse_resp_integer(payload)?;
            if length < 0 {
                return Err(format!("invalid RESP array length {length}"));
            }
            let length = usize::try_from(length)
                .map_err(|_| "RESP array length does not fit this platform".to_string())?;
            if length > MAX_RESP_ARRAY_ITEMS {
                return Err(format!(
                    "RESP array length {length} exceeds the supported limit of {MAX_RESP_ARRAY_ITEMS}"
                ));
            }
            let mut items = Vec::new();
            items
                .try_reserve_exact(length)
                .map_err(|error| format!("cannot allocate RESP array: {error}"))?;
            for _ in 0..length {
                items.push(read_reply_at_depth(reader, depth + 1)?);
            }
            Ok(Reply::Array(items))
        }
        other => Err(format!(
            "incompatible RESP response type '{}'; expected simple, error, integer, bulk, or array",
            char::from(other)
        )),
    }
}

fn parse_resp_integer(bytes: &[u8]) -> Result<i64, String> {
    let text = std::str::from_utf8(bytes).map_err(|_| "RESP integer is not ASCII".to_string())?;
    text.parse::<i64>()
        .map_err(|_| format!("invalid RESP integer '{text}'"))
}

fn read_crlf_line(reader: &mut impl BufRead) -> Result<Vec<u8>, String> {
    let mut line = Vec::new();
    loop {
        let (take, found_newline) = {
            let buffer = reader
                .fill_buf()
                .map_err(|error| format!("RESP line read failed: {error}"))?;
            if buffer.is_empty() {
                return Err("unexpected EOF while reading RESP line".into());
            }
            let take = buffer
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(buffer.len(), |position| position + 1);
            if line.len().saturating_add(take) > MAX_RESP_LINE {
                return Err("RESP line exceeds the supported length".into());
            }
            line.extend_from_slice(&buffer[..take]);
            (take, line.last() == Some(&b'\n'))
        };
        reader.consume(take);

        if found_newline {
            if !line.ends_with(b"\r\n") {
                return Err("RESP line must end with CRLF".into());
            }
            line.truncate(line.len() - 2);
            return Ok(line);
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum InputCommand {
    Get(KeyTarget),
    Ttl(KeyTarget),
    Keys,
    Next,
    Done,
    Info,
    Quit,
}

#[derive(Debug, PartialEq, Eq)]
enum KeyTarget {
    Literal(Vec<u8>),
    PageIndex(usize),
}

#[derive(Default)]
struct ScanState {
    next_cursor: Option<Vec<u8>>,
    page_keys: Vec<Vec<u8>>,
}

fn parse_input(line: &str) -> Result<Option<InputCommand>, String> {
    let line = line.trim_end_matches(|character| character == '\r' || character == '\n');
    let line = line.trim_start();
    if line.is_empty() {
        return Ok(None);
    }

    let split = line.find(char::is_whitespace).unwrap_or(line.len());
    let command = &line[..split];
    let arguments = &line[split..];
    let key = || {
        let key = arguments.trim_start();
        if key.is_empty() {
            Err(format!("{command} requires a key"))
        } else {
            let hash_count = key.bytes().take_while(|byte| *byte == b'#').count();
            let suffix = &key[hash_count..];
            if hash_count > 0
                && suffix.bytes().all(|byte| byte.is_ascii_digit())
                && !suffix.is_empty()
                && suffix.parse::<usize>().is_ok_and(|index| index > 0)
            {
                let index = suffix.parse::<usize>().expect("index was parsed above");
                if hash_count == 1 {
                    Ok(KeyTarget::PageIndex(index))
                } else {
                    let mut literal = vec![b'#'; hash_count - 1];
                    literal.extend_from_slice(suffix.as_bytes());
                    Ok(KeyTarget::Literal(literal))
                }
            } else {
                Ok(KeyTarget::Literal(key.as_bytes().to_vec()))
            }
        }
    };

    if command.eq_ignore_ascii_case("get") {
        return key().map(InputCommand::Get).map(Some);
    }
    if command.eq_ignore_ascii_case("ttl") {
        return key().map(InputCommand::Ttl).map(Some);
    }
    if command.eq_ignore_ascii_case("keys") {
        return if arguments.trim().is_empty() {
            Ok(Some(InputCommand::Keys))
        } else {
            Err("keys does not accept arguments".into())
        };
    }
    if command.eq_ignore_ascii_case("next") {
        return if arguments.trim().is_empty() {
            Ok(Some(InputCommand::Next))
        } else {
            Err("next does not accept arguments".into())
        };
    }
    if command.eq_ignore_ascii_case("done") {
        return if arguments.trim().is_empty() {
            Ok(Some(InputCommand::Done))
        } else {
            Err("done does not accept arguments".into())
        };
    }
    if command.eq_ignore_ascii_case("info") {
        return if arguments.trim().is_empty() {
            Ok(Some(InputCommand::Info))
        } else {
            Err("info does not accept arguments".into())
        };
    }
    if command.eq_ignore_ascii_case("quit") {
        return if arguments.trim().is_empty() {
            Ok(Some(InputCommand::Quit))
        } else {
            Err("quit does not accept arguments".into())
        };
    }

    Err(format!("unknown command '{command}'"))
}

fn display_bytes(bytes: &[u8]) -> String {
    if let Ok(text) = std::str::from_utf8(bytes) {
        return text.to_owned();
    }

    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut display = String::with_capacity(2 + bytes.len().saturating_mul(2));
    display.push_str("0x");
    for byte in bytes {
        display.push(char::from(HEX[(byte >> 4) as usize]));
        display.push(char::from(HEX[(byte & 0x0f) as usize]));
    }
    display
}

fn resolve_key(target: KeyTarget, scan: &ScanState) -> Result<Vec<u8>, String> {
    match target {
        KeyTarget::Literal(key) => Ok(key),
        KeyTarget::PageIndex(index) => scan
            .page_keys
            .get(index - 1)
            .cloned()
            .ok_or_else(|| format!("page index #{index} is not in the latest keys page")),
    }
}

fn scan_page(
    connection: &mut RespConnection,
    cursor: &[u8],
    scan: &mut ScanState,
) -> Result<String, String> {
    let reply = connection
        .request(&[b"SCAN", cursor])
        .map_err(|error| format!("SCAN request failed: {error}"))?;
    let (next_cursor, keys) = match reply {
        Reply::Error(error) => return Ok(display_bytes(&error)),
        Reply::Array(mut outer) if outer.len() == 2 => {
            let keys = match outer.pop().expect("array length checked") {
                Reply::Array(keys) => keys,
                _ => return Err("invalid SCAN response: keys must be an array".into()),
            };
            let cursor = match outer.pop().expect("array length checked") {
                Reply::Bulk(Some(cursor)) if !cursor.is_empty() => cursor,
                _ => {
                    return Err(
                        "invalid SCAN response: cursor must be a non-empty bulk value".into(),
                    )
                }
            };
            let keys = keys
                .into_iter()
                .map(|key| match key {
                    Reply::Bulk(Some(key)) => Ok(key),
                    _ => Err("invalid SCAN response: each key must be a bulk value".to_string()),
                })
                .collect::<Result<Vec<_>, _>>()?;
            (cursor, keys)
        }
        _ => return Err("invalid SCAN response: expected [cursor, keys]".into()),
    };

    let has_more = next_cursor != b"0";
    scan.next_cursor = has_more.then_some(next_cursor);
    scan.page_keys = keys;

    let mut output = String::from("Keys page:\n");
    if scan.page_keys.is_empty() {
        output.push_str("(no keys in this page)\n");
    } else {
        for (index, key) in scan.page_keys.iter().enumerate() {
            output.push_str(&format!("#{}  {}\n", index + 1, display_bytes(key)));
        }
    }
    if has_more {
        output.push_str("Use `next` for another page or `done` to stop.\n");
    } else {
        output.push_str("End of key iteration.\n");
    }
    Ok(output)
}

fn execute(
    connection: &mut RespConnection,
    command: InputCommand,
    scan: &mut ScanState,
) -> Result<String, String> {
    match command {
        InputCommand::Get(target) => {
            let key = match resolve_key(target, scan) {
                Ok(key) => key,
                Err(error) => return Ok(format!("ERR {error}")),
            };
            match connection.request(&[b"GET", key.as_slice()])? {
                Reply::Bulk(Some(value)) => Ok(display_bytes(&value)),
                Reply::Bulk(None) => Ok("(nil)".into()),
                Reply::Error(error) => Ok(display_bytes(&error)),
                _ => Err("incompatible RESP response for GET".into()),
            }
        }
        InputCommand::Ttl(target) => {
            let key = match resolve_key(target, scan) {
                Ok(key) => key,
                Err(error) => return Ok(format!("ERR {error}")),
            };
            match connection.request(&[b"TTL", key.as_slice()])? {
                Reply::Integer(value) => Ok(value.to_string()),
                Reply::Error(error) => Ok(display_bytes(&error)),
                _ => Err("incompatible RESP response for TTL".into()),
            }
        }
        InputCommand::Keys => scan_page(connection, b"0", scan),
        InputCommand::Next => match scan.next_cursor.clone() {
            Some(cursor) => scan_page(connection, &cursor, scan),
            None => Ok("ERR no key scan is active; use `keys` to start one".into()),
        },
        InputCommand::Done => {
            if scan.next_cursor.take().is_some() {
                Ok("Key iteration stopped.\n".into())
            } else {
                Ok("No key iteration is active.\n".into())
            }
        }
        InputCommand::Info => match connection.request(&[b"INFO"])? {
            Reply::Bulk(Some(value)) => Ok(display_bytes(&value)),
            Reply::Error(error) => Ok(display_bytes(&error)),
            _ => Err("incompatible RESP response for INFO".into()),
        },
        InputCommand::Quit => Err("quit is handled by the prompt".into()),
    }
}

fn run_prompt<R: BufRead, W: Write>(
    connection: &mut RespConnection,
    mut input: R,
    mut output: W,
) -> Result<(), String> {
    let mut scan = ScanState::default();
    loop {
        write!(output, "janus-explorer> ")
            .map_err(|error| format!("prompt write failed: {error}"))?;
        output
            .flush()
            .map_err(|error| format!("prompt flush failed: {error}"))?;

        let mut line = String::new();
        if input
            .read_line(&mut line)
            .map_err(|error| format!("input read failed: {error}"))?
            == 0
        {
            writeln!(output).map_err(|error| format!("output write failed: {error}"))?;
            break;
        }

        match parse_input(&line) {
            Ok(None) => continue,
            Ok(Some(InputCommand::Quit)) => {
                writeln!(output).map_err(|error| format!("output write failed: {error}"))?;
                break;
            }
            Ok(Some(command)) => {
                let result = execute(connection, command, &mut scan)?;
                write!(output, "{result}")
                    .map_err(|error| format!("output write failed: {error}"))?;
                if !result.ends_with('\n') {
                    writeln!(output).map_err(|error| format!("output write failed: {error}"))?;
                }
            }
            Err(error) => {
                writeln!(output, "ERR {error}")
                    .map_err(|write_error| format!("output write failed: {write_error}"))?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn endpoint_precedence_and_default_are_stable() {
        assert_eq!(
            resolve_endpoint(&[], Some("127.0.0.1:7000")).unwrap(),
            "127.0.0.1:7000"
        );
        assert_eq!(
            resolve_endpoint(
                &["--endpoint".into(), "127.0.0.1:7001".into()],
                Some("127.0.0.1:7000")
            )
            .unwrap(),
            "127.0.0.1:7001"
        );
        assert_eq!(resolve_endpoint(&[], None).unwrap(), DEFAULT_ENDPOINT);
    }

    #[test]
    fn endpoint_rejects_missing_and_invalid_values() {
        assert!(resolve_endpoint(&["--endpoint".into()], None).is_err());
        assert!(resolve_endpoint(&["--unknown".into()], None).is_err());
        assert!(resolve_endpoint(&["--endpoint".into(), "not-an-endpoint".into()], None).is_err());
    }

    #[test]
    fn parses_supported_local_commands_and_preserves_key_spaces() {
        assert_eq!(
            parse_input("get alpha beta\n").unwrap(),
            Some(InputCommand::Get(KeyTarget::Literal(
                b"alpha beta".to_vec()
            )))
        );
        assert_eq!(
            parse_input("ttl key\n").unwrap(),
            Some(InputCommand::Ttl(KeyTarget::Literal(b"key".to_vec())))
        );
        assert_eq!(
            parse_input("get #2\n").unwrap(),
            Some(InputCommand::Get(KeyTarget::PageIndex(2)))
        );
        assert_eq!(
            parse_input("ttl ##2\n").unwrap(),
            Some(InputCommand::Ttl(KeyTarget::Literal(b"#2".to_vec())))
        );
        assert_eq!(parse_input("keys\n").unwrap(), Some(InputCommand::Keys));
        assert_eq!(parse_input("next\n").unwrap(), Some(InputCommand::Next));
        assert_eq!(parse_input("done\n").unwrap(), Some(InputCommand::Done));
        assert_eq!(parse_input("INFO\n").unwrap(), Some(InputCommand::Info));
        assert_eq!(parse_input("quit\n").unwrap(), Some(InputCommand::Quit));
        assert_eq!(parse_input("  \n").unwrap(), None);
    }

    #[test]
    fn rejects_invalid_local_commands() {
        assert!(parse_input("get\n").is_err());
        assert!(parse_input("ttl\n").is_err());
        assert!(parse_input("info extra\n").is_err());
        assert!(parse_input("quit extra\n").is_err());
        assert!(parse_input("keys extra\n").is_err());
        assert!(parse_input("next extra\n").is_err());
        assert!(parse_input("done extra\n").is_err());
        assert!(parse_input("set key value\n").is_err());
    }

    #[test]
    fn formats_utf8_as_text_and_other_bytes_as_hex() {
        assert_eq!(display_bytes("olá".as_bytes()), "olá");
        assert_eq!(display_bytes(&[0x00, 0xff, 0x41]), "0x00ff41");
        assert_eq!(display_bytes(&[]), "");
    }

    #[test]
    fn encodes_only_the_expected_resp_request_shapes() {
        assert_eq!(
            encode_request(&[b"GET", b"k"]),
            b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"
        );
        assert_eq!(
            encode_request(&[b"TTL", b"k"]),
            b"*2\r\n$3\r\nTTL\r\n$1\r\nk\r\n"
        );
        assert_eq!(encode_request(&[b"INFO"]), b"*1\r\n$4\r\nINFO\r\n");
    }

    #[test]
    fn parses_expected_resp_replies_and_server_errors() {
        assert_eq!(
            read_reply(&mut Cursor::new(b"+OK\r\n")).unwrap(),
            Reply::Simple
        );
        assert_eq!(
            read_reply(&mut Cursor::new(b"$3\r\nabc\r\n")).unwrap(),
            Reply::Bulk(Some(b"abc".to_vec()))
        );
        assert_eq!(
            read_reply(&mut Cursor::new(b"$-1\r\n")).unwrap(),
            Reply::Bulk(None)
        );
        assert_eq!(
            read_reply(&mut Cursor::new(b":-2\r\n")).unwrap(),
            Reply::Integer(-2)
        );
        assert_eq!(
            read_reply(&mut Cursor::new(b"-NOAUTH required\r\n")).unwrap(),
            Reply::Error(b"NOAUTH required".to_vec())
        );
        assert_eq!(
            read_reply(&mut Cursor::new(
                b"*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$2\r\n\x00\xff\r\n"
            ))
            .unwrap(),
            Reply::Array(vec![
                Reply::Bulk(Some(b"0".to_vec())),
                Reply::Array(vec![
                    Reply::Bulk(Some(b"a".to_vec())),
                    Reply::Bulk(Some(vec![0x00, 0xff])),
                ]),
            ])
        );
    }

    #[test]
    fn rejects_incompatible_or_truncated_resp_replies_without_panicking() {
        assert_eq!(
            read_reply(&mut Cursor::new(b"*0\r\n")).unwrap(),
            Reply::Array(vec![])
        );
        assert!(read_reply(&mut Cursor::new(b"$4\r\nabc")).is_err());
        assert!(read_reply(&mut Cursor::new(b":not-an-integer\r\n")).is_err());
        assert!(read_reply(&mut Cursor::new(b"*1003\r\n"))
            .unwrap_err()
            .contains("supported limit"));
    }
}
