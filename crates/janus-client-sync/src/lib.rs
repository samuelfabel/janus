//! Synchronous RESP2 client for the Janus command subset.
//!
//! The client uses one TCP connection and one in-flight request at a time.
//! Calls block until a reply arrives or the socket reports an error. RESP lines
//! are limited to 64 KiB and bulk responses to 64 MiB.

use std::{
    fmt,
    io::{self, BufRead, BufReader, Write},
    net::{TcpStream, ToSocketAddrs},
};

const MAX_RESP_LINE: usize = 64 * 1024;
const MAX_RESP_BULK: usize = 64 * 1024 * 1024;

/// Errors returned by the synchronous client.
#[derive(Debug)]
pub enum Error {
    /// The TCP connection could not be established or failed during I/O.
    Connection(io::Error),
    /// Janus returned a RESP error reply. The original bytes are preserved.
    Server(Vec<u8>),
    /// The server reply was malformed, unsupported, or exceeded a decode limit.
    Decode(String),
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connection(error) => write!(formatter, "connection error: {error}"),
            Self::Server(message) => write!(
                formatter,
                "server error: {}",
                String::from_utf8_lossy(message)
            ),
            Self::Decode(message) => write!(formatter, "RESP decode error: {message}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Connection(error) => Some(error),
            Self::Server(_) | Self::Decode(_) => None,
        }
    }
}

/// A blocking RESP2 connection to one Janus endpoint.
pub struct Client {
    writer: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Client {
    /// Connect to a Janus endpoint such as `"127.0.0.1:6380"`.
    pub fn connect(endpoint: impl ToSocketAddrs) -> Result<Self, Error> {
        let stream = TcpStream::connect(endpoint).map_err(Error::Connection)?;
        let reader = stream.try_clone().map_err(Error::Connection)?;
        Ok(Self {
            writer: stream,
            reader: BufReader::new(reader),
        })
    }

    /// Store the binary `value` at the binary `key`.
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        match self.request(&[b"SET", key, value])? {
            Reply::Simple(message) if message == b"OK" => Ok(()),
            Reply::Simple(_) => Err(Error::Decode("SET expected +OK".into())),
            _ => Err(Error::Decode(
                "SET returned an incompatible RESP type".into(),
            )),
        }
    }

    /// Read a binary value. `None` means the key does not exist.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        match self.request(&[b"GET", key])? {
            Reply::Bulk(value) => Ok(value),
            _ => Err(Error::Decode(
                "GET returned an incompatible RESP type".into(),
            )),
        }
    }

    /// Delete one key and return whether it existed.
    pub fn delete(&mut self, key: &[u8]) -> Result<bool, Error> {
        match self.request(&[b"DELETE", key])? {
            Reply::Integer(0) => Ok(false),
            Reply::Integer(1) => Ok(true),
            Reply::Integer(_) => Err(Error::Decode("DELETE expected an integer of 0 or 1".into())),
            _ => Err(Error::Decode(
                "DELETE returned an incompatible RESP type".into(),
            )),
        }
    }

    /// Return TTL seconds (`-1` means no expiry; `-2` means missing).
    pub fn ttl(&mut self, key: &[u8]) -> Result<i64, Error> {
        match self.request(&[b"TTL", key])? {
            Reply::Integer(seconds) => Ok(seconds),
            _ => Err(Error::Decode(
                "TTL returned an incompatible RESP type".into(),
            )),
        }
    }

    /// Return the INFO payload as bytes.
    pub fn info(&mut self) -> Result<Vec<u8>, Error> {
        match self.request(&[b"INFO"])? {
            Reply::Bulk(Some(info)) => Ok(info),
            _ => Err(Error::Decode(
                "INFO returned an incompatible RESP type".into(),
            )),
        }
    }

    fn request(&mut self, arguments: &[&[u8]]) -> Result<Reply, Error> {
        self.writer
            .write_all(&encode_request(arguments))
            .and_then(|()| self.writer.flush())
            .map_err(Error::Connection)?;
        match read_reply(&mut self.reader)? {
            Reply::Error(message) => Err(Error::Server(message)),
            reply => Ok(reply),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Reply {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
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

fn read_reply(reader: &mut impl BufRead) -> Result<Reply, Error> {
    let line = read_crlf_line(reader)?;
    let Some((&marker, payload)) = line.split_first() else {
        return Err(Error::Decode("empty RESP response".into()));
    };

    match marker {
        b'+' => Ok(Reply::Simple(payload.to_vec())),
        b'-' => Ok(Reply::Error(payload.to_vec())),
        b':' => Ok(Reply::Integer(parse_integer(payload)?)),
        b'$' => {
            let length = parse_integer(payload)?;
            if length == -1 {
                return Ok(Reply::Bulk(None));
            }
            if length < 0 {
                return Err(Error::Decode(format!("invalid RESP bulk length {length}")));
            }
            let length = usize::try_from(length)
                .map_err(|_| Error::Decode("RESP bulk length does not fit this platform".into()))?;
            if length > MAX_RESP_BULK {
                return Err(Error::Decode(format!(
                    "RESP bulk length {length} exceeds the supported limit of {MAX_RESP_BULK}"
                )));
            }
            let mut bytes = Vec::new();
            bytes.try_reserve_exact(length).map_err(|error| {
                Error::Decode(format!("cannot allocate RESP bulk payload: {error}"))
            })?;
            bytes.resize(length, 0);
            reader.read_exact(&mut bytes).map_err(Error::Connection)?;
            let mut terminator = [0; 2];
            reader
                .read_exact(&mut terminator)
                .map_err(Error::Connection)?;
            if terminator != *b"\r\n" {
                return Err(Error::Decode("invalid RESP bulk terminator".into()));
            }
            Ok(Reply::Bulk(Some(bytes)))
        }
        other => Err(Error::Decode(format!(
            "unsupported RESP response type '{}'",
            char::from(other)
        ))),
    }
}

fn parse_integer(bytes: &[u8]) -> Result<i64, Error> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| Error::Decode("RESP integer is not ASCII".into()))?;
    text.parse::<i64>()
        .map_err(|_| Error::Decode(format!("invalid RESP integer '{text}'")))
}

fn read_crlf_line(reader: &mut impl BufRead) -> Result<Vec<u8>, Error> {
    let mut line = Vec::new();
    loop {
        let (take, found_newline) = {
            let buffer = reader.fill_buf().map_err(Error::Connection)?;
            if buffer.is_empty() {
                return Err(Error::Connection(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed while reading RESP line",
                )));
            }
            let take = buffer
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(buffer.len(), |position| position + 1);
            if line.len().saturating_add(take) > MAX_RESP_LINE {
                return Err(Error::Decode(format!(
                    "RESP line exceeds the supported limit of {MAX_RESP_LINE} bytes"
                )));
            }
            line.extend_from_slice(&buffer[..take]);
            (take, line.last() == Some(&b'\n'))
        };
        reader.consume(take);

        if found_newline {
            if !line.ends_with(b"\r\n") {
                return Err(Error::Decode("RESP line must end with CRLF".into()));
            }
            line.truncate(line.len() - 2);
            return Ok(line);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn encodes_binary_command_arguments_as_resp_bulk_values() {
        assert_eq!(
            encode_request(&[b"SET", b"k\0", b"v\xff"]),
            b"*3\r\n$3\r\nSET\r\n$2\r\nk\0\r\n$2\r\nv\xff\r\n"
        );
        assert_eq!(
            encode_request(&[b"DELETE", b"k"]),
            b"*2\r\n$6\r\nDELETE\r\n$1\r\nk\r\n"
        );
    }

    #[test]
    fn decodes_simple_integer_nullable_and_binary_bulk_replies() {
        assert_eq!(
            read_reply(&mut Cursor::new(b"+OK\r\n")).unwrap(),
            Reply::Simple(b"OK".to_vec())
        );
        assert_eq!(
            read_reply(&mut Cursor::new(b":-2\r\n")).unwrap(),
            Reply::Integer(-2)
        );
        assert_eq!(
            read_reply(&mut Cursor::new(b"$-1\r\n")).unwrap(),
            Reply::Bulk(None)
        );
        assert_eq!(
            read_reply(&mut Cursor::new(b"$3\r\na\0\xff\r\n")).unwrap(),
            Reply::Bulk(Some(vec![b'a', 0, 0xff]))
        );
    }

    #[test]
    fn rejects_malformed_or_oversized_resp_frames_as_decode_errors() {
        let mut oversized_line = vec![b'+'];
        oversized_line.resize(MAX_RESP_LINE + 1, b'x');
        assert!(matches!(
            read_reply(&mut Cursor::new(oversized_line)),
            Err(Error::Decode(_))
        ));
        assert!(matches!(
            read_reply(&mut Cursor::new(b"$2\r\na!")),
            Err(Error::Connection(_))
        ));
        assert!(matches!(
            read_reply(&mut Cursor::new(b":not-an-integer\r\n")),
            Err(Error::Decode(_))
        ));
        assert!(matches!(
            read_reply(&mut Cursor::new(b"$67108865\r\n")),
            Err(Error::Decode(_))
        ));
        assert!(matches!(
            read_reply(&mut Cursor::new(b"?bad\r\n")),
            Err(Error::Decode(_))
        ));
    }
}
