"""Blocking RESP2 client implemented with the Python standard library."""

from __future__ import annotations

import socket
from dataclasses import dataclass
from typing import BinaryIO, Optional, Sequence, Union

_CRLF = b"\r\n"
_MAX_RESP_LINE = 64 * 1024
_MAX_RESP_BULK = 64 * 1024 * 1024


class ClientError(Exception):
    """Base class for Janus client failures."""


class SocketError(ClientError):
    """Connection setup or socket I/O failed."""


class RespError(ClientError):
    """Janus returned a RESP error reply; ``message`` contains its raw bytes."""

    def __init__(self, message: bytes) -> None:
        self.message = message
        super().__init__(message.decode("utf-8", errors="replace"))


class ProtocolError(ClientError):
    """The server returned malformed RESP or a reply incompatible with a command."""


@dataclass(frozen=True)
class _Reply:
    kind: str
    value: Union[bytes, int, None]


class Client:
    """One synchronous TCP connection to a Janus endpoint.

    The connection is opened during construction and reused for each sequential
    request. The default endpoint is ``127.0.0.1:6380``.
    """

    def __init__(self, host: str = "127.0.0.1", port: int = 6380) -> None:
        try:
            self._socket = socket.create_connection((host, port))
            self._reader: BinaryIO = self._socket.makefile("rb")
        except OSError as error:
            try:
                self._socket.close()
            except (AttributeError, OSError):
                pass
            raise SocketError(str(error)) from error
        self._closed = False

    def set(self, key: bytes, value: bytes) -> None:
        """Store ``value`` at ``key``. Both arguments are binary payloads."""
        reply = self._request((b"SET", _as_bytes(key), _as_bytes(value)))
        if reply.kind != "simple" or reply.value != b"OK":
            raise ProtocolError("SET expected a +OK reply")

    def get(self, key: bytes) -> Optional[bytes]:
        """Return the binary value, or ``None`` when the key is missing."""
        reply = self._request((b"GET", _as_bytes(key)))
        if reply.kind != "bulk":
            raise ProtocolError("GET expected a bulk reply")
        return reply.value  # type: ignore[return-value]

    def delete(self, key: bytes) -> bool:
        """Delete one key and return whether it existed."""
        reply = self._request((b"DELETE", _as_bytes(key)))
        if reply.kind != "integer" or reply.value not in (0, 1):
            raise ProtocolError("DELETE expected an integer reply of 0 or 1")
        return reply.value == 1

    def ttl(self, key: bytes) -> int:
        """Return TTL seconds (``-1`` for no expiry, ``-2`` for missing)."""
        reply = self._request((b"TTL", _as_bytes(key)))
        if reply.kind != "integer":
            raise ProtocolError("TTL expected an integer reply")
        return reply.value  # type: ignore[return-value]

    def close(self) -> None:
        """Close the socket. Calling ``close`` more than once is safe."""
        if self._closed:
            return
        self._closed = True
        try:
            self._reader.close()
        except OSError:
            pass
        try:
            self._socket.close()
        except OSError:
            pass

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> None:
        self.close()

    def _request(self, arguments: Sequence[bytes]) -> _Reply:
        if self._closed:
            raise SocketError("client is closed")
        try:
            self._socket.sendall(_encode_command(arguments))
            reply = _read_reply(self._reader)
        except SocketError:
            self.close()
            raise
        except ProtocolError:
            self.close()
            raise
        except OSError as error:
            self.close()
            raise SocketError(str(error)) from error
        if reply.kind == "error":
            raise RespError(reply.value)  # type: ignore[arg-type]
        return reply


def _as_bytes(value: bytes) -> bytes:
    if not isinstance(value, bytes):
        raise TypeError("keys and values must be bytes")
    return value


def _encode_command(arguments: Sequence[bytes]) -> bytes:
    encoded = bytearray(b"*" + str(len(arguments)).encode("ascii") + _CRLF)
    for argument in arguments:
        encoded.extend(b"$" + str(len(argument)).encode("ascii") + _CRLF)
        encoded.extend(argument)
        encoded.extend(_CRLF)
    return bytes(encoded)


def _read_reply(reader: BinaryIO) -> _Reply:
    line = _read_line(reader)
    marker, payload = line[:1], line[1:]
    if marker == b"+":
        return _Reply("simple", payload)
    if marker == b"-":
        return _Reply("error", payload)
    if marker == b":":
        return _Reply("integer", _parse_integer(payload))
    if marker == b"$":
        length = _parse_integer(payload)
        if length == -1:
            return _Reply("bulk", None)
        if length < 0:
            raise ProtocolError("invalid RESP bulk length")
        if length > _MAX_RESP_BULK:
            raise ProtocolError("RESP bulk reply exceeds the 64 MiB limit")
        value = _read_exact(reader, length)
        if _read_exact(reader, 2) != _CRLF:
            raise ProtocolError("RESP bulk reply must end with CRLF")
        return _Reply("bulk", value)
    raise ProtocolError("unsupported RESP reply type")


def _read_line(reader: BinaryIO) -> bytes:
    try:
        line = reader.readline(_MAX_RESP_LINE + 1)
    except OSError as error:
        raise SocketError(str(error)) from error
    if not line:
        raise SocketError("connection closed while reading RESP line")
    if len(line) > _MAX_RESP_LINE:
        raise ProtocolError("RESP line exceeds the 64 KiB limit")
    if not line.endswith(_CRLF):
        raise ProtocolError("RESP line must end with CRLF")
    return line[:-2]


def _read_exact(reader: BinaryIO, length: int) -> bytes:
    result = bytearray(length)
    offset = 0
    while offset < length:
        try:
            chunk = reader.read(length - offset)
        except OSError as error:
            raise SocketError(str(error)) from error
        if not chunk:
            raise SocketError("connection closed during RESP bulk reply")
        result[offset : offset + len(chunk)] = chunk
        offset += len(chunk)
    return bytes(result)


def _parse_integer(payload: bytes) -> int:
    digits = payload[1:] if payload[:1] in (b"+", b"-") else payload
    if not digits or not digits.isdigit():
        raise ProtocolError("invalid RESP integer")
    try:
        return int(payload)
    except ValueError as error:
        raise ProtocolError("invalid RESP integer") from error
