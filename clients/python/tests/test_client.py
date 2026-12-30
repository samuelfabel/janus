import io
import os
import socket
import socketserver
import threading
import unittest

from janus_client import Client, ProtocolError, RespError, SocketError
from janus_client.client import (
    _MAX_RESP_BULK,
    _MAX_RESP_LINE,
    _encode_command,
    _read_reply,
)


def _read_exact(stream, length):
    parts = bytearray()
    while len(parts) < length:
        chunk = stream.read(length - len(parts))
        if not chunk:
            raise EOFError("truncated client request")
        parts.extend(chunk)
    return bytes(parts)


def _read_command(stream):
    header = stream.readline()
    if not header:
        return None
    if not header.startswith(b"*") or not header.endswith(b"\r\n"):
        raise ValueError("invalid command array")
    count = int(header[1:-2])
    arguments = []
    for _ in range(count):
        length_line = stream.readline()
        if not length_line.startswith(b"$") or not length_line.endswith(b"\r\n"):
            raise ValueError("invalid command bulk length")
        length = int(length_line[1:-2])
        value = _read_exact(stream, length)
        if _read_exact(stream, 2) != b"\r\n":
            raise ValueError("invalid command bulk terminator")
        arguments.append(value)
    return arguments


class _RespServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, responder):
        self.responder = responder
        super().__init__(("127.0.0.1", 0), _RespHandler)


class _RespHandler(socketserver.StreamRequestHandler):
    def handle(self):
        while True:
            try:
                command = _read_command(self.rfile)
            except (OSError, EOFError, ValueError):
                return
            if command is None:
                return
            response = self.server.responder(command)
            if response is None:
                return
            self.wfile.write(response)
            self.wfile.flush()


class _RunningServer:
    def __init__(self, responder):
        self.server = _RespServer(responder)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self.server.server_address

    def __exit__(self, exc_type, exc_value, traceback):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


def _bulk(value):
    return b"$" + str(len(value)).encode("ascii") + b"\r\n" + value + b"\r\n"


class ClientTests(unittest.TestCase):
    def test_command_encoding_and_binary_resp_payloads(self):
        self.assertEqual(
            _encode_command((b"SET", b"k\0", b"v\xff")),
            b"*3\r\n$3\r\nSET\r\n$2\r\nk\0\r\n$2\r\nv\xff\r\n",
        )
        self.assertEqual(
            _read_reply(io.BytesIO(b"$3\r\na\0\xff\r\n")).value,
            b"a\0\xff",
        )

    def test_core_commands_preserve_binary_values_missing_keys_and_ttl_codes(self):
        values = {}

        def respond(arguments):
            command, *params = arguments
            if command == b"SET":
                values[params[0]] = params[1]
                return b"+OK\r\n"
            if command == b"GET":
                value = values.get(params[0])
                return b"$-1\r\n" if value is None else _bulk(value)
            if command == b"DELETE":
                return b":1\r\n" if values.pop(params[0], None) is not None else b":0\r\n"
            if command == b"TTL":
                return b":-1\r\n" if params[0] in values else b":-2\r\n"
            return b"-ERR unknown command\r\n"

        with _RunningServer(respond) as (host, port):
            with Client(host, port) as client:
                key = b"binary\0\xff"
                value = b"value\0\xfe"
                client.set(key, value)
                self.assertEqual(client.get(key), value)
                self.assertEqual(client.ttl(key), -1)
                self.assertTrue(client.delete(key))
                self.assertFalse(client.delete(key))
                self.assertIsNone(client.get(key))
                self.assertEqual(client.ttl(key), -2)

    def test_resp_server_protocol_and_socket_errors_are_distinct(self):
        with _RunningServer(lambda _args: b"-NOAUTH required\r\n") as (host, port):
            with Client(host, port) as client:
                with self.assertRaises(RespError) as raised:
                    client.get(b"key")
                self.assertEqual(raised.exception.message, b"NOAUTH required")

        with _RunningServer(lambda _args: b"?bad\r\n") as (host, port):
            client = Client(host, port)
            with self.assertRaises(ProtocolError):
                client.get(b"key")

        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()
        listener.close()
        with self.assertRaises(SocketError):
            Client(address[0], address[1])

        with _RunningServer(lambda _args: None) as (host, port):
            client = Client(host, port)
            with self.assertRaises(SocketError):
                client.get(b"key")

    def test_resp_limits_and_truncation(self):
        with self.assertRaises(ProtocolError):
            _read_reply(io.BytesIO(b"+" + b"x" * (_MAX_RESP_LINE + 1)))
        with self.assertRaises(ProtocolError):
            _read_reply(io.BytesIO(b"$" + str(_MAX_RESP_BULK + 1).encode() + b"\r\n"))
        with self.assertRaises(SocketError):
            _read_reply(io.BytesIO(b"$3\r\nab"))


@unittest.skipUnless(os.environ.get("JANUS_TEST_ENDPOINT"), "set JANUS_TEST_ENDPOINT for live Janus test")
class JanusIntegrationTests(unittest.TestCase):
    def test_core_commands_against_local_janus(self):
        host, port = os.environ["JANUS_TEST_ENDPOINT"].rsplit(":", 1)
        key = b"f22-03-" + os.urandom(8)
        value = b"binary\0" + os.urandom(8)
        with Client(host, int(port)) as client:
            client.set(key, value)
            self.assertEqual(client.get(key), value)
            self.assertEqual(client.ttl(key), -1)
            self.assertTrue(client.delete(key))
            self.assertIsNone(client.get(key))


if __name__ == "__main__":
    unittest.main()
