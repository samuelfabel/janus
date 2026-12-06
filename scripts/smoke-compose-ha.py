#!/usr/bin/env python3
"""Verify that a write on the Compose primary becomes readable on its replica."""

import argparse
import socket
import time
import uuid


def read_line(client):
    result = bytearray()
    while not result.endswith(b"\r\n"):
        chunk = client.recv(1)
        if not chunk:
            raise ConnectionError("RESP connection closed before the reply line")
        result.extend(chunk)
    return bytes(result)


def read_exact(client, size):
    result = bytearray()
    while len(result) < size:
        chunk = client.recv(size - len(result))
        if not chunk:
            raise ConnectionError("RESP connection closed before the reply body")
        result.extend(chunk)
    return bytes(result)


def read_response(client):
    header = read_line(client)
    if header.startswith(b"+"):
        return header[1:-2]
    if header.startswith(b"-"):
        raise RuntimeError(header[1:-2].decode("utf-8", errors="replace"))
    if header.startswith(b"$"):
        size = int(header[1:-2])
        if size == -1:
            return None
        body = read_exact(client, size + 2)
        if body[-2:] != b"\r\n":
            raise RuntimeError("malformed RESP bulk response")
        return body[:-2]
    raise RuntimeError(f"unsupported RESP response: {header!r}")


def command(host, port, *arguments):
    payload = [f"*{len(arguments)}\r\n".encode()]
    for argument in arguments:
        value = argument if isinstance(argument, bytes) else str(argument).encode()
        payload.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    with socket.create_connection((host, port), timeout=2) as client:
        client.settimeout(2)
        client.sendall(b"".join(payload))
        return read_response(client)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--primary-port", type=int, default=6380)
    parser.add_argument("--replica-port", type=int, default=6382)
    parser.add_argument("--timeout", type=float, default=90)
    args = parser.parse_args()

    suffix = uuid.uuid4().hex.encode()
    key = b"compose-ha-smoke:" + suffix
    value = b"replicated:" + suffix
    deadline = time.monotonic() + args.timeout
    last_error = None

    while time.monotonic() < deadline:
        try:
            response = command(args.host, args.primary_port, "SET", key, value)
            if response != b"OK":
                raise RuntimeError(f"unexpected primary SET response: {response!r}")
            break
        except (OSError, RuntimeError) as error:
            last_error = error
            time.sleep(0.5)
    else:
        raise RuntimeError(f"primary did not accept RESP writes: {last_error}")

    while time.monotonic() < deadline:
        try:
            response = command(args.host, args.replica_port, "GET", key)
            if response == value:
                print("Compose HA smoke passed: primary write is readable on replica")
                return
        except OSError as error:
            last_error = error
        time.sleep(0.1)

    raise RuntimeError(f"primary write did not appear on replica: {last_error}")


if __name__ == "__main__":
    main()
