#!/usr/bin/env python3
"""Verify Compose slot discovery, MOVED routing, and shard-local reads/writes."""

import argparse
import binascii
import socket
import time
import uuid


HOST = "127.0.0.1"
SLOT_A = (0, 8191)
SLOT_B = (8192, 16383)


class RespError(RuntimeError):
    pass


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
    marker = header[:1]
    value = header[1:-2]
    if marker == b"+":
        return value
    if marker == b"-":
        raise RespError(value.decode("utf-8", errors="replace"))
    if marker == b":":
        return int(value)
    if marker == b"$":
        size = int(value)
        if size == -1:
            return None
        body = read_exact(client, size + 2)
        if body[-2:] != b"\r\n":
            raise RuntimeError("malformed RESP bulk response")
        return body[:-2]
    if marker == b"*":
        count = int(value)
        if count == -1:
            return None
        return [read_response(client) for _ in range(count)]
    raise RuntimeError(f"unsupported RESP response: {header!r}")


def command(port, *arguments):
    payload = [f"*{len(arguments)}\r\n".encode()]
    for argument in arguments:
        value = argument if isinstance(argument, bytes) else str(argument).encode()
        payload.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    with socket.create_connection((HOST, port), timeout=2) as client:
        client.settimeout(2)
        client.sendall(b"".join(payload))
        return read_response(client)


def redis_slot(key):
    start = key.find(b"{")
    if start >= 0:
        end = key.find(b"}", start + 1)
        if end > start + 1:
            key = key[start + 1 : end]
    return binascii.crc_hqx(key, 0) % 16384


def key_for_range(prefix, slot_range):
    for index in range(100000):
        key = f"compose-cluster:{{{prefix}-{index}}}".encode()
        slot = redis_slot(key)
        if slot_range[0] <= slot <= slot_range[1]:
            return key, slot
    raise RuntimeError(f"could not find a key in slot range {slot_range}")


def assert_topology(response, shard_a_port, shard_b_port):
    expected = [
        [SLOT_A[0], SLOT_A[1], [b"127.0.0.1", shard_a_port]],
        [SLOT_B[0], SLOT_B[1], [b"127.0.0.1", shard_b_port]],
    ]
    if response != expected:
        raise RuntimeError(f"unexpected CLUSTER SLOTS response: {response!r}")


def wait_for_topology(port, shard_a_port, shard_b_port, deadline):
    last_error = None
    while time.monotonic() < deadline:
        try:
            response = command(port, "CLUSTER", "SLOTS")
            assert_topology(response, shard_a_port, shard_b_port)
            return
        except (OSError, RespError) as error:
            last_error = error
            time.sleep(0.5)
    raise RuntimeError(f"shard on port {port} did not report the slot map: {last_error}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shard-a-port", type=int, default=16380)
    parser.add_argument("--shard-b-port", type=int, default=16381)
    parser.add_argument("--timeout", type=float, default=90)
    args = parser.parse_args()

    deadline = time.monotonic() + args.timeout
    wait_for_topology(args.shard_a_port, args.shard_a_port, args.shard_b_port, deadline)
    wait_for_topology(args.shard_b_port, args.shard_a_port, args.shard_b_port, deadline)

    suffix = uuid.uuid4().hex
    key_a, _ = key_for_range(suffix + "-a", SLOT_A)
    key_b, slot_b = key_for_range(suffix + "-b", SLOT_B)
    value_a = f"shard-a:{suffix}".encode()
    value_b = f"shard-b:{suffix}".encode()

    if command(args.shard_a_port, "SET", key_a, value_a) != b"OK":
        raise RuntimeError("SET on shard A did not return OK")
    if command(args.shard_a_port, "GET", key_a) != value_a:
        raise RuntimeError("GET on shard A returned a different value")

    expected_moved = f"MOVED {slot_b} 127.0.0.1:{args.shard_b_port}"
    try:
        command(args.shard_a_port, "SET", key_b, value_b)
    except RespError as error:
        if str(error) != expected_moved:
            raise RuntimeError(f"unexpected redirect: {error}") from error
    else:
        raise RuntimeError("a key owned by shard B was accepted by shard A")

    if command(args.shard_b_port, "SET", key_b, value_b) != b"OK":
        raise RuntimeError("SET on shard B did not return OK")
    if command(args.shard_b_port, "GET", key_b) != value_b:
        raise RuntimeError("GET on shard B returned a different value")

    print(
        "Compose cluster smoke passed: CLUSTER SLOTS lists both shards and "
        f"MOVED routes slot {slot_b} to 127.0.0.1:{args.shard_b_port}"
    )


if __name__ == "__main__":
    main()
