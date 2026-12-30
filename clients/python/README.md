# janus-client

Synchronous, standard-library-only RESP2 client for Janus `SET`, `GET`, `DELETE`, and `TTL`.

```python
from janus_client import Client

with Client("127.0.0.1", 6380) as client:
    client.set(b"binary\0key", b"value\0\xff")
    value = client.get(b"binary\0key")
    seconds = client.ttl(b"binary\0key")
    deleted = client.delete(b"binary\0key")
```

`get` returns `None` for a missing key; `delete` returns whether the key existed; `ttl` returns seconds, with `-1` for no expiry and `-2` for a missing key. Keys and values are bytes.

`RespError` represents a server `-` reply, `ProtocolError` represents a malformed or unsupported RESP reply, and `SocketError` represents connection and socket failures. RESP lines are limited to 64 KiB and bulk replies to 64 MiB. Calls are synchronous and block until a reply or socket error.
