"""Synchronous RESP2 client for Janus."""

from .client import Client, ClientError, ProtocolError, RespError, SocketError

__all__ = ["Client", "ClientError", "ProtocolError", "RespError", "SocketError"]
__version__ = "0.1.0"
