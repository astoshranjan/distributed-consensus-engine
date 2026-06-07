"""
transport.py
============
Asynchronous message transport shared by `node.py`, `adversary.py` and
`client.py`.

Design
------
* One asyncio TCP **server** per process accepts inbound peer connections.
* One **outbound connection per peer**, lazily (re)established with automatic
  reconnect/back-off so the system survives crashes, Toxiproxy partitions and
  restarts (a peer that returns is simply reconnected on the next send).
* Wire format: a 4-byte big-endian length prefix followed by a UTF-8 JSON
  object.  This avoids message-boundary bugs that plague raw `recv()` code.

The transport is deliberately *protocol agnostic*: it just moves dict messages
between addresses.  All consensus logic lives in node.py / adversary.py.
"""

from __future__ import annotations

import asyncio
import json
from typing import Awaitable, Callable, Dict, Optional, Tuple

Address = Tuple[str, int]
MessageHandler = Callable[[dict], Awaitable[None]]

_LEN = 4  # bytes for the length prefix


async def _read_frame(reader: asyncio.StreamReader) -> Optional[dict]:
    """Read one length-prefixed JSON frame, or None on clean EOF."""
    try:
        header = await reader.readexactly(_LEN)
    except asyncio.IncompleteReadError:
        return None
    size = int.from_bytes(header, "big")
    body = await reader.readexactly(size)
    return json.loads(body.decode("utf-8"))


def _encode(message: dict) -> bytes:
    body = json.dumps(message, separators=(",", ":")).encode("utf-8")
    return len(body).to_bytes(_LEN, "big") + body


class Transport:
    def __init__(self, listen_host: str, listen_port: int, peers: Dict[int, Address]):
        """
        listen_host/port : where this process accepts connections.
        peers            : {peer_id: (host, port)} of every reachable peer.
        """
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.peers = peers
        self._handler: Optional[MessageHandler] = None
        self._server: Optional[asyncio.AbstractServer] = None
        # Cached outbound writers, keyed by peer id.
        self._writers: Dict[int, asyncio.StreamWriter] = {}
        self._locks: Dict[int, asyncio.Lock] = {pid: asyncio.Lock() for pid in peers}

    def on_message(self, handler: MessageHandler) -> None:
        self._handler = handler

    # ----- server side ----------------------------------------------------- #
    async def start_server(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_inbound, self.listen_host, self.listen_port
        )

    async def _handle_inbound(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            while True:
                msg = await _read_frame(reader)
                if msg is None:
                    break
                if self._handler is not None:
                    # Dispatch concurrently so one slow handler can't stall the link.
                    asyncio.create_task(self._handler(msg))
        except (ConnectionError, asyncio.IncompleteReadError, OSError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, OSError):
                pass

    # ----- client side ------------------------------------------------------ #
    async def _ensure_writer(self, peer_id: int) -> Optional[asyncio.StreamWriter]:
        w = self._writers.get(peer_id)
        if w is not None and not w.is_closing():
            return w
        host, port = self.peers[peer_id]
        try:
            _, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=2.0
            )
            self._writers[peer_id] = writer
            return writer
        except (ConnectionError, OSError, asyncio.TimeoutError):
            self._writers.pop(peer_id, None)
            return None

    async def send(self, peer_id: int, message: dict) -> bool:
        """Best-effort send to one peer. Returns False if the peer is unreachable
        (crashed / partitioned). Callers treat this as a dropped message, exactly
        the failure model Paxos and PBFT are designed to tolerate."""
        if peer_id not in self.peers:
            return False
        async with self._locks[peer_id]:
            writer = await self._ensure_writer(peer_id)
            if writer is None:
                return False
            try:
                writer.write(_encode(message))
                await writer.drain()
                return True
            except (ConnectionError, OSError):
                self._writers.pop(peer_id, None)
                return False

    async def broadcast(self, message: dict, exclude: Optional[set] = None) -> None:
        exclude = exclude or set()
        await asyncio.gather(
            *(self.send(pid, message) for pid in self.peers if pid not in exclude),
            return_exceptions=True,
        )

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except (ConnectionError, OSError):
                pass
        for w in self._writers.values():
            w.close()
        self._writers.clear()
