"""
client.py
=========
Concurrent transaction generator and consistency checker.

Behaviour
---------
* Opens a small reply server so replicas can deliver CLIENT_REPLY messages back.
* Fires NUM_TXNS transactions concurrently at an entry replica. The entry replica
  forwards to the current leader/primary (the client does not need to know who
  that is). Each request carries a unique (client_id, req_id) so replicas can
  de-duplicate and so the client can match replies.
* Resubmits any request that is still unacknowledged after RETRY_TIMEOUT seconds
  — this is what lets the workload survive leader changes, crashes and partitions
  injected by the chaos test (the resubmission lands on whoever the new leader is).
* Prints a final summary: committed count, throughput and per-request latency.

Configuration (environment):
  CLIENT_ID      logical id of this client                       (default "c1")
  NODES          "0=host:port,1=host:port,..." for all replicas
  CLIENT_HOST    address replicas dial to reach this client      (default "client")
  REPLY_PORT     port this client listens on for replies         (default 7000)
  NUM_TXNS       number of transactions to submit                (default 20)
  RETRY_TIMEOUT  seconds before an un-acked request is resent     (default 4.0)
  RUN_SECONDS    max wall-clock seconds before giving up          (default 60)
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Dict, Tuple

Address = Tuple[str, int]
_LEN = 4


def _encode(message: dict) -> bytes:
    body = json.dumps(message, separators=(",", ":")).encode("utf-8")
    return len(body).to_bytes(_LEN, "big") + body


async def _read_frame(reader: asyncio.StreamReader):
    try:
        header = await reader.readexactly(_LEN)
    except asyncio.IncompleteReadError:
        return None
    size = int.from_bytes(header, "big")
    body = await reader.readexactly(size)
    return json.loads(body.decode("utf-8"))


def parse_nodes(spec: str) -> Dict[int, Address]:
    out: Dict[int, Address] = {}
    for tok in spec.split(","):
        pid, hostport = tok.split("=")
        host, port = hostport.rsplit(":", 1)
        out[int(pid)] = (host, int(port))
    return out


class Client:
    def __init__(self):
        self.client_id = os.environ.get("CLIENT_ID", "c1")
        self.nodes = parse_nodes(os.environ["NODES"])
        self.client_host = os.environ.get("CLIENT_HOST", "client")
        self.reply_port = int(os.environ.get("REPLY_PORT", "7000"))
        self.num_txns = int(os.environ.get("NUM_TXNS", "20"))
        self.retry_timeout = float(os.environ.get("RETRY_TIMEOUT", "4.0"))
        self.run_seconds = float(os.environ.get("RUN_SECONDS", "60"))
        self.entry_ids = sorted(self.nodes.keys())

        self.acked: Dict[int, float] = {}          # req_id -> commit latency
        self.submitted_at: Dict[int, float] = {}    # req_id -> last submit time
        self._done = asyncio.Event()

    def log(self, msg: str) -> None:
        print(f"[{time.strftime('%H:%M:%S')}] [client {self.client_id}] {msg}", flush=True)

    # --- reply server ------------------------------------------------------ #
    async def _serve_replies(self) -> None:
        server = await asyncio.start_server(self._on_conn, "0.0.0.0", self.reply_port)
        async with server:
            await server.serve_forever()

    async def _on_conn(self, reader, writer):
        try:
            while True:
                msg = await _read_frame(reader)
                if msg is None:
                    break
                if msg.get("type") == "CLIENT_REPLY" and msg.get("committed"):
                    rid = int(msg["req_id"])
                    if rid not in self.acked:
                        self.acked[rid] = time.time() - self.submitted_at.get(rid, time.time())
                        self.log(
                            f"COMMITTED req_id={rid} at log index={msg.get('index')} "
                            f"by node{msg.get('src')} ({len(self.acked)}/{self.num_txns})"
                        )
                    if len(self.acked) >= self.num_txns:
                        self._done.set()
        except (ConnectionError, asyncio.IncompleteReadError, OSError):
            pass
        finally:
            writer.close()

    # --- submission -------------------------------------------------------- #
    async def _submit(self, req_id: int, entry: int) -> None:
        msg = {
            "type": "CLIENT_REQUEST",
            "client_id": self.client_id,
            "req_id": req_id,
            "txn": f"SET key{req_id} = {req_id * 7 % 100}",
            "reply_to": [self.client_host, self.reply_port],
        }
        host, port = self.nodes[entry]
        self.submitted_at[req_id] = time.time()
        try:
            _, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=2.0)
            writer.write(_encode(msg))
            await writer.drain()
            writer.close()
        except (ConnectionError, OSError, asyncio.TimeoutError):
            pass  # entry node unreachable; the retry loop will pick another

    async def _retry_loop(self) -> None:
        rr = 0
        while not self._done.is_set():
            now = time.time()
            for rid in range(self.num_txns):
                if rid in self.acked:
                    continue
                last = self.submitted_at.get(rid, 0)
                if now - last >= self.retry_timeout:
                    # Round-robin across entry replicas so a dead/partitioned
                    # entry point does not stall the whole workload.
                    entry = self.entry_ids[rr % len(self.entry_ids)]
                    rr += 1
                    await self._submit(rid, entry)
            await asyncio.sleep(0.5)

    async def run(self) -> None:
        asyncio.create_task(self._serve_replies())
        await asyncio.sleep(1.0)  # let the reply server bind
        self.log(f"submitting {self.num_txns} concurrent transactions to {self.entry_ids}")
        start = time.time()
        # Fire the initial burst concurrently across entry replicas.
        await asyncio.gather(
            *(self._submit(rid, self.entry_ids[rid % len(self.entry_ids)])
              for rid in range(self.num_txns))
        )
        retry = asyncio.create_task(self._retry_loop())
        try:
            await asyncio.wait_for(self._done.wait(), timeout=self.run_seconds)
        except asyncio.TimeoutError:
            pass
        retry.cancel()
        elapsed = time.time() - start

        committed = len(self.acked)
        self.log("=" * 60)
        self.log(f"RESULT: {committed}/{self.num_txns} transactions committed in {elapsed:.2f}s")
        if committed:
            lats = sorted(self.acked.values())
            self.log(f"throughput  = {committed / elapsed:.1f} txn/s")
            self.log(f"latency p50 = {lats[len(lats)//2]*1000:.0f} ms, "
                     f"max = {lats[-1]*1000:.0f} ms")
        if committed < self.num_txns:
            missing = [r for r in range(self.num_txns) if r not in self.acked]
            self.log(f"NOT committed (within {self.run_seconds}s): {missing}")
        self.log("=" * 60)


if __name__ == "__main__":
    try:
        asyncio.run(Client().run())
    except KeyboardInterrupt:
        pass
