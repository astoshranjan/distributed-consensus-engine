"""
node.py
=======
Main consensus daemon for the resilient state-machine-replication engine.

A single `Node` simultaneously implements three cooperating sub-protocols:

  1. LEADER ELECTION  (heartbeat / lowest-live-id)
        The elected leader is the Paxos *Proposer* AND the PBFT *Primary*,
        exactly as required by the assignment.

  2. MODE A -- BASIC PAXOS  (crash-fault tolerant)
        Phases Prepare -> Promise -> Accept -> Accepted, one instance per log
        slot.  Majority quorum (3/5) => tolerates up to 2 crashes while keeping
        the replicated log linearizable.

  3. MODE B -- PBFT  (Byzantine fault tolerant)
        Phases Pre-prepare -> Prepare -> Commit with Ed25519-signed messages.
        With n=5, f=1, quorum 2f+1=3 => correct serialization even if 1 replica
        is malicious (equivocates / suppresses / forges).

The active protocol is chosen by the MODE environment variable ("A" or "B")
and can be switched at runtime via a CONTROL message, satisfying the
"dynamically coordinate / Mode B overrides Mode A" requirement.

Configuration is entirely environment-driven so the same image runs every
replica in docker-compose; see `Config.from_env`.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import crypto_utils as crypto
from transport import Address, Transport


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
@dataclass
class Config:
    node_id: int
    num_nodes: int
    peers: Dict[int, Address]          # id -> (host, port) for ALL nodes incl self
    listen_host: str
    listen_port: int
    mode: str                          # "A" (Paxos) or "B" (PBFT)
    key_dir: str
    data_dir: str
    hb_interval: float = 0.5
    hb_timeout: float = 2.0
    phase_timeout: float = 3.0         # Paxos/PBFT progress timeout -> retry / view change

    @staticmethod
    def from_env() -> "Config":
        node_id = int(os.environ["NODE_ID"])
        num_nodes = int(os.environ["NUM_NODES"])
        # PEERS env: "0=node0:5000,1=node1:5000,..."
        peers: Dict[int, Address] = {}
        for token in os.environ["PEERS"].split(","):
            pid, hostport = token.split("=")
            host, port = hostport.rsplit(":", 1)
            peers[int(pid)] = (host, int(port))
        return Config(
            node_id=node_id,
            num_nodes=num_nodes,
            peers=peers,
            listen_host=os.environ.get("LISTEN_HOST", "0.0.0.0"),
            listen_port=int(os.environ.get("LISTEN_PORT", peers[node_id][1])),
            mode=os.environ.get("MODE", "A").upper(),
            key_dir=os.environ.get("KEY_DIR", "keys"),
            data_dir=os.environ.get("DATA_DIR", "data"),
            hb_interval=float(os.environ.get("HB_INTERVAL", "0.5")),
            hb_timeout=float(os.environ.get("HB_TIMEOUT", "2.0")),
            phase_timeout=float(os.environ.get("PHASE_TIMEOUT", "3.0")),
        )


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def digest_of(obj: dict) -> str:
    """Stable SHA-256 digest of a request payload (order-independent)."""
    return hashlib.sha256(
        json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def now() -> float:
    return time.monotonic()


@dataclass
class PaxosSlot:
    promised: Optional[Tuple[int, int]] = None       # highest promised ballot
    accepted_ballot: Optional[Tuple[int, int]] = None
    accepted_value: Optional[dict] = None
    chosen_value: Optional[dict] = None
    # proposer-side bookkeeping
    promises: Dict[int, dict] = field(default_factory=dict)
    accepts: set = field(default_factory=set)


@dataclass
class PbftSlot:
    pre_prepare_digest: Optional[str] = None
    request: Optional[dict] = None
    prepares: Dict[int, str] = field(default_factory=dict)   # replica -> digest
    commits: Dict[int, str] = field(default_factory=dict)    # replica -> digest
    prepared: bool = False
    committed: bool = False
    executed: bool = False


# --------------------------------------------------------------------------- #
# Node
# --------------------------------------------------------------------------- #
class Node:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.id = cfg.node_id
        self.n = cfg.num_nodes
        self.f = (self.n - 1) // 3              # max Byzantine faults (PBFT)
        self.paxos_quorum = self.n // 2 + 1     # majority (Paxos / crash)
        self.pbft_quorum = 2 * self.f + 1       # 2f+1 (PBFT prepared/committed)
        self.mode = cfg.mode

        # --- crypto / PKI ---
        self.priv = crypto.load_private_key(self.id, cfg.key_dir)
        self.pubs = crypto.load_public_keys(self.n, cfg.key_dir)

        # --- transport ---
        self.tp = Transport(cfg.listen_host, cfg.listen_port, dict(cfg.peers))
        self.tp.on_message(self.on_message)

        # --- failure detection / leadership ---
        self.last_seen: Dict[int, float] = {self.id: now()}
        self.view: int = 0
        self._last_leader: int = self.id

        # --- replicated log (append-only, applied in slot/seq order) ---
        self.log: List[dict] = []
        self.applied_upto: int = -1
        os.makedirs(cfg.data_dir, exist_ok=True)
        self.log_path = os.path.join(cfg.data_dir, f"node{self.id}.log")

        # --- Paxos state ---
        self.paxos: Dict[int, PaxosSlot] = {}
        self.paxos_next_slot = 0
        self.paxos_round = 0

        # --- PBFT state ---
        self.pbft: Dict[int, PbftSlot] = {}
        self.pbft_next_seq = 0
        self.pbft_last_executed = -1

        # --- client bookkeeping ---
        self.client_addr: Dict[str, Address] = {}   # client_id -> addr (for replies)
        self.replied: set = set()                    # (client_id, req_id) already answered
        self.pending: Dict[str, float] = {}          # req key -> submit time (view-change timer)
        self.executed_requests: set = set()          # (client_id, req_id) already in the log
        self.in_progress: set = set()                # (client_id, req_id) currently being decided
        self.index_of: Dict[tuple, int] = {}         # (client_id, req_id) -> committed log index

    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #
    async def run(self) -> None:
        await self.tp.start_server()
        self.log_event(
            f"START node{self.id} mode={self.mode} n={self.n} f={self.f} "
            f"paxos_q={self.paxos_quorum} pbft_q={self.pbft_quorum}"
        )
        await asyncio.gather(
            self._heartbeat_loop(),
            self._failure_detector_loop(),
        )

    def log_event(self, msg: str) -> None:
        print(f"[{time.strftime('%H:%M:%S')}] [node{self.id}] {msg}", flush=True)

    # ------------------------------------------------------------------ #
    # Leader election (heartbeat / lowest live id)
    # ------------------------------------------------------------------ #
    async def _heartbeat_loop(self) -> None:
        while True:
            self.last_seen[self.id] = now()
            await self.tp.broadcast(
                {"type": "HEARTBEAT", "src": self.id, "view": self.view},
                exclude={self.id},
            )
            await asyncio.sleep(self.cfg.hb_interval)

    def alive_nodes(self) -> List[int]:
        t = now()
        alive = [self.id]
        for pid in self.cfg.peers:
            if pid == self.id:
                continue
            if t - self.last_seen.get(pid, -1e9) < self.cfg.hb_timeout:
                alive.append(pid)
        return sorted(alive)

    def leader(self) -> int:
        """Deterministic leader = lowest-id live node. Because progress requires a
        majority/2f+1 quorum, a minority partition's 'leader' can never commit,
        so there is no split-brain in the sense that matters: at most one leader
        can make progress."""
        return self.alive_nodes()[0]

    def is_leader(self) -> bool:
        return self.leader() == self.id

    async def _failure_detector_loop(self) -> None:
        while True:
            ldr = self.leader()
            if ldr != self._last_leader:
                # Leadership changed => a "new leader elected" / PBFT view change.
                self.view += 1
                self.log_event(
                    f"LEADER CHANGE -> node{ldr} is now Proposer/Primary "
                    f"(view={self.view}, alive={self.alive_nodes()})"
                )
                self._last_leader = ldr
                if self.mode == "B" and ldr == self.id:
                    # New primary re-drives any pending requests it knows about.
                    await self._pbft_redrive_pending()
            await asyncio.sleep(self.cfg.hb_interval)

    # ------------------------------------------------------------------ #
    # Message dispatch
    # ------------------------------------------------------------------ #
    async def on_message(self, msg: dict) -> None:
        t = msg.get("type")
        if t == "HEARTBEAT":
            self.last_seen[msg["src"]] = now()
            return
        if t == "CONTROL":           # runtime mode switch (Mode B overrides Mode A)
            await self._on_control(msg)
            return
        if t == "CLIENT_REQUEST":
            await self._on_client_request(msg)
            return

        # ----- Paxos -----
        if t == "PREPARE":
            await self._on_prepare(msg)
        elif t == "PROMISE":
            await self._on_promise(msg)
        elif t == "ACCEPT":
            await self._on_accept(msg)
        elif t == "ACCEPTED":
            await self._on_accepted(msg)
        elif t == "DECIDE":
            await self._on_decide(msg)
        # ----- PBFT -----
        elif t == "PRE_PREPARE":
            await self._on_pre_prepare(msg)
        elif t == "PBFT_PREPARE":
            await self._on_pbft_prepare(msg)
        elif t == "COMMIT":
            await self._on_commit(msg)
        elif t == "FORWARD":          # request forwarded to the leader/primary
            await self._on_client_request(msg["request"])

    async def _on_control(self, msg: dict) -> None:
        new_mode = msg.get("mode", self.mode).upper()
        if new_mode != self.mode:
            self.log_event(f"MODE SWITCH {self.mode} -> {new_mode}")
            self.mode = new_mode

    # ================================================================== #
    # CLIENT ENTRY POINT
    # ================================================================== #
    async def _on_client_request(self, msg: dict) -> None:
        key = (msg["client_id"], msg["req_id"])
        # Remember where to send the reply.
        if "reply_to" in msg:
            self.client_addr[msg["client_id"]] = tuple(msg["reply_to"])

        # Exactly-once: if this request is already committed, just re-acknowledge
        # it idempotently (handles client retries after timeouts / leader changes)
        # WITHOUT proposing it a second time.
        if key in self.executed_requests:
            await self._deliver_reply(key[0], key[1], self.index_of.get(key, -1))
            return

        if not self.is_leader():
            # Forward to the current leader/primary.
            await self.tp.send(self.leader(), {"type": "FORWARD", "request": msg})
            return

        # Leader-side de-dup: do not start a second consensus instance for a
        # request that is already being decided.
        if key in self.in_progress:
            return
        self.in_progress.add(key)

        self.pending[f"{key[0]}:{key[1]}"] = now()
        if self.mode == "A":
            await self._paxos_propose(msg)
        else:
            await self._pbft_pre_prepare(msg)

    # ================================================================== #
    # MODE A : BASIC PAXOS
    # ================================================================== #
    async def _paxos_propose(self, request: dict) -> None:
        slot = self.paxos_next_slot
        self.paxos_next_slot += 1
        self.paxos_round += 1
        ballot = (self.paxos_round, self.id)
        ps = self.paxos.setdefault(slot, PaxosSlot())
        ps.promises = {}
        ps.accepts = set()
        ps._proposed_value = request  # type: ignore[attr-defined]
        ps._ballot = ballot           # type: ignore[attr-defined]  ballot driving THIS slot
        self.log_event(f"PAXOS PROPOSE slot={slot} ballot={ballot} txn={request['txn']!r}")
        # Phase 1a: PREPARE -> all (incl. self via direct call)
        prepare = {"type": "PREPARE", "src": self.id, "slot": slot, "ballot": list(ballot)}
        await self._on_prepare(prepare)               # count self
        await self.tp.broadcast(prepare, exclude={self.id})

    async def _on_prepare(self, msg: dict) -> None:
        slot = msg["slot"]
        ballot = tuple(msg["ballot"])
        ps = self.paxos.setdefault(slot, PaxosSlot())
        # Phase 1b: PROMISE if ballot strictly greater than anything promised.
        if ps.promised is None or ballot > ps.promised:
            ps.promised = ballot
            promise = {
                "type": "PROMISE", "src": self.id, "slot": slot, "ballot": list(ballot),
                "accepted_ballot": list(ps.accepted_ballot) if ps.accepted_ballot else None,
                "accepted_value": ps.accepted_value,
            }
            if msg["src"] == self.id:
                await self._on_promise(promise)
            else:
                await self.tp.send(msg["src"], promise)

    async def _on_promise(self, msg: dict) -> None:
        slot = msg["slot"]
        ps = self.paxos.get(slot)
        if ps is None or not hasattr(ps, "_proposed_value"):
            return
        # Only promises matching the ballot we are driving on THIS slot count
        # (robust when several proposals are in flight concurrently).
        if tuple(msg["ballot"]) != ps._ballot:  # type: ignore[attr-defined]
            return
        ps.promises[msg["src"]] = msg
        if len(ps.promises) == self.paxos_quorum:
            # Phase 2a: pick value -- highest accepted_value among promises, else our own.
            best_ballot = None
            chosen_val = ps._proposed_value  # type: ignore[attr-defined]
            for pr in ps.promises.values():
                if pr["accepted_value"] is not None:
                    ab = tuple(pr["accepted_ballot"])
                    if best_ballot is None or ab > best_ballot:
                        best_ballot = ab
                        chosen_val = pr["accepted_value"]
            ballot = ps._ballot  # type: ignore[attr-defined]
            self.log_event(
                f"PAXOS quorum of PROMISE slot={slot} -> ACCEPT value={chosen_val['txn']!r}"
            )
            accept = {
                "type": "ACCEPT", "src": self.id, "slot": slot,
                "ballot": list(ballot), "value": chosen_val,
            }
            await self._on_accept(accept)
            await self.tp.broadcast(accept, exclude={self.id})

    async def _on_accept(self, msg: dict) -> None:
        slot = msg["slot"]
        ballot = tuple(msg["ballot"])
        ps = self.paxos.setdefault(slot, PaxosSlot())
        # Phase 2b: ACCEPTED if we have not promised a higher ballot.
        if ps.promised is None or ballot >= ps.promised:
            ps.promised = ballot
            ps.accepted_ballot = ballot
            ps.accepted_value = msg["value"]
            accepted = {"type": "ACCEPTED", "src": self.id, "slot": slot, "ballot": list(ballot)}
            if msg["src"] == self.id:
                await self._on_accepted(accepted)
            else:
                await self.tp.send(msg["src"], accepted)

    async def _on_accepted(self, msg: dict) -> None:
        slot = msg["slot"]
        ps = self.paxos.get(slot)
        if ps is None or ps.chosen_value is not None:
            return
        ps.accepts.add(msg["src"])
        if len(ps.accepts) >= self.paxos_quorum:
            # Value is chosen.
            value = ps.accepted_value
            ps.chosen_value = value
            self.log_event(f"PAXOS CHOSEN slot={slot} txn={value['txn']!r} (quorum reached)")
            await self.tp.broadcast(
                {"type": "DECIDE", "src": self.id, "slot": slot, "value": value},
                exclude={self.id},
            )
            self._commit_slot(slot, value)

    async def _on_decide(self, msg: dict) -> None:
        slot = msg["slot"]
        ps = self.paxos.setdefault(slot, PaxosSlot())
        if ps.chosen_value is None:
            ps.chosen_value = msg["value"]
            self._commit_slot(slot, msg["value"])

    def _commit_slot(self, slot: int, value: dict) -> None:
        """Apply chosen Paxos slots IN ORDER -> linearizable append-only log."""
        ps = self.paxos.setdefault(slot, PaxosSlot())
        ps.chosen_value = value
        # Apply every contiguous chosen slot after applied_upto.
        s = self.applied_upto + 1
        while s in self.paxos and self.paxos[s].chosen_value is not None:
            self._append_to_disk(s, self.paxos[s].chosen_value)
            self.applied_upto = s
            asyncio.create_task(self._reply_committed(self.paxos[s].chosen_value, s))
            s += 1

    # ================================================================== #
    # MODE B : PBFT  (Pre-prepare / Prepare / Commit, signed)
    # ================================================================== #
    def _sign(self, fields: dict) -> str:
        return crypto.sign(self.priv, json.dumps(fields, sort_keys=True).encode())

    def _verify(self, src: int, fields: dict, sig: str) -> bool:
        return crypto.verify(self.pubs[src], json.dumps(fields, sort_keys=True).encode(), sig)

    async def _pbft_pre_prepare(self, request: dict) -> None:
        """Primary assigns a sequence number and multicasts a signed PRE-PREPARE."""
        seq = self.pbft_next_seq
        self.pbft_next_seq += 1
        d = digest_of(request)
        slot = self.pbft.setdefault(seq, PbftSlot())
        slot.pre_prepare_digest = d
        slot.request = request
        core = {"view": self.view, "seq": seq, "digest": d}
        self.log_event(f"PBFT PRE-PREPARE seq={seq} digest={d[:8]} txn={request['txn']!r}")
        pp = {"type": "PRE_PREPARE", "src": self.id, **core,
              "request": request, "sig": self._sign(core)}
        await self.tp.broadcast(pp, exclude={self.id})
        # The primary also enters PREPARE phase by counting its own pre-prepare.
        await self._pbft_send_prepare(seq, d)

    async def _on_pre_prepare(self, msg: dict) -> None:
        core = {"view": msg["view"], "seq": msg["seq"], "digest": msg["digest"]}
        # Authenticate: must be signed by the *expected primary* of this view.
        if msg["src"] != self.leader():
            self.log_event(f"PBFT DROP PRE-PREPARE from non-primary node{msg['src']}")
            return
        if not self._verify(msg["src"], core, msg["sig"]):
            self.log_event(f"PBFT DROP PRE-PREPARE seq={msg['seq']} BAD SIGNATURE")
            return
        if digest_of(msg["request"]) != msg["digest"]:
            self.log_event(f"PBFT DROP PRE-PREPARE seq={msg['seq']} digest mismatch (forged)")
            return
        seq = msg["seq"]
        slot = self.pbft.setdefault(seq, PbftSlot())
        if slot.pre_prepare_digest is not None and slot.pre_prepare_digest != msg["digest"]:
            # Primary equivocation: two different pre-prepares for one seq -> reject.
            self.log_event(f"PBFT EQUIVOCATION detected at seq={seq}; ignoring conflicting pre-prepare")
            return
        slot.pre_prepare_digest = msg["digest"]
        slot.request = msg["request"]
        await self._pbft_send_prepare(seq, msg["digest"])

    async def _pbft_send_prepare(self, seq: int, d: str) -> None:
        core = {"view": self.view, "seq": seq, "digest": d}
        pr = {"type": "PBFT_PREPARE", "src": self.id, **core, "sig": self._sign(core)}
        # Count own prepare, then multicast.
        await self._on_pbft_prepare(pr)
        await self.tp.broadcast(pr, exclude={self.id})

    async def _on_pbft_prepare(self, msg: dict) -> None:
        core = {"view": msg["view"], "seq": msg["seq"], "digest": msg["digest"]}
        if not self._verify(msg["src"], core, msg["sig"]):
            self.log_event(f"PBFT DROP PREPARE seq={msg['seq']} BAD SIGNATURE from node{msg['src']}")
            return
        seq = msg["seq"]
        slot = self.pbft.setdefault(seq, PbftSlot())
        prev = slot.prepares.get(msg["src"])
        if prev is not None and prev != msg["digest"]:
            self.log_event(f"PBFT EQUIVOCATION: node{msg['src']} sent conflicting PREPAREs at seq={seq}")
            return
        slot.prepares[msg["src"]] = msg["digest"]
        await self._pbft_check_prepared(seq)

    async def _pbft_check_prepared(self, seq: int) -> None:
        slot = self.pbft.get(seq)
        if slot is None or slot.prepared or slot.pre_prepare_digest is None:
            return
        d = slot.pre_prepare_digest
        matching = sum(1 for x in slot.prepares.values() if x == d)
        # prepared = matching pre-prepare (counted via the primary's prepare) + 2f prepares.
        if matching >= 2 * self.f + 1:
            slot.prepared = True
            self.log_event(f"PBFT PREPARED seq={seq} digest={d[:8]} ({matching} matching) -> COMMIT")
            core = {"view": self.view, "seq": seq, "digest": d}
            cm = {"type": "COMMIT", "src": self.id, **core, "sig": self._sign(core)}
            await self._on_commit(cm)
            await self.tp.broadcast(cm, exclude={self.id})

    async def _on_commit(self, msg: dict) -> None:
        core = {"view": msg["view"], "seq": msg["seq"], "digest": msg["digest"]}
        if not self._verify(msg["src"], core, msg["sig"]):
            self.log_event(f"PBFT DROP COMMIT seq={msg['seq']} BAD SIGNATURE from node{msg['src']}")
            return
        seq = msg["seq"]
        slot = self.pbft.setdefault(seq, PbftSlot())
        slot.commits[msg["src"]] = msg["digest"]
        await self._pbft_check_committed(seq)

    async def _pbft_check_committed(self, seq: int) -> None:
        slot = self.pbft.get(seq)
        if slot is None or slot.committed or not slot.prepared:
            return
        d = slot.pre_prepare_digest
        matching = sum(1 for x in slot.commits.values() if x == d)
        if matching >= self.pbft_quorum:        # 2f+1 matching commits
            slot.committed = True
            self.log_event(f"PBFT COMMITTED-LOCAL seq={seq} ({matching} commits) ")
            self._pbft_execute_in_order()

    def _pbft_execute_in_order(self) -> None:
        s = self.pbft_last_executed + 1
        while s in self.pbft and self.pbft[s].committed and not self.pbft[s].executed:
            slot = self.pbft[s]
            slot.executed = True
            self.pbft_last_executed = s
            self._append_to_disk(s, slot.request)
            asyncio.create_task(self._reply_committed(slot.request, s))
            s += 1

    async def _pbft_redrive_pending(self) -> None:
        # A freshly-promoted primary re-issues pre-prepares for requests it has
        # seen but that are not yet executed (simplified view-change recovery).
        for seq, slot in sorted(self.pbft.items()):
            if slot.request is not None and not slot.committed:
                await self._pbft_pre_prepare(slot.request)

    # ================================================================== #
    # Disk log + client reply
    # ================================================================== #
    def _append_to_disk(self, index: int, value: dict) -> None:
        key = (value["client_id"], value["req_id"])
        if key in self.executed_requests:
            # Same client request was chosen in two slots (can happen if a leader
            # change re-proposed an in-flight request). Apply EXACTLY ONCE.
            self.log_event(
                f"DEDUP index={index} txn={value['txn']!r} already applied; skipping duplicate"
            )
            return
        entry = {
            "index": index,
            "txn": value["txn"],
            "client_id": value["client_id"],
            "req_id": value["req_id"],
            "mode": self.mode,
            "ts": time.time(),
        }
        self.log.append(entry)
        self.executed_requests.add((value["client_id"], value["req_id"]))
        self.index_of[(value["client_id"], value["req_id"])] = index
        self.in_progress.discard((value["client_id"], value["req_id"]))
        with open(self.log_path, "a") as f:        # APPEND-ONLY, fsync for durability
            f.write(json.dumps(entry) + "\n")
            f.flush()
            os.fsync(f.fileno())
        self.log_event(f"COMMIT->DISK index={index} txn={value['txn']!r} (mode {self.mode})")

    async def _reply_committed(self, value: dict, index: int) -> None:
        key = (value["client_id"], value["req_id"])
        if key in self.replied:
            return
        self.replied.add(key)
        self.pending.pop(f"{key[0]}:{key[1]}", None)
        await self._deliver_reply(value["client_id"], value["req_id"], index)

    async def _deliver_reply(self, client_id: str, req_id, index: int) -> None:
        """Send (or re-send) a CLIENT_REPLY to the client. Idempotent: safe to
        call again when a client retries an already-committed request."""
        addr = self.client_addr.get(client_id)
        if addr is None:
            return
        reply = {
            "type": "CLIENT_REPLY", "src": self.id,
            "client_id": client_id, "req_id": req_id,
            "index": index, "committed": True,
        }
        # Open a short-lived connection straight to the client.
        try:
            from transport import _encode
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(addr[0], addr[1]), timeout=2.0
            )
            writer.write(_encode(reply))
            await writer.drain()
            writer.close()
        except (ConnectionError, OSError, asyncio.TimeoutError):
            pass


# --------------------------------------------------------------------------- #
async def _main() -> None:
    cfg = Config.from_env()
    node = Node(cfg)
    await node.run()


if __name__ == "__main__":
    try:
        asyncio.run(_main())
    except KeyboardInterrupt:
        pass
