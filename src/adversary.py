"""
adversary.py
============
A *Byzantine* replica. It is a full, legitimate member of the 5-node cluster
(it participates in heartbeats, leader election and Paxos honestly) but in
Mode B (PBFT) it actively violates the protocol to try to corrupt the log.

The concrete misbehaviour is chosen by the ADVERSARY_BEHAVIOR environment
variable:

  equivocate       Sends CONFLICTING PREPARE digests to different peers
                   (the classic "two-faced" Byzantine attack). Honest replicas
                   only count PREPAREs whose digest matches the primary's
                   pre-prepare, so the forged digests are silently discarded and
                   the 2f+1 honest quorum still forms.

  suppress_commit  Reaches the PREPARED state but then stays SILENT, never
                   broadcasting its COMMIT, trying to stall progress. With n=5,
                   f=1 the remaining 2f+1 = 3 honest commits are still enough,
                   so the cluster commits anyway.

  forge            Impersonates an honest replica by sending a PREPARE with
                   src = some victim id, signed with the ADVERSARY'S key. Honest
                   replicas verify the signature against the *victim's* public
                   key, the check fails, and the message is dropped (logged as
                   BAD SIGNATURE) — demonstrating spoofing prevention.

Because n >= 3f+1 (5 >= 4) PBFT guarantees safety and liveness against this
single faulty replica; the chaos run shows the honest majority committing the
identical ledger regardless of which behaviour is active.
"""

from __future__ import annotations

import asyncio
import hashlib
import os

from node import Config, Node, digest_of  # noqa: F401  (digest_of used for clarity)


class ByzantineNode(Node):
    def __init__(self, cfg: Config, behavior: str):
        super().__init__(cfg)
        self.behavior = behavior
        self.log_event(f"BYZANTINE ADVERSARY active (behavior={self.behavior})")

    # ------------------------------------------------------------------ #
    # Override the PREPARE-sending step (equivocate / forge)
    # ------------------------------------------------------------------ #
    async def _pbft_send_prepare(self, seq: int, d: str) -> None:
        # Behave honestly in Paxos mode or when configured to suppress only.
        if self.mode != "B" or self.behavior in ("honest", "suppress_commit"):
            return await super()._pbft_send_prepare(seq, d)

        if self.behavior == "equivocate":
            good = {"view": self.view, "seq": seq, "digest": d}
            bad_digest = hashlib.sha256(f"forged-payload-{seq}".encode()).hexdigest()
            bad = {"view": self.view, "seq": seq, "digest": bad_digest}
            self.log_event(
                f"ADVERSARY EQUIVOCATING PREPARE seq={seq}: real digest -> even peers, "
                f"fake digest {bad_digest[:8]} -> odd peers"
            )
            # I still 'count' a correct prepare for myself so I look honest locally.
            await self._on_pbft_prepare(
                {"type": "PBFT_PREPARE", "src": self.id, **good, "sig": self._sign(good)}
            )
            for pid in self.cfg.peers:
                if pid == self.id:
                    continue
                core = good if (pid % 2 == 0) else bad
                msg = {"type": "PBFT_PREPARE", "src": self.id, **core, "sig": self._sign(core)}
                await self.tp.send(pid, msg)
            return

        if self.behavior == "forge":
            victim = (self.id + 1) % self.n
            core = {"view": self.view, "seq": seq, "digest": d}
            # Signed with MY key but claiming to be `victim` -> signature check fails.
            forged = {"type": "PBFT_PREPARE", "src": victim, **core, "sig": self._sign(core)}
            self.log_event(
                f"ADVERSARY FORGING PREPARE as node{victim} seq={seq} "
                f"(honest peers will reject: BAD SIGNATURE)"
            )
            await self.tp.broadcast(forged, exclude={self.id})
            return

        return await super()._pbft_send_prepare(seq, d)

    # ------------------------------------------------------------------ #
    # Override the prepared-check to SUPPRESS the COMMIT broadcast
    # ------------------------------------------------------------------ #
    async def _pbft_check_prepared(self, seq: int) -> None:
        if self.mode == "B" and self.behavior == "suppress_commit":
            slot = self.pbft.get(seq)
            if slot is None or slot.prepared or slot.pre_prepare_digest is None:
                return
            d = slot.pre_prepare_digest
            matching = sum(1 for x in slot.prepares.values() if x == d)
            if matching >= 2 * self.f + 1:
                slot.prepared = True
                self.log_event(
                    f"ADVERSARY SUPPRESSING COMMIT seq={seq}: reached PREPARED "
                    f"but staying silent (honest 2f+1 still commit)"
                )
            return
        return await super()._pbft_check_prepared(seq)


async def _main() -> None:
    cfg = Config.from_env()
    behavior = os.environ.get("ADVERSARY_BEHAVIOR", "equivocate").lower()
    node = ByzantineNode(cfg, behavior)
    await node.run()


if __name__ == "__main__":
    try:
        asyncio.run(_main())
    except KeyboardInterrupt:
        pass
