"""
crypto_utils.py
================
Key generation and message authentication for the consensus engine.

PBFT relies on *authenticated* messages: every replica signs the messages it
sends so that a Byzantine replica cannot forge messages on behalf of an honest
one or equivocate without being detected.  We use Ed25519 (fast, small, modern)
from the `cryptography` library.

KEY DISTRIBUTION MODEL
----------------------
A trusted bootstrap step (`generate_cluster_keys`) creates one Ed25519 key pair
per replica and writes them to a shared key directory:

    keys/
      node0.key   node0.pub
      node1.key   node1.pub
      ...

In Docker this directory is produced once by a `keygen` init container and
mounted **read-only** into every replica.  At start-up each replica loads:
  * its own PRIVATE key  (keys/node<id>.key)  -- never shared
  * the PUBLIC key of every replica (keys/node<id>.pub) -- the cluster PKI

This mirrors a real deployment where a CA/operator distributes public keys
out-of-band; only public keys travel, private keys never leave their owner.
"""

from __future__ import annotations

import os
from typing import Dict

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.exceptions import InvalidSignature


# --------------------------------------------------------------------------- #
# Key generation / bootstrap
# --------------------------------------------------------------------------- #
def generate_cluster_keys(num_nodes: int, key_dir: str) -> None:
    """Generate `num_nodes` Ed25519 key pairs and persist them under `key_dir`.

    Safe to call repeatedly: existing keys are left untouched so that a cluster
    restart keeps a stable identity (important for signature verification of
    persisted log entries).
    """
    os.makedirs(key_dir, exist_ok=True)
    for nid in range(num_nodes):
        priv_path = os.path.join(key_dir, f"node{nid}.key")
        pub_path = os.path.join(key_dir, f"node{nid}.pub")
        if os.path.exists(priv_path) and os.path.exists(pub_path):
            continue
        priv = Ed25519PrivateKey.generate()
        pub = priv.public_key()
        # Raw 32-byte encodings keep the files tiny and dependency-free to read.
        with open(priv_path, "wb") as f:
            f.write(priv.private_bytes_raw())
        with open(pub_path, "wb") as f:
            f.write(pub.public_bytes_raw())


# --------------------------------------------------------------------------- #
# Loading keys
# --------------------------------------------------------------------------- #
def load_private_key(node_id: int, key_dir: str) -> Ed25519PrivateKey:
    with open(os.path.join(key_dir, f"node{node_id}.key"), "rb") as f:
        return Ed25519PrivateKey.from_private_bytes(f.read())


def load_public_keys(num_nodes: int, key_dir: str) -> Dict[int, Ed25519PublicKey]:
    """Return {node_id: public_key} -- the cluster's public-key directory."""
    pubs: Dict[int, Ed25519PublicKey] = {}
    for nid in range(num_nodes):
        with open(os.path.join(key_dir, f"node{nid}.pub"), "rb") as f:
            pubs[nid] = Ed25519PublicKey.from_public_bytes(f.read())
    return pubs


# --------------------------------------------------------------------------- #
# Signing / verification
# --------------------------------------------------------------------------- #
def sign(private_key: Ed25519PrivateKey, payload: bytes) -> str:
    """Return a hex-encoded Ed25519 signature over `payload`."""
    return private_key.sign(payload).hex()


def verify(public_key: Ed25519PublicKey, payload: bytes, signature_hex: str) -> bool:
    """Verify a hex-encoded signature. Returns False on any failure."""
    try:
        public_key.verify(bytes.fromhex(signature_hex), payload)
        return True
    except (InvalidSignature, ValueError):
        return False


if __name__ == "__main__":
    # Manual smoke test / CLI bootstrap:  python crypto_utils.py keys 5
    import sys

    kdir = sys.argv[1] if len(sys.argv) > 1 else "keys"
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 5
    generate_cluster_keys(n, kdir)
    print(f"Generated {n} key pairs in '{kdir}/'")
