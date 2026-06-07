# Distributed Consensus Engine — Resilient State-Machine Replication

An append-only, linearizable transaction ledger replicated across a **5-node**
cluster, with two selectable fault-tolerance modes:

| Mode | Protocol | Tolerates |
|------|----------|-----------|
| **A** | Leader election + **Basic Paxos** | up to **2 crash** faults |
| **B** | **PBFT** (Ed25519-signed, 3-phase) | **1 Byzantine** (malicious) node |

The same node binary runs every replica. The active mode is chosen by the
`MODE` environment variable (`A` or `B`) and can be switched at runtime via a
signed `CONTROL` message. The elected leader (lowest live id) is simultaneously
the Paxos **Proposer** and the PBFT **Primary**.

---

## Repository layout

```
distributed-consensus-engine/
├── src/
│   ├── node.py          # consensus daemon: election + Paxos + PBFT
│   ├── adversary.py     # ByzantineNode subclass (equivocate / suppress / forge)
│   ├── client.py        # concurrent load client with retries + latency stats
│   ├── crypto_utils.py  # Ed25519 PKI: keygen, sign, verify
│   └── transport.py     # asyncio length-prefixed JSON over TCP
├── tests/
│   ├── chaos_test.sh    # latency / partition / crash injection via Toxiproxy
│   └── verify_ledgers.py# cross-replica safety checker
├── Dockerfile
├── docker-compose.yml   # 5 nodes + keygen + toxiproxy + load client
├── toxiproxy.json       # one proxy per node link
├── requirements.txt
└── project_report.pdf   # typed report (export from project_report.docx)
```

---

## Quick start

> Requires Docker + Docker Compose v2. Nothing else needs to be installed on the host.

### Mode A — Basic Paxos (crash tolerance)

```bash
MODE=A docker compose up --build -d        # keygen → toxiproxy → 5 nodes
docker compose --profile load up client    # submit a burst of transactions
bash tests/chaos_test.sh                    # inject faults, then verify
```

### Mode B — PBFT (Byzantine tolerance)

```bash
MODE=B docker compose up -d                 # node4 now runs as the adversary
bash tests/chaos_test.sh                    # observe BAD SIGNATURE / equivocation
```

### Check agreement / tear down

```bash
python tests/verify_ledgers.py              # prints the consistent committed prefix
docker compose down -v
```

---

## How it works

### Leader election
Nodes exchange `HEARTBEAT`s and deterministically elect the **lowest-id live
node**. Since the rule is a pure function of the observed live set, correct
nodes converge without a separate election protocol. Split-brain is impossible
because a leader cannot commit alone — Paxos needs a 3/5 majority and PBFT needs
`2f+1 = 3` matching messages, so only a quorum-holding side makes progress.

### Mode A — Basic Paxos
One Paxos instance per log slot: `Prepare → Promise → Accept → Accepted →
Decide`. Each slot binds its own ballot so a globally advancing round counter
can't invalidate Promises already gathered for an earlier slot. Any two
3-node quorums intersect, which is the safety guarantee.

### Mode B — PBFT
Three signed phases: `Pre-prepare → Prepare → Commit`. A value is *prepared*
after `2f+1 = 3` matching Prepares and *committed* after `2f+1 = 3` matching
Commits. Every message is Ed25519-signed; messages that fail verification are
dropped (`BAD SIGNATURE`), and conflicting digests for the same `(view, seq)`
are treated as equivocation and never counted toward a quorum.

### Exactly-once client semantics
Each replica keeps a per-key `executed` set, an `in_progress` guard, and applies
each chosen request at most once at apply time — so a request chosen in two
slots across a leader change is still applied exactly once, and re-submissions
get an idempotent reply.

### Key distribution (PKI)
A one-shot **keygen init-container** generates an Ed25519 keypair per node into a
shared **read-only** `/keys` volume (`node{i}.key` / `node{i}.pub`). Each node
loads its own private key and all peer public keys at startup. Mounting `/keys`
read-only models a trusted offline CA that distributes keys before the cluster
starts, keeping key bootstrap outside the Byzantine fault domain.

---

## Adversary model (`ADVERSARY_BEHAVIOR`)

| Behaviour | Attack | Why it fails |
|-----------|--------|--------------|
| `equivocate` | Different `Prepare` digests to even- vs odd-id peers | Honest replicas never gather 3 matching digests for the bad value |
| `suppress_commit` | Reaches *prepared*, never sends `Commit` | The 3 honest replicas still form a `2f+1` Commit quorum |
| `forge` | `Prepare` claiming `src=node0`, signed with adversary's key | Signature check fails → dropped as `BAD SIGNATURE` |

The adversary is honest in Mode A and only attacks in Mode B.

---

## Network fault injection

Every inter-node link is routed through **Toxiproxy** (one proxy per node), so
latency, bandwidth caps, and partitions can be injected on any link at runtime
through Toxiproxy's REST API without restarting the cluster. The client connects
**directly** to nodes, so injected faults affect only inter-node coordination.

`tests/chaos_test.sh` phases: baseline load → +300 ms latency on all links →
partition isolating the minority `{node3, node4}` → kill `node1` then `node2`
(two crashes) → restart and recover → `verify_ledgers.py` safety check.

---

## Why n = 5, f = 1
- **Crash (Paxos):** `2f_c + 1` nodes tolerate `f_c` crashes → 5 nodes tolerate **2 crashes**.
- **Byzantine (PBFT):** `3f + 1` nodes tolerate `f` Byzantine faults → 5 ≥ 4 tolerates **1**.

One cluster size satisfies both requirements; `node4` doubles as the fifth node
and the Byzantine adversary in Mode B.

---

## Local validation (no Docker)

A loopback harness exercising all five replicas + a client in one process passes
every scenario — 8/8 transactions committed, all ledgers identical, single
leader:

| Scenario | Mode | Adversary | Result |
|----------|------|-----------|--------|
| Crash-model baseline | A | — | PASS |
| PBFT equivocation | B | `equivocate` | PASS |
| PBFT commit suppression | B | `suppress_commit` | PASS |
| PBFT signature forgery | B | `forge` | PASS |
