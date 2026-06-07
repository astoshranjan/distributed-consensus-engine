#!/usr/bin/env bash
# =============================================================================
# chaos_test.sh — dynamically injects network faults and crashes while clients
# continuously submit transactions, then verifies that every replica's
# append-only ledger is identical (linearizable / safe).
#
# Prerequisites:
#   docker compose build
#   MODE=A docker compose up -d        # (or MODE=B for the Byzantine run)
#
# Run:
#   ./tests/chaos_test.sh
#
# Faults exercised:
#   * latency + jitter on every inter-node link        (Toxiproxy latency toxic)
#   * a network partition isolating a minority {3,4}    (Toxiproxy disable proxy)
#   * up to 2 simultaneous crash faults                 (docker compose kill)
#   * (MODE=B) a live Byzantine replica, node4          (adversary.py)
# =============================================================================
set -uo pipefail

TOX="${TOXIPROXY_URL:-http://localhost:8474}"
COMPOSE="docker compose"

banner() { echo; echo "============================================================"; echo ">>> $*"; echo "============================================================"; }
note()   { echo "    -- $*"; }

# ---- Toxiproxy helpers (REST API) ------------------------------------------
add_latency() { # proxy ms
  curl -s -X POST "$TOX/proxies/$1/toxics" \
    -d "{\"name\":\"lat_$1\",\"type\":\"latency\",\"stream\":\"downstream\",\"attributes\":{\"latency\":$2,\"jitter\":50}}" >/dev/null
}
disable_proxy() { curl -s -X POST "$TOX/proxies/$1" -d '{"enabled":false}' >/dev/null; }
reset_network() { curl -s -X POST "$TOX/reset" >/dev/null; }   # re-enable all proxies, drop all toxics

wait_for_toxiproxy() {
  note "waiting for Toxiproxy admin API at $TOX ..."
  for _ in $(seq 1 30); do
    if curl -sf "$TOX/version" >/dev/null 2>&1; then note "Toxiproxy is up"; return 0; fi
    sleep 1
  done
  echo "ERROR: Toxiproxy not reachable at $TOX"; exit 1
}

# ---- start a continuous client workload in the background ------------------
start_load() { # num_txns
  banner "Launching client workload ($1 transactions, runs through all faults)"
  $COMPOSE rm -sf client >/dev/null 2>&1 || true
  NUM_TXNS="$1" RUN_SECONDS=150 $COMPOSE --profile load run --rm -d --name dce_client client >/dev/null
}

# =============================================================================
wait_for_toxiproxy
reset_network
note "cluster mode: MODE=${MODE:-A}   adversary behavior: ${ADVERSARY_BEHAVIOR:-equivocate}"

start_load 40
sleep 4   # let the healthy baseline commit a few transactions

banner "PHASE 1 — DEGRADED NETWORK: +300ms latency on every link"
for p in node0 node1 node2 node3 node4; do add_latency "$p" 300; done
note "transactions should keep committing, just slower"
sleep 10
reset_network
note "network latency cleared"

banner "PHASE 2 — NETWORK PARTITION: isolating minority {node3, node4}"
disable_proxy node3
disable_proxy node4
note "majority {node0,node1,node2} = 3/5 -> must keep committing (Paxos liveness)"
note "minority {node3,node4} cannot reach quorum -> no split-brain commits"
sleep 12
reset_network
note "partition healed; node3/node4 rejoin and catch up via DECIDE/COMMIT"
sleep 6

banner "PHASE 3 — CRASH FAULTS: killing node1, then node2 (2 simultaneous crashes)"
$COMPOSE kill node1 >/dev/null 2>&1
note "node1 crashed -> 4 alive, majority intact"
sleep 6
$COMPOSE kill node2 >/dev/null 2>&1
note "node2 crashed -> 3 alive == majority (max tolerated for n=5); still committing"
sleep 10

banner "PHASE 4 — RECOVERY: restarting node1 and node2"
$COMPOSE start node1 node2 >/dev/null 2>&1
sleep 8

banner "Waiting for client workload to finish ..."
docker logs -f dce_client 2>&1 | sed 's/^/    [client] /' || true
$COMPOSE rm -sf client >/dev/null 2>&1 || true

banner "LEDGER CONSISTENCY CHECK across all replicas (./data/node*.log)"
python3 "$(dirname "$0")/verify_ledgers.py" ./data || python3 verify_ledgers.py ./data

if [ "${MODE:-A}" = "B" ]; then
  banner "BYZANTINE EVIDENCE — grep the adversary's footprint in the logs"
  note "Look for these in 'docker compose logs node0 node1 node2 node3':"
  note "  EQUIVOCATION detected ... | BAD SIGNATURE ... | (node4) SUPPRESSING COMMIT ..."
  note "...while every honest replica still shows COMMIT->DISK for the same txns."
fi

banner "CHAOS TEST COMPLETE"
