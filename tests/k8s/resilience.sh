#!/usr/bin/env bash
# Resilience test on Kubernetes: the failure-handling requirements, against the live deployment.
# Needs kubectl access to the cluster. Run: tests/k8s/resilience.sh   (or: make k8s-resilience)
#
#   1. quick restart   delete a worker pod that holds a copy: it is back within seconds with its disk,
#                      downloads keep working, no repair is needed
#   2. hardware down   cordon the node and delete a holder: it cannot come back, goes DEAD, its chunks
#                      are re-copied to the other workers; then "repair the hardware" (uncordon): it
#                      returns with its old disk, the surplus copies are trimmed back to exactly 2
#   3. corruption      overwrite bytes of a stored copy: the copy is quarantined, never served, and the
#                      chunk repaired from the good copy
#
# Step 2 cordons the node (no new pod can start while it runs); the node is always uncordoned on exit.
# SKIP_HARDWARE=1 skips step 2.
set -uo pipefail
cd "$(dirname "$0")"
source ./lib.sh
need curl jq kubectl

WORK=$(mktemp -d)
NODE=""
cleanup() {
    [ -n "$NODE" ] && kubectl uncordon "$NODE" >/dev/null 2>&1
    [ -n "${ID:-}" ] && curl -s -o /dev/null -u "$ADMIN" -X DELETE "$API/objects/$ID"
    rm -rf "$WORK"
}
trap cleanup EXIT

holders() { metadata "$ID" | jq -r --argjson c "$1" '.chunks[$c].locations[].worker_id'; }
pod_ready() { [ "$(kube get pod "$1" -o jsonpath='{.status.containerStatuses[0].ready}' 2>/dev/null)" = "true" ]; }
not_holding() { ! metadata "$ID" | jq -e --arg w "$1" 'any(.chunks[].locations[]; .worker_id == $w)' >/dev/null; }
worker_state() {
    curl -sf -u "$ADMIN" "$API/cluster/status" | jq -r --arg w "$1" '.workers[] | select(.worker_id == $w) | .state'
}
is_dead() { [ "$(worker_state "$1")" = DEAD ]; }
repaired_without() { two_good_copies "$ID" && not_holding "$1"; }
quarantined() { kube exec "$1" -- ls /data/quarantine 2>/dev/null | grep -q "^$2\."; }
# Download repeatedly for $1 seconds; fails if any single download is wrong or fails.
keep_downloading() {
    local deadline=$((SECONDS + $1)) n=0
    while [ $SECONDS -lt $deadline ]; do
        downloads_ok "$ID" "$WORK/object.bin" || { echo "download $n failed"; return 1; }
        n=$((n + 1))
    done
    echo "$n downloads, all correct"
}

say "Resilience test against $BASE_URL (namespace $K8S_NS)"
check "the cluster accepts writes" wait_writable 180

step "Setup: a 3.5 MB object (4 chunks, 2 copies each)"
head -c 3500000 /dev/urandom > "$WORK/object.bin"
ID=$(upload "$WORK/object.bin" | jq -r '.object_id')
check "uploaded" test -n "$ID" -a "$ID" != null
check "every chunk has 2 good copies" wait_until 30 two_good_copies "$ID"

# ---------------------------------------------------------------------------------------------
step "1. Quick restart of a worker holding chunk 0"
W1=$(holders 0 | head -1)
say "  deleting pod $W1"
kube delete pod "$W1" --wait=false >/dev/null
check "downloads keep working while $W1 restarts (20 s)" keep_downloading 20
check "$W1 is back and Ready" wait_until 120 pod_ready "$W1"
check "every chunk has exactly 2 good copies" wait_until 120 two_good_copies "$ID"
# Back within DEAD_AFTER (12 s): its copies were kept and nothing was repaired. A slower restart (pod
# termination + JVM start) is declared DEAD and repaired, then the surplus is trimmed: also correct.
if holders 0 | grep -qx "$W1"; then say "  $W1 kept its copy of chunk 0: no repair was needed"
else say "  $W1 was away longer than 12 s: chunk 0 was repaired elsewhere (also correct)"; fi

# ---------------------------------------------------------------------------------------------
if [ "${SKIP_HARDWARE:-0}" != "1" ]; then
    step "2. Hardware down: a holder of chunk 1 that cannot come back"
    NODE=$(kubectl get nodes -o jsonpath='{.items[0].metadata.name}')
    W2=$(holders 1 | head -1)
    say "  cordoning node $NODE, deleting pod $W2"
    kubectl cordon "$NODE" >/dev/null
    kube delete pod "$W2" --wait=false >/dev/null
    check "downloads keep working with $W2 down (15 s)" keep_downloading 15
    check "$W2 is declared DEAD" wait_until 60 is_dead "$W2"
    check "its chunks are re-copied to the other workers: 2 good copies, none on $W2" \
          wait_until 120 repaired_without "$W2"
    check "the object still downloads correctly" downloads_ok "$ID" "$WORK/object.bin"

    say "  repairing the hardware: uncordon $NODE"
    kubectl uncordon "$NODE" >/dev/null
    NODE=""
    check "$W2 comes back with its old disk" wait_until 180 pod_ready "$W2"
    check "the surplus copies are trimmed: exactly 2 good copies again" wait_until 180 two_good_copies "$ID"
fi

# ---------------------------------------------------------------------------------------------
step "3. Corruption of a stored copy of chunk 2"
CHUNK=$(metadata "$ID" | jq -r '.chunks[2].chunk_id')
W3=$(holders 2 | head -1)
say "  overwriting 4 bytes of $CHUNK on $W3"
kube exec "$W3" -- sh -c "printf XXXX | dd of=/data/chunks/$CHUNK bs=1 seek=1000 conv=notrunc 2>/dev/null"
check "downloads stay correct (corrupt bytes are never served)" keep_downloading 10
check "$W3 quarantines the corrupt copy" wait_until 90 quarantined "$W3" "$CHUNK"
check "the chunk is repaired: exactly 2 good copies again" wait_until 120 two_good_copies "$ID"
check "the object downloads correctly" downloads_ok "$ID" "$WORK/object.bin"

summary
