# Shared helpers for the tests against the Kubernetes deployment (sourced, not run).
#
#   BASE_URL        where the controller is reached (default http://objectstore.local, the Ingress)
#   ADMIN_EMAIL     admin account (default admin@gmail.com)
#   ADMIN_PASSWORD  its password (default: the deployed one, from the Secret objectstore-secrets that
#                   Ansible fills from the Vault; admin123 if it cannot be read)
#   K8S_NS          namespace (default objectstore)

BASE_URL="${BASE_URL:-http://objectstore.local}"
API="$BASE_URL/api/v1"
K8S_NS="${K8S_NS:-objectstore}"
ADMIN_EMAIL="${ADMIN_EMAIL:-admin@gmail.com}"
if [ -z "${ADMIN_PASSWORD:-}" ]; then
    ADMIN_PASSWORD=$(kubectl -n "$K8S_NS" get secret objectstore-secrets \
        -o jsonpath='{.data.ADMIN_PASSWORD}' 2>/dev/null | base64 -d 2>/dev/null) || ADMIN_PASSWORD=""
    ADMIN_PASSWORD="${ADMIN_PASSWORD:-admin123}"
fi
ADMIN="$ADMIN_EMAIL:$ADMIN_PASSWORD"

PASSED=0
FAILED=0
FAILURES=()

say()  { printf '%s\n' "$*"; }
step() { printf '\n== %s\n' "$*"; }

# check "description" command...   : PASS if the command succeeds
check() {
    local what="$1"; shift
    if "$@" >/dev/null 2>&1; then
        PASSED=$((PASSED + 1)); printf '  PASS  %s\n' "$what"
    else
        FAILED=$((FAILED + 1)); FAILURES+=("$what"); printf '  FAIL  %s\n' "$what"
    fi
}

# eq "description" actual expected
eq() {
    if [ "$2" = "$3" ]; then
        PASSED=$((PASSED + 1)); printf '  PASS  %s\n' "$1"
    else
        FAILED=$((FAILED + 1)); FAILURES+=("$1 (got '$2', expected '$3')")
        printf '  FAIL  %s (got %s, expected %s)\n' "$1" "$2" "$3"
    fi
}

summary() {
    printf '\n%d passed, %d failed\n' "$PASSED" "$FAILED"
    if [ "$FAILED" -gt 0 ]; then
        printf '  - %s\n' "${FAILURES[@]}"
        return 1
    fi
}

sha256() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
    else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

need() {
    for tool in "$@"; do
        command -v "$tool" >/dev/null 2>&1 || { echo "missing tool: $tool" >&2; exit 2; }
    done
}

# HTTP status of a request: status GET url [curl args...]
status() {
    local method="$1" url="$2"; shift 2
    curl -s -o /dev/null -w '%{http_code}' -X "$method" "$@" "$url"
}

# Wait until the cluster accepts writes: not in safe mode and at least 2 workers ready.
wait_writable() {
    local deadline=$((SECONDS + ${1:-180})) health
    while [ $SECONDS -lt $deadline ]; do
        health=$(curl -sf -u "$ADMIN" "$API/cluster/health" 2>/dev/null) || health=""
        if [ -n "$health" ] && [ "$(jq -r '.safe_mode' <<<"$health")" = "false" ] \
                && [ "$(jq -r '.workers_ready' <<<"$health")" -ge 2 ]; then
            return 0
        fi
        sleep 2
    done
    return 1
}

# Upload a file as the admin; prints the JSON answer. upload FILE [KEY]
upload() {
    local key="${2:-k8s-test-$RANDOM-$RANDOM}"
    curl -sf -u "$ADMIN" -H "Idempotency-Key: $key" -F "file=@$1" "$API/objects"
}

metadata() { curl -sf -u "$ADMIN" "$API/objects/$1/metadata"; }

# True when every chunk has exactly 2 OK copies on 2 different ALIVE workers.
two_good_copies() {
    metadata "$1" | jq -e '.replication_ok and
        all(.chunks[]; ([.locations[] | select(.status == "OK" and .worker_status == "ALIVE") | .worker_id]
                        | (length == 2) and (unique | length == 2)) and (.locations | length == 2))' >/dev/null
}

# wait_until SECONDS command... : poll every 2 s
wait_until() {
    local deadline=$((SECONDS + $1)); shift
    while [ $SECONDS -lt $deadline ]; do
        "$@" >/dev/null 2>&1 && return 0
        sleep 2
    done
    return 1
}

# Download an object and compare it with the original file. downloads_ok ID FILE
downloads_ok() {
    local out; out=$(mktemp)
    curl -sf -u "$ADMIN" -o "$out" "$API/objects/$1" && [ "$(sha256 "$out")" = "$(sha256 "$2")" ]
    local rc=$?
    rm -f "$out"
    return $rc
}

kube() { kubectl -n "$K8S_NS" "$@"; }
