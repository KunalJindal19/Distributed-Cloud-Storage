#!/usr/bin/env bash
# Checks the ELK stack end to end: uploads, downloads and deletes an object through the object store,
# then finds those actions, parsed into fields, in Elasticsearch, and the dashboard in Kibana.
# Run after "make elk-up": tests/k8s/elk-check.sh   (or: make elk-check)
#
#   KIBANA_URL   default http://kibana.local      ELK_NS   default logging
# (and BASE_URL, ADMIN_EMAIL, ADMIN_PASSWORD as for the other tests)
set -uo pipefail
cd "$(dirname "$0")"
source ./lib.sh
need curl jq kubectl

KIBANA_URL="${KIBANA_URL:-http://kibana.local}"
ELK_NS="${ELK_NS:-logging}"
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

# Elasticsearch is not exposed outside the cluster: ask it from inside its own pod.
es() { kubectl -n "$ELK_NS" exec elasticsearch-0 -- curl -s -H 'Content-Type: application/json' "$@"; }
# Number of log documents matching a query (JSON "query" clause).
es_count() { es "localhost:9200/objectstore-logs-*/_count" -d "{\"query\": $1}" | jq -r '.count // 0'; }
has_docs() { [ "$(es_count "$1")" -ge "${2:-1}" ]; }
term() { printf '{"term": {"%s": "%s"}}' "$1" "$2"; }
all_of() { local IFS=,; printf '{"bool": {"filter": [%s]}}' "$*"; }

say "ELK check: object store at $BASE_URL, Kibana at $KIBANA_URL"

if ! kubectl get namespace "$ELK_NS" >/dev/null 2>&1; then
    echo "The ELK stack is not deployed (no namespace '$ELK_NS'). Deploy it first: make elk-up" >&2
    exit 1
fi

step "The stack is running"
check "Elasticsearch is healthy" bash -c \
    "kubectl -n $ELK_NS exec elasticsearch-0 -- curl -sf 'localhost:9200/_cluster/health?wait_for_status=yellow&timeout=5s'"
check "Logstash is ready" kubectl -n "$ELK_NS" wait --for=condition=available deploy/logstash --timeout=10s
check "Kibana is ready" kubectl -n "$ELK_NS" wait --for=condition=available deploy/kibana --timeout=10s
FB=$(kubectl -n "$ELK_NS" get ds filebeat -o jsonpath='{.status.numberReady}/{.status.desiredNumberScheduled}')
check "Filebeat runs on every node ($FB)" test "${FB%/*}" = "${FB#*/}" -a "${FB%/*}" -gt 0
check "the setup Job finished (template, retention, dashboard)" \
    kubectl -n "$ELK_NS" wait --for=condition=complete job/elk-setup --timeout=10s
# Fields typed as text (an index made before the template) would make every search below miss;
# "make elk-up" runs the setup Job again, which removes such an index.
right_types() { es "localhost:9200/objectstore-logs-*/_mapping/field/object_id,level" | grep -qv '"type":"text"'; }
check "the log indices use the template's field types (keyword, not text)" right_types

step "The object store's actions reach Elasticsearch"
check "the cluster accepts writes" wait_writable 120
NAME="elk-check-$(date +%s)-$RANDOM.bin"
head -c 1500000 /dev/urandom > "$WORK/$NAME"
ID=$(upload "$WORK/$NAME" | jq -r '.object_id')
check "upload ($NAME)" test -n "$ID" -a "$ID" != null
check "download" downloads_ok "$ID" "$WORK/$NAME"
check "delete" test "$(status DELETE "$API/objects/$ID" -u "$ADMIN")" = 204

say "  (waiting for the lines to travel Filebeat -> Logstash -> Elasticsearch)"
check "the upload is there: event=upload, its name, size and 2 chunks" wait_until 90 has_docs \
    "$(all_of "$(term event upload)" "$(term object_name "$NAME")" \
              '{"term": {"size_bytes": 1500000}}' '{"term": {"chunks": 2}}')"
check "the download is there: event=download for that object" wait_until 60 has_docs \
    "$(all_of "$(term event download)" "$(term object_id "$ID")")"
check "the delete is there: event=delete for that object" wait_until 60 has_docs \
    "$(all_of "$(term event delete)" "$(term object_id "$ID")")"
check "its HTTP request is there: POST /api/v1/objects -> 201, with a duration" wait_until 60 has_docs \
    "$(all_of "$(term event http_request)" "$(term http.method POST)" "$(term http.route /api/v1/objects)" \
              '{"term": {"http.status": 201}}' '{"exists": {"field": "duration_ms"}}')"
check "the workers' lines are there too (service=worker)" has_docs "$(term service worker)"
check "lines carry their level, category and pod" has_docs \
    "$(all_of "$(term service controller)" '{"exists": {"field": "level"}}' \
              '{"exists": {"field": "category"}}' '{"exists": {"field": "pod"}}')"

step "Kibana"
eq "Kibana answers" "$(status GET "$KIBANA_URL/api/status")" 200
eq "the data view objectstore-logs-* exists" \
    "$(status GET "$KIBANA_URL/api/saved_objects/index-pattern/objectstore-logs")" 200
eq "the dashboard exists" \
    "$(status GET "$KIBANA_URL/api/saved_objects/dashboard/objectstore-overview")" 200
say "  dashboard: $KIBANA_URL/app/dashboards#/view/objectstore-overview"

summary
