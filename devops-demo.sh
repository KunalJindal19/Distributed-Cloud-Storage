#!/usr/bin/env bash
#
# devops-demo.sh - the whole DevOps cycle in one command, on the VM (make devops-demo):
#
#   1. the platform: Kubernetes, the object store, the autoscaler, ELK, Jenkins, the encrypted secrets
#   2. what users see now: the release label of http://objectstore.local/app
#   3. a change: a new release label, committed and pushed (asks first; --yes does not)
#   4. downloads run without a pause for the whole update: "live patching" is measured, not claimed
#   5. the push goes through Jenkins: webhook, build + tests, Docker Hub, Ansible deploy, rolling update,
#      smoke test; every milestone printed as it happens
#   6. the change is live: the page shows the new label; no download failed
#   7. autoscaling: load on the workers until the HPA adds one
#   8. ELK: what the logs recorded about all of this, and the Kibana dashboard for that time
#
# Every claim is checked: PASS/FAIL per step, a summary at the end, exit code 0 only if all passed.
#
#   ./devops-demo.sh [--yes] [--no-push] [--no-scale] [--label TEXT]
#     --yes        commit and push without asking
#     --no-push    no change and no pipeline (steps 3-6 skipped): platform, autoscaling, ELK only
#     --no-scale   skip step 7 (it puts load on the cluster for up to 4 minutes)
#     --label      the new release label (default: "release <date time>")
#
# Environment: BASE_URL (http://objectstore.local), KIBANA_URL (http://kibana.local),
#   JENKINS_URL (http://localhost:8080), JENKINS_JOB (found by itself when Jenkins has one pipeline job),
#   JENKINS_USER + JENKINS_TOKEN (an API token: Jenkins > your name > Security; needed unless anonymous
#   users may read jobs; without them the pipeline is followed through Docker Hub and Kubernetes only),
#   SCALE_SECONDS (240), SCALE_CLIENTS (8), DEPLOY_TIMEOUT seconds (3600).
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source tests/k8s/lib.sh
need git curl jq kubectl perl

KIBANA_URL="${KIBANA_URL:-http://kibana.local}"
JENKINS_URL="${JENKINS_URL:-http://localhost:8080}"
JENKINS_JOB="${JENKINS_JOB:-}"
SCALE_SECONDS="${SCALE_SECONDS:-240}"
SCALE_CLIENTS="${SCALE_CLIENTS:-8}"
DEPLOY_TIMEOUT="${DEPLOY_TIMEOUT:-3600}"
ELK_NS="${ELK_NS:-logging}"
PAGE=controller/src/main/resources/static/app.html

YES=0 PUSH=1 SCALE=1 LABEL=""
while [ $# -gt 0 ]; do
    case "$1" in
        --yes) YES=1 ;;
        --no-push) PUSH=0 ;;
        --no-scale) SCALE=0 ;;
        --label) LABEL="${2:?--label needs a text}"; shift ;;
        -h|--help) sed -n '2,30p' "$0"; exit 0 ;;
        *) echo "unknown option $1 (see --help)" >&2; exit 2 ;;
    esac
    shift
done

WORK=$(mktemp -d)
LOAD_PIDS=()
stop_background() {
    touch "$WORK/stop"
    [ ${#LOAD_PIDS[@]} -gt 0 ] && wait "${LOAD_PIDS[@]}" 2>/dev/null
    LOAD_PIDS=()
    rm -f "$WORK/stop"
}
trap 'stop_background; rm -rf "$WORK"' EXIT
trap 'echo; echo "interrupted"; exit 130' INT

START_ISO=$(date -u +%Y-%m-%dT%H:%M:%SZ)
T0=$SECONDS
elapsed() { printf '%2d:%02d' $(((SECONDS - T0) / 60)) $(((SECONDS - T0) % 60)); }
note() { printf '  [%s] %s\n' "$(elapsed)" "$*"; }
now() { echo "${EPOCHREALTIME:-$SECONDS}"; }
image_tag_of() { kube get "$1" -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null | sed 's/.*://'; }
served_label() { curl -sf "$BASE_URL/app" | grep -o 'id="release"[^>]*>[^<]*' | sed 's/.*>//'; }
es() { kubectl -n "$ELK_NS" exec elasticsearch-0 -- curl -s -H 'Content-Type: application/json' "$@"; }

# ---- Jenkins (optional: followed through its JSON API when it can be read) ----------------------------
JAUTH=()
[ -n "${JENKINS_USER:-}" ] && JAUTH=(-u "$JENKINS_USER:${JENKINS_TOKEN:-}")
jenkins() { curl -sf "${JAUTH[@]}" "$JENKINS_URL/$1"; }
find_job() {
    [ -n "$JENKINS_JOB" ] && return 0
    local jobs
    jobs=$(jenkins 'api/json?tree=jobs[name,_class]' | jq -r '.jobs[] | select(._class | test("WorkflowJob")) | .name') || return 1
    [ "$(wc -l <<<"$jobs")" -eq 1 ] && [ -n "$jobs" ] && JENKINS_JOB="$jobs"
}

# =====================================================================================================
say "DevOps demo: the object store at $BASE_URL, Kibana at $KIBANA_URL, Jenkins at $JENKINS_URL"

step "1. The platform"
kubectl get nodes -o wide | sed 's/^/  /'
echo
kube get statefulsets,deployments,hpa | sed 's/^/  /'
echo
check "the controller and at least 4 workers are ready" bash -c \
    "[ \"\$(kubectl -n $K8S_NS get sts controller -o jsonpath='{.status.readyReplicas}')\" = 1 ] &&
     [ \"\$(kubectl -n $K8S_NS get sts worker -o jsonpath='{.status.readyReplicas}')\" -ge 4 ]"
check "the autoscaler (HPA) watches the workers' CPU" kube get hpa worker
check "ELK is running (Elasticsearch, Logstash, Kibana, Filebeat)" bash -c \
    "kubectl -n $ELK_NS wait --for=condition=available deploy/logstash deploy/kibana --timeout=5s &&
     kubectl -n $ELK_NS exec elasticsearch-0 -- curl -sf 'localhost:9200/_cluster/health?wait_for_status=yellow&timeout=5s'"
check "Jenkins answers at $JENKINS_URL" bash -c "curl -s -o /dev/null -w '%{http_code}' '$JENKINS_URL/login' | grep -q 200"
VAULT_FILE=ansible/group_vars/all/vault.yml
if [ -f "$VAULT_FILE" ]; then
    note "the deployment's secrets, as versioned in git: $(head -1 "$VAULT_FILE") ... (encrypted)"
fi
check "the secrets are encrypted with Ansible Vault ($VAULT_FILE)" grep -q '^\$ANSIBLE_VAULT;' "$VAULT_FILE"
check "no password in the Kubernetes manifests" bash -c "! grep -rqi 'ADMIN_PASSWORD=' k8s"
admin_works() { curl -sf -u "$ADMIN" "$API/cluster/health" > /dev/null; }
check "the admin password works (read from the Secret Ansible made)" admin_works
if ! admin_works; then
    echo "  The steps below need the admin account. If ADMIN_PASSWORD is set in your shell, unset it;" >&2
    echo "  the deployed password is the one make k8s-admin-password prints." >&2
    summary; exit 1
fi

if [ "$PUSH" = 1 ]; then
    step "2. What users see now"
    BEFORE_TAG=$(image_tag_of statefulset/controller)
    BEFORE_LABEL=$(served_label)
    note "running images: tag $BEFORE_TAG"
    note "$BASE_URL/app shows the release label: \"$BEFORE_LABEL\""

    step "3. A change, pushed"
    BRANCH=$(git rev-parse --abbrev-ref HEAD)
    git fetch -q 2>/dev/null
    if ! git rev-parse -q --verify '@{u}' > /dev/null; then
        echo "  The branch $BRANCH has no upstream to push to: git push -u origin $BRANCH first" >&2; exit 1
    fi
    if [ "$(git rev-list --count 'HEAD..@{u}')" -gt 0 ]; then
        echo "  The branch $BRANCH is behind its upstream: git pull first" >&2; exit 1
    fi
    if ! git diff --quiet -- "$PAGE" || ! git diff --cached --quiet; then
        echo "  $PAGE has uncommitted changes, or something is staged: commit or stash it first" >&2; exit 1
    fi
    # Both before the page changes, so a missing setup never leaves it edited.
    if ! git var GIT_AUTHOR_IDENT > /dev/null 2>&1; then
        echo "  git does not know who commits on this machine: set it once with" >&2
        echo "    git config --global user.name \"<name>\"; git config --global user.email \"<e-mail>\"" >&2
        exit 1
    fi
    if ! GIT_TERMINAL_PROMPT=0 git push -q --dry-run > /dev/null 2>&1; then
        echo "  git push does not work here without typing a password (or GitHub refused it)." >&2
        echo "  Store a GitHub token once: see \"Pushing from the VM\" in docs/demo.md" >&2
        exit 1
    fi
    LABEL="${LABEL:-release $(date '+%d %b %H:%M')}"
    NEW="$LABEL" perl -pi -e 's/(id="release"[^>]*>)[^<]*</$1$ENV{NEW}</' "$PAGE"
    git --no-pager diff --color=always -U0 -- "$PAGE" | sed 's/^/  /'
    if [ "$YES" != 1 ]; then
        read -rp "  Commit this change and push it to $BRANCH (Jenkins builds and deploys it)? [y/N] " answer < /dev/tty
        if [ "$answer" != y ] && [ "$answer" != Y ]; then
            git checkout -q -- "$PAGE"; echo "  Nothing pushed (the page is back as it was)."; exit 1
        fi
    fi
    if ! git commit -q -m "Release label: $LABEL" -- "$PAGE"; then
        git checkout -q -- "$PAGE"; echo "  git commit failed (the page is back as it was)" >&2; exit 1
    fi
    if ! git push -q; then
        # Undo the commit nobody has seen, so the next run starts from the same state.
        git reset -q --soft HEAD~1 && git checkout -q HEAD -- "$PAGE"
        echo "  git push failed: the commit is undone and the page is back as it was" >&2; exit 1
    fi
    COMMIT=$(git rev-parse HEAD)
    NEW_TAG=$(git rev-parse --short=12 HEAD)
    note "pushed commit $NEW_TAG to $BRANCH: GitHub calls Jenkins' webhook now"

    step "4. Downloads keep running during the whole update"
    check "the cluster accepts writes" wait_writable 120
    head -c 3000000 /dev/urandom > "$WORK/live.bin"
    LIVE_SUM=$(sha256 "$WORK/live.bin")
    LIVE_ID=$(upload "$WORK/live.bin" | jq -r '.object_id')
    check "uploaded a 3 MB object to download during the update ($LIVE_ID)" test -n "$LIVE_ID" -a "$LIVE_ID" != null
    (
        while [ ! -e "$WORK/stop" ]; do
            t=$(now)
            # Like any client: a request that meets the controller restarting (connection refused, 502/503)
            # is retried; a wrong byte is never accepted.
            if curl -sf --retry 30 --retry-delay 1 --retry-all-errors --max-time 120 -u "$ADMIN" \
                    -o "$WORK/live.out" "$API/objects/$LIVE_ID" && [ "$(sha256 "$WORK/live.out")" = "$LIVE_SUM" ]; then
                r=ok
            else
                r=bad
            fi
            echo "$r $(awk -v a="$t" -v b="$(now)" 'BEGIN {printf "%.1f", b - a}')" >> "$WORK/live.log"
            sleep 1
        done
    ) &
    LOAD_PIDS+=($!)
    note "one download per second, each compared byte for byte with the original"

    step "5. Jenkins builds, tests, publishes and deploys it"
    JENKINS_OK=0
    if find_job && jenkins "job/$JENKINS_JOB/api/json?tree=name" > /dev/null; then
        JENKINS_OK=1
        note "following the Jenkins job $JENKINS_JOB"
    else
        note "Jenkins' API is not readable (set JENKINS_USER, JENKINS_TOKEN, JENKINS_JOB): following the"
        note "pipeline through Docker Hub and Kubernetes instead; the stages are at $JENKINS_URL"
    fi
    REPO=$(kube get statefulset/controller -o jsonpath='{.spec.template.spec.containers[0].image}' | sed 's#/.*##')
    BUILD="" BUILD_DONE=0 BUILD_RESULT="" HUB=0 APPLIED=0 ROLLED=0 LAST_WORKERS=""
    declare -A SHOWN=()
    deadline=$((SECONDS + DEPLOY_TIMEOUT))
    while [ $SECONDS -lt $deadline ]; do
        if [ "$JENKINS_OK" = 1 ] && [ "$BUILD_DONE" = 0 ]; then
            if [ -z "$BUILD" ]; then
                BUILD=$(jenkins "job/$JENKINS_JOB/api/json?tree=builds[number,actions[lastBuiltRevision[SHA1]]]{0,10}" \
                    | jq -r --arg sha "$COMMIT" '[.builds[] | select(any(.actions[]?; .lastBuiltRevision?.SHA1? == $sha))][0].number // empty')
                [ -n "$BUILD" ] && note "Jenkins build #$BUILD started (the webhook): $JENKINS_URL/job/$JENKINS_JOB/$BUILD/"
            fi
            if [ -n "$BUILD" ]; then
                while IFS='|' read -r name status; do
                    [ -z "$name" ] && continue
                    key="$name|$status"
                    [ -n "${SHOWN[$key]:-}" ] && continue
                    SHOWN[$key]=1
                    case "$status" in
                        IN_PROGRESS) note "  stage $name ..." ;;
                        SUCCESS) note "  stage $name: passed" ;;
                        NOT_EXECUTED) ;;
                        *) note "  stage $name: $status" ;;
                    esac
                done < <(jenkins "job/$JENKINS_JOB/$BUILD/wfapi/describe" | jq -r '.stages[]? | "\(.name)|\(.status)"')
                state=$(jenkins "job/$JENKINS_JOB/$BUILD/api/json?tree=building,result")
                if [ "$(jq -r '.building' <<<"$state")" = false ]; then
                    BUILD_DONE=1; BUILD_RESULT=$(jq -r '.result' <<<"$state")
                    note "Jenkins build #$BUILD finished: $BUILD_RESULT"
                    [ "$BUILD_RESULT" != SUCCESS ] && break
                fi
            fi
        fi
        if [ "$HUB" = 0 ] && curl -sf "https://hub.docker.com/v2/repositories/$REPO/objectstore-controller/tags/$NEW_TAG" > /dev/null; then
            HUB=1; note "images $REPO/objectstore-*:$NEW_TAG are on Docker Hub"
        fi
        if [ "$APPLIED" = 0 ] && [ "$(image_tag_of statefulset/controller)" = "$NEW_TAG" ]; then
            APPLIED=1; note "Ansible applied the new images: rolling update started"
        fi
        if [ "$APPLIED" = 1 ] && [ "$ROLLED" = 0 ]; then
            w=$(kube get sts worker -o jsonpath='{.status.updatedReplicas}/{.spec.replicas} workers updated, {.status.readyReplicas} ready')
            [ "$w" != "$LAST_WORKERS" ] && { note "  $w"; LAST_WORKERS="$w"; }
            if kube rollout status statefulset/controller --timeout=1s > /dev/null 2>&1 \
                    && kube rollout status statefulset/worker --timeout=1s > /dev/null 2>&1 \
                    && [ "$(image_tag_of statefulset/worker)" = "$NEW_TAG" ]; then
                ROLLED=1; note "rolling update complete: every pod runs $NEW_TAG"
            fi
        fi
        if [ "$ROLLED" = 1 ] && { [ "$JENKINS_OK" = 0 ] || [ "$BUILD_DONE" = 1 ]; }; then
            break
        fi
        sleep 5
    done
    if [ "$JENKINS_OK" = 1 ]; then
        eq "Jenkins build of $NEW_TAG (build, tests, Docker Hub, deploy, smoke test)" "${BUILD_RESULT:-not finished}" SUCCESS
    fi
    eq "the images of $NEW_TAG are on Docker Hub" "$HUB" 1
    eq "Kubernetes runs $NEW_TAG (controller and workers)" "$ROLLED" 1

    step "6. The change is live"
    stop_background
    AFTER_LABEL=$(served_label)
    note "$BASE_URL/app now shows: \"$AFTER_LABEL\"   (it showed \"$BEFORE_LABEL\"; refresh the browser)"
    eq "the page shows the new release label" "$AFTER_LABEL" "$LABEL"
    TOTAL=$(wc -l < "$WORK/live.log" | tr -d ' ')
    BAD=$(grep -c '^bad' "$WORK/live.log")
    SLOWEST=$(sort -k2 -n -r "$WORK/live.log" | head -1 | cut -d' ' -f2)
    note "$TOTAL downloads during the update, $BAD failed; the slowest took ${SLOWEST}s (the controller's restart)"
    check "downloads ran during the update" test "$TOTAL" -gt 0
    eq "no download failed or returned a wrong byte" "$BAD" 0
    curl -sf -u "$ADMIN" -X DELETE "$API/objects/$LIVE_ID" > /dev/null
fi

if [ "$SCALE" = 1 ]; then
    step "7. Autoscaling: load until the HPA adds a worker"
    BEFORE_WORKERS=$(kube get sts worker -o jsonpath='{.spec.replicas}')
    note "now $BEFORE_WORKERS workers; the HPA adds workers above 70% of their CPU request (4 to 6)"
    head -c 8000000 /dev/urandom > "$WORK/load.bin"
    for i in $(seq "$SCALE_CLIENTS"); do
        (
            while [ ! -e "$WORK/stop" ]; do
                id=$(curl -sf -u "$ADMIN" -H "Idempotency-Key: demo-load-$i-$RANDOM-$RANDOM" -F "file=@$WORK/load.bin" \
                    "$API/objects" | jq -r '.object_id // empty')
                [ -z "$id" ] && { sleep 1; continue; }
                curl -sf -u "$ADMIN" -o /dev/null "$API/objects/$id"
                curl -sf -u "$ADMIN" -o /dev/null "$API/objects/$id"
                curl -sf -u "$ADMIN" -X DELETE -o /dev/null "$API/objects/$id"
            done
        ) &
        LOAD_PIDS+=($!)
    done
    note "$SCALE_CLIENTS clients upload, download twice and delete 8 MB objects (up to ${SCALE_SECONDS}s)"
    SCALED=0 LAST=""
    deadline=$((SECONDS + SCALE_SECONDS))
    while [ $SECONDS -lt $deadline ]; do
        h=$(kube get hpa worker -o jsonpath='{.status.currentMetrics[0].resource.current.averageUtilization}% CPU (target 70%), {.status.currentReplicas} -> {.status.desiredReplicas} workers')
        [ "$h" != "$LAST" ] && { note "$h"; LAST="$h"; }
        if [ "$(kube get hpa worker -o jsonpath='{.status.desiredReplicas}')" -gt "$BEFORE_WORKERS" ] 2>/dev/null; then
            SCALED=1; break
        fi
        sleep 10
    done
    stop_background
    if [ "$SCALED" = 1 ]; then
        kube wait --for=condition=ready pod -l app=worker --timeout=180s > /dev/null 2>&1
        kube get pods -l app=worker | sed 's/^/  /'
        kube get pods -l app=worker --no-headers | grep -q Pending \
            && note "a Pending worker means minikube has no memory left for it (see docs/demo.md)"
    fi
    eq "the HPA scaled the workers up under load" "$SCALED" 1
    note "load stopped: the HPA removes the extra worker after 5 quiet minutes, one at a time (its chunks are repaired first)"
fi

step "8. ELK: what the logs recorded"
sleep 15   # the last lines: Filebeat -> Logstash -> Elasticsearch takes a few seconds
RANGE="{\"range\": {\"@timestamp\": {\"gte\": \"$START_ISO\"}}}"
EVENTS=$(es "localhost:9200/objectstore-logs-*/_search" -d "{\"size\": 0, \"query\": $RANGE,
    \"aggs\": {\"e\": {\"terms\": {\"field\": \"event\", \"size\": 20}},
               \"s\": {\"terms\": {\"field\": \"http.status\", \"size\": 10}},
               \"l\": {\"terms\": {\"field\": \"level\", \"size\": 5}}}}")
TOTAL_DOCS=$(jq -r '.hits.total.value // 0' <<<"$EVENTS")
note "$TOTAL_DOCS log lines since the demo started, by kind:"
jq -r '.aggregations.e.buckets[]? | "      \(.key): \(.doc_count)"' <<<"$EVENTS"
note "HTTP answers by status: $(jq -r '[.aggregations.s.buckets[]? | "\(.key) x\(.doc_count)"] | join(", ")' <<<"$EVENTS")"
note "log levels: $(jq -r '[.aggregations.l.buckets[]? | "\(.key) x\(.doc_count)"] | join(", ")' <<<"$EVENTS")"
check "the demo's activity reached Elasticsearch, parsed into events" test "$(jq -r '.aggregations.e.buckets | length' <<<"$EVENTS")" -gt 0
if [ "$PUSH" = 1 ]; then
    worker_events() {
        [ "$(es "localhost:9200/objectstore-logs-*/_count" -d "{\"query\": {\"bool\": {\"filter\": [$RANGE,
            {\"term\": {\"event\": \"worker_state\"}}]}}}" | jq -r '.count // 0')" -gt 0 ]
    }
    check "the rolling update is in the logs (workers leaving and re-registering)" worker_events
fi
DASH="$KIBANA_URL/app/dashboards#/view/objectstore-overview?_g=(time:(from:'$START_ISO',to:now))"
note "Kibana dashboard for exactly this demo: $DASH"
check "Kibana answers" bash -c "curl -s -o /dev/null -w '%{http_code}' '$KIBANA_URL/api/status' | grep -q 200"
if [ -n "${DISPLAY:-}${WAYLAND_DISPLAY:-}" ]; then
    (xdg-open "$DASH" > /dev/null 2>&1 &)
fi

summary
