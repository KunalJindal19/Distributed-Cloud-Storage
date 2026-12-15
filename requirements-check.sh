#!/usr/bin/env bash
#
# requirements-check.sh - is every requirement of the project guidelines met? Run on the VM:
#
#   export JENKINS_USER=<user> JENKINS_TOKEN=<API token>      # Jenkins > your name > Security > API Token
#   make requirements                  (or: ./requirements-check.sh [--quick])
#
# Goes through the guidelines in their order and collects the evidence from the real systems: GitHub,
# Jenkins' build history, Docker Hub, the cluster, the served page, Elasticsearch and Kibana. Each
# requirement ends as
#
#   PROVEN       every check passed
#   FAILED       a check ran and did not pass
#   NOT PROVEN   something could not be checked; the line says what is needed
#
# Nothing is committed, pushed or built. The full run changes the live deployment in two ways, both
# measured: it restarts the workers and then the controller (live patching), and it puts load on the
# workers until the autoscaler adds one. --quick leaves these two out (they are then NOT PROVEN).
#
# Everything printed is also saved in evidence/ (git ignores it). No password is ever printed.
# Exit code 0 only if every requirement is PROVEN.
#
# Environment: as for devops-demo.sh (BASE_URL, KIBANA_URL, JENKINS_URL, JENKINS_JOB, JENKINS_USER,
# JENKINS_TOKEN, SCALE_SECONDS, SCALE_CLIENTS).
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

QUICK=0
case "${1:-}" in
    "") ;;
    --quick) QUICK=1 ;;
    -h|--help) sed -n '2,24p' "$0"; exit 0 ;;
    *) echo "unknown option $1 (see --help)" >&2; exit 2 ;;
esac

source tests/k8s/lib.sh
source tests/k8s/jenkins.sh
need git curl jq kubectl perl

KIBANA_URL="${KIBANA_URL:-http://kibana.local}"
ELK_NS="${ELK_NS:-logging}"
PAGE=controller/src/main/resources/static/app.html
VAULT_FILE=ansible/group_vars/all/vault.yml
COMPONENTS="controller worker client"

# ---- The result of each requirement ------------------------------------------------------------------
NAMES=() STATES=() TODO=() IMPROVE=()
CUR=-1

requirement() { NAMES+=("$1"); STATES+=(PROVEN); CUR=$((${#NAMES[@]} - 1)); printf '\n== %s\n' "$1"; }
todo()    { TODO+=("${NAMES[$CUR]}: $1"); }
improve() { IMPROVE+=("$1"); printf '  NOTE        %s\n' "$1"; }
note()    { printf '              %s\n' "$*"; }
show()    { sed 's/^/              /'; }

failed()   { STATES[$CUR]=FAILED; todo "$1"; printf '  FAILED      %s\n' "$1"; }
unproven() {       # unproven "what" "what is needed"
    [ "${STATES[$CUR]}" = PROVEN ] && STATES[$CUR]="NOT PROVEN"
    todo "$1: $2"; printf '  NOT PROVEN  %s\n              (%s)\n' "$1" "$2"
}
prove() {          # prove "what" command... : PROVEN if the command succeeds
    local what="$1"; shift
    if "$@" > /dev/null 2>&1; then printf '  PROVEN      %s\n' "$what"; else failed "$what"; return 1; fi
}
# Runs a script of this repository, its output indented and kept in $WORK/out; returns its exit status.
run() { "$@" 2>&1 | tee "$WORK/out" | while IFS= read -r line; do printf '              | %s\n' "$line"; done; }

# ---- Small helpers -----------------------------------------------------------------------------------
now()          { perl -MTime::HiRes=time -e 'printf "%.2f", time'; }
image_of()     { kube get "$1" -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null; }
on_hub()       { curl -sf "https://hub.docker.com/v2/repositories/$1/tags/$2"; }
es()           { kubectl -n "$ELK_NS" exec elasticsearch-0 -- curl -s -H 'Content-Type: application/json' "$@"; }
vault_args()   { [ -s ansible/.vault-pass ] && echo "--vault-password-file .vault-pass"; }
stop_probes()  {
    touch "$WORK/stop"
    [ ${#PIDS[@]} -gt 0 ] && wait "${PIDS[@]}" 2>/dev/null
    PIDS=(); rm -f "$WORK/stop"
}
# Longest time without a 200, from lines "<time> <status>".
longest_gap() {
    awk '$2 != 200 {if (!down) {down = 1; since = $1}} $2 == 200 && down {down = 0; if ($1 - since > max) max = $1 - since}
         {last = $1} END {if (down && last - since > max) max = last - since; printf "%.1f", max + 0}' "$1"
}

# Called at the end and on Ctrl+C, not from an EXIT trap: main runs in a pipeline, where old versions of
# bash do not run one.
cleanup() {
    [ -d "$WORK" ] || return 0
    stop_probes
    [ -n "$PROBE_ID" ] && curl -s -o /dev/null -u "$ADMIN" -X DELETE "$API/objects/$PROBE_ID"
    rm -rf "$WORK"
}

main() {
WORK=$(mktemp -d); PIDS=(); PROBE_ID=""
trap 'echo; echo "interrupted"; cleanup; exit 130' INT TERM

say "Requirements check, $(date '+%d %b %Y %H:%M %Z')$([ $QUICK = 1 ] && echo ', quick')"
say "Object store $BASE_URL, Kibana $KIBANA_URL, Jenkins $JENKINS_URL"

# ======================================================================================================
requirement "Version control: Git and GitHub"
BRANCH=$(git rev-parse --abbrev-ref HEAD)
ORIGIN=$(git remote get-url origin 2>/dev/null | sed 's#//[^/@]*@#//#')       # never print a stored token
prove "the repository is on GitHub ($ORIGIN)" grep -q 'github\.com' <<<"$ORIGIN"
git fetch -q origin 2>/dev/null
REMOTE_SHA=$(git ls-remote origin "refs/heads/$BRANCH" 2>/dev/null | cut -f1)
if [ -n "$REMOTE_SHA" ]; then
    prove "GitHub answers: $BRANCH is at ${REMOTE_SHA:0:12}" true
    note "$(git rev-list --count "$REMOTE_SHA" 2>/dev/null) commits; the latest: $(git log -1 --format='%h %s (%an)' "$REMOTE_SHA" 2>/dev/null)"
    if [ "$BRANCH" != main ] && git rev-parse -q --verify origin/main > /dev/null; then
        behind=$(git rev-list --count "origin/main..$REMOTE_SHA" 2>/dev/null)
        [ "${behind:-0}" -gt 0 ] && improve "main, the branch GitHub shows first, lacks $behind commits of $BRANCH: merge them with a pull request"
    fi
else
    unproven "the latest commit on GitHub" "git ls-remote origin does not answer: check the network"
fi

# ======================================================================================================
requirement "CI/CD: Jenkins pipeline with the GitHub hook trigger"
prove "Jenkins answers at $JENKINS_URL" test "$(status GET "$JENKINS_URL/login")" = 200
prove "the pipeline is code (Jenkinsfile) and declares githubPush(), the GitHub hook trigger" \
    bash -c "grep -q '^pipeline {' Jenkinsfile && grep -Eq '^ *githubPush\(\)' Jenkinsfile"
TAG=$(image_of statefulset/controller | sed 's/.*://')
BUILDS="" PUSH_BUILD="" LIVE_BUILD=""
NEED_TOKEN=""
if find_job; then
    BUILDS=$(jenkins "job/$JENKINS_JOB/api/json?tree=builds[number,result,building,timestamp,duration,actions[causes[_class,shortDescription],lastBuiltRevision[SHA1],totalCount,failCount]]{0,50}" \
        | jq -c '[.builds[]? | {number, result, building, timestamp, minutes: ((.duration // 0) / 60000 | floor),
              cause: ([.actions[]?.causes[]?.shortDescription] | unique | join("; ")),
              push: any(.actions[]?.causes[]?; (._class // "") | test("GitHubPushCause")),
              timer: any(.actions[]?.causes[]?; (._class // "") | test("TimerTriggerCause")),
              sha: ([.actions[]?.lastBuiltRevision?.SHA1? // empty][0] // ""),
              tests: ([.actions[]?.totalCount? // empty][0] // 0),
              failures: ([.actions[]?.failCount? // empty][0] // 0)}]' 2>/dev/null)
fi
[ "$BUILDS" = "[]" ] && BUILDS=""
[ -z "$BUILDS" ] && NEED_TOKEN=$(jenkins_problem)
if [ -n "$BUILDS" ]; then
    note "job $JENKINS_JOB, the latest builds:"
    jq -r '.[:8][] | "#\(.number)  \(if .building then "RUNNING" else .result end)  \(.timestamp / 1000 | floor | strftime("%d %b %H:%M UTC"))  \(.minutes) min  \(.sha[:12])  \(.cause)"' <<<"$BUILDS" | show
    PUSH_BUILD=$(jq -c '[.[] | select(.push and .result == "SUCCESS")][0] // empty' <<<"$BUILDS")
    LIVE_BUILD=$(jq -c --arg tag "$TAG" '[.[] | select(.result == "SUCCESS" and $tag != "" and (.sha | startswith($tag)))]
                                         | (map(select(.push))[0] // .[0]) // empty' <<<"$BUILDS")
    if [ -n "$PUSH_BUILD" ]; then
        prove "a push to GitHub started a build that passed: #$(jq -r '"\(.number), \(.cause)"' <<<"$PUSH_BUILD")" true
    else
        failed "no passed build among the last $(jq length <<<"$BUILDS") was started by a push (check the webhook and ngrok)"
    fi
    LAST=$(jq -c '[.[] | select(.building | not)][0] // empty' <<<"$BUILDS")
    prove "the latest finished build passed (#$(jq -r '"\(.number): \(.result)"' <<<"$LAST"))" test "$(jq -r .result <<<"$LAST")" = SUCCESS
else
    unproven "builds started by a push" "Jenkins' history is not readable: $NEED_TOKEN"
fi

# ======================================================================================================
requirement "Containerization: Docker and Docker Compose"
prove "a Dockerfile builds the three images ($COMPONENTS)" \
    bash -c "for c in $COMPONENTS; do grep -Eiq \"^FROM .* AS \$c\\b\" Dockerfile || exit 1; done"
if docker compose version > /dev/null 2>&1; then
    prove "docker-compose.yml is valid" docker compose config -q
    for image in $(docker compose config --images 2>/dev/null | sort -u); do
        prove "Compose can download $image from Docker Hub" on_hub "${image%:*}" "${image##*:}"
    done
    note "(the Compose cluster is not started here: it would compete with minikube for memory)"
else
    unproven "docker-compose.yml is valid" "Docker Compose is not available to this user"
fi

# ======================================================================================================
requirement "Configuration management: Ansible playbooks"
if command -v ansible-playbook > /dev/null && [ -s ansible/.vault-pass ]; then
    for book in site.yml deploy.yml; do
        prove "ansible/$book is a valid playbook" bash -c "cd ansible && ansible-playbook $book --syntax-check $(vault_args)"
    done
else
    unproven "the playbooks are valid" "needs ansible and ansible/.vault-pass on this machine"
fi
if [ -n "$LIVE_BUILD" ]; then
    n=$(jq -r .number <<<"$LIVE_BUILD")
    RECAP=$(jenkins "job/$JENKINS_JOB/$n/consoleText" | grep -A1 'PLAY RECAP' | grep 'ok=' | tail -1 | sed 's/.*localhost/localhost/')
    prove "Jenkins build #$n deployed with Ansible: ${RECAP:-no PLAY RECAP in its log}" grep -Eq 'unreachable=0 +failed=0' <<<"$RECAP"
else
    unproven "Jenkins deploys with Ansible" "needs the log of the build that made the running version (${NEED_TOKEN:-it is not among the last 50})"
fi

# ======================================================================================================
requirement "Orchestration: Kubernetes"
kube get statefulsets,deployments,hpa 2>&1 | show
prove "the node is Ready" bash -c "kubectl get nodes --no-headers | grep -q ' Ready '"
prove "the controller and at least 4 workers are ready" bash -c \
    "[ \"\$(kubectl -n $K8S_NS get sts controller -o jsonpath='{.status.readyReplicas}')\" = 1 ] &&
     [ \"\$(kubectl -n $K8S_NS get sts worker -o jsonpath='{.status.readyReplicas}')\" -ge 4 ]"

# ======================================================================================================
requirement "Mandatory 1: a push is fetched, built, tested, published and deployed"
note "the cluster runs the images tagged ${TAG:-?}"
if [ -n "$LIVE_BUILD" ]; then
    n=$(jq -r .number <<<"$LIVE_BUILD")
    if [ "$(jq -r .push <<<"$LIVE_BUILD")" = true ]; then
        prove "the running version comes from Jenkins build #$n, started by a push" true
    else
        unproven "the running version comes from a push" "build #$n was not started by one ($(jq -r .cause <<<"$LIVE_BUILD")): push a commit"
    fi
    STAGES=$(jenkins "job/$JENKINS_JOB/$n/wfapi/describe" | jq -r '.stages[]? | "\(.status)  \(.name)  (\((.durationMillis // 0) / 1000 | floor) s)"' 2>/dev/null)
    [ -n "$STAGES" ] && show <<<"$STAGES"
    for stage in "Checkout" "Build and test" "Publish images" "Deploy to Kubernetes" "Smoke test"; do
        # A passed build ran every stage; the stage list itself needs the Pipeline Stage View plugin.
        [ -z "$STAGES" ] || prove "stage $stage passed" grep -q "^SUCCESS  $stage  " <<<"$STAGES"
    done
    prove "automated tests: $(jq -r '"\(.tests) ran, \(.failures) failed"' <<<"$LIVE_BUILD")" \
        jq -e '.tests > 0 and .failures == 0' <<<"$LIVE_BUILD"
elif [ -n "$BUILDS" ]; then
    failed "no passed Jenkins build made the running version ($TAG): it was deployed by hand, or is older than the last 50 builds"
else
    unproven "the running version was built and tested by Jenkins" "$NEED_TOKEN"
fi
REPO=$(image_of statefulset/controller | sed 's#/.*##')
for c in $COMPONENTS; do
    PUSHED=$(on_hub "$REPO/objectstore-$c" "$TAG" | jq -r '.last_updated // empty' 2>/dev/null)
    prove "Docker Hub has $REPO/objectstore-$c:$TAG (pushed ${PUSHED:-never})" test -n "$PUSHED"
done
if [ -n "$REMOTE_SHA" ] && [ -n "$TAG" ]; then
    if [ "${REMOTE_SHA:0:12}" = "$TAG" ]; then
        prove "the latest commit on GitHub is the one that runs" true
    elif [ -n "$BUILDS" ] && jq -e 'any(.building)' <<<"$BUILDS" > /dev/null; then
        unproven "the latest commit on GitHub is the one that runs" "a build is running now: run this again when it has finished"
    elif [ -z "$BUILDS" ]; then
        unproven "the latest commit on GitHub (${REMOTE_SHA:0:12}) is the one that runs" "its build is still running, failed, or did not start: look in Jenkins"
    else
        failed "the latest commit on GitHub (${REMOTE_SHA:0:12}) is not deployed: its build failed or did not start"
    fi
fi
note "the smoke test Jenkins runs after every deployment, now:"
run tests/k8s/smoke.sh
prove "the deployed application works ($(grep -E '^[0-9]+ passed' "$WORK/out" | tail -1))" grep -q ', 0 failed' "$WORK/out"

# ======================================================================================================
requirement "Mandatory 2: the change is visible when the page is refreshed"
curl -sf "$BASE_URL/app" > "$WORK/served.html"
LABEL=$(grep -o 'id="release"[^>]*>[^<]*' "$WORK/served.html" | sed 's/.*>//')
note "$BASE_URL/app shows the release label \"$LABEL\""
if git cat-file -e "$TAG:$PAGE" 2>/dev/null; then
    git show "$TAG:$PAGE" > "$WORK/committed.html"
    prove "the page users get is byte for byte the one in the deployed commit $TAG" cmp -s "$WORK/served.html" "$WORK/committed.html"
    CHANGE=$(git log -2 --format=%h "$TAG" -- "$PAGE" | paste -sd' ' -)
    NEWER=${CHANGE%% *} OLDER=${CHANGE##* }
    if [ -n "$NEWER" ] && [ "$NEWER" != "$OLDER" ]; then
        note "its last change, $(git log -1 --format='%h "%s", %ad' --date=format:'%d %b %H:%M' "$NEWER"), is live:"
        git --no-pager diff -U0 "$OLDER" "$NEWER" -- "$PAGE" | grep -E '^[-+] ' | cut -c1-150 | head -6 | show
    fi
else
    unproven "the served page is the committed one" "commit $TAG is not in this checkout: deploy a commit through Jenkins, or git pull"
fi

# ======================================================================================================
requirement "Mandatory 3 and monitoring: the logs feed ELK, and a Kibana dashboard shows them"
run tests/k8s/elk-check.sh
prove "logs travel Filebeat, Logstash, Elasticsearch, parsed into fields ($(grep -E '^[0-9]+ passed' "$WORK/out" | tail -1))" \
    grep -q ', 0 failed' "$WORK/out"
PANELS=$(curl -sf "$KIBANA_URL/api/saved_objects/dashboard/objectstore-overview" | jq -r '.attributes.panelsJSON | fromjson | length' 2>/dev/null)
prove "the Kibana dashboard has ${PANELS:-0} panels" test "${PANELS:-0}" -gt 0
EVENTS=$(es 'localhost:9200/objectstore-logs-*/_search' -d '{"size": 0, "track_total_hits": true,
    "query": {"range": {"@timestamp": {"gte": "now-24h"}}},
    "aggs": {"e": {"terms": {"field": "event", "size": 12}}}}' 2>/dev/null)
prove "the last 24 hours: $(jq -r '.hits.total.value // 0' <<<"$EVENTS" 2>/dev/null) log lines, sorted into application events" \
    jq -e '(.aggregations.e.buckets | length) > 0' <<<"$EVENTS"
jq -r '.aggregations.e.buckets[]? | "\(.key): \(.doc_count)"' <<<"$EVENTS" 2>/dev/null | show

# ======================================================================================================
requirement "Advanced: Vault (secure storage of credentials)"
prove "the secrets in Git are encrypted: $(head -1 "$VAULT_FILE" 2>/dev/null)" grep -q '^\$ANSIBLE_VAULT;1\.[12];AES256' "$VAULT_FILE"
prove "the vault password was never committed" bash -c '[ -z "$(git log --all --format=%h -- ansible/.vault-pass)" ]'
prove "the Kubernetes manifests contain no password" bash -c "! grep -rqi 'ADMIN_PASSWORD=' k8s"
if command -v ansible > /dev/null && [ -s ansible/.vault-pass ]; then
    # Compared inside Ansible: neither password is printed or on a command line.
    export DEPLOYED
    DEPLOYED=$(kube get secret objectstore-secrets -o jsonpath='{.data.ADMIN_PASSWORD}' 2>/dev/null | base64 -d 2>/dev/null)
    prove "the deployed admin password is the one in the Vault" bash -c \
        "[ -n \"\$DEPLOYED\" ] && cd ansible && ansible localhost $(vault_args) -m ansible.builtin.assert -a \"that=vault_admin_password==lookup('env','DEPLOYED')\""
    unset DEPLOYED
    [ "$(tr -d '\r\n' < ansible/.vault-pass | wc -c)" -lt 12 ] &&
        improve "the vault password is shorter than 12 characters, and anyone can download vault.yml from a public repository: ansible-vault rekey"
else
    unproven "the deployed password comes from the Vault" "needs ansible and ansible/.vault-pass on this machine"
fi
prove "the application accepts that password" curl -sf -u "$ADMIN" "$API/cluster/health"

# ======================================================================================================
requirement "Advanced: roles in Ansible (modular design)"
ROLES=$(sed -n 's/^ *- role: *//p' ansible/site.yml)
prove "site.yml is made of $(grep -c . <<<"$ROLES") roles: $(paste -sd' ' - <<<"$ROLES")" test "$(grep -c . <<<"$ROLES")" -gt 1
prove "each role has its own tasks" bash -c "for r in $(paste -sd' ' - <<<"$ROLES"); do [ -s ansible/roles/\$r/tasks/main.yml ] || exit 1; done"

# ======================================================================================================
BUSY=""      # why the live deployment must not be disturbed now
[ -n "$BUILDS" ] && jq -e 'any(.building)' <<<"$BUILDS" > /dev/null && BUSY="a Jenkins build is running: run this again when it has finished"
[ -z "$BUILDS" ] && [ "${REMOTE_SHA:0:12}" != "$TAG" ] &&
    BUSY="the latest commit is not deployed and Jenkins is not readable, so its build may be running now"
[ "$QUICK" = 1 ] && BUSY="left out by --quick"

requirement "Encouraged: live patching (an update without downtime)"
if [ -n "$BUSY" ]; then
    unproven "users are served during an update" "$BUSY"
elif ! wait_writable 120; then
    failed "the cluster does not accept writes, so the update cannot be measured"
else
    head -c 3000000 /dev/urandom > "$WORK/probe.bin"
    PROBE_ID=$(upload "$WORK/probe.bin" | jq -r '.object_id // empty')
    note "replacing every worker (a rolling update) while an object is downloaded without any retry..."
    ( while [ ! -e "$WORK/stop" ]; do
          downloads_ok "$PROBE_ID" "$WORK/probe.bin" && echo ok || echo bad
          sleep 0.5
      done > "$WORK/downloads.log" ) & PIDS+=($!)
    kube rollout restart statefulset/worker > /dev/null
    kube rollout status statefulset/worker --timeout=900s > /dev/null 2>&1; ROLLED=$?
    stop_probes
    prove "every worker was replaced, one at a time" test "$ROLLED" = 0
    TOTAL=$(grep -c . "$WORK/downloads.log") BAD=$(grep -c bad "$WORK/downloads.log")
    prove "workers: $TOTAL downloads during the update, $BAD failed" test "$TOTAL" -gt 0 -a "$BAD" = 0

    note "replacing the controller while the page is requested twice a second..."
    ( while [ ! -e "$WORK/stop" ]; do
          echo "$(now) $(status GET "$BASE_URL/app" --max-time 3)"
          sleep 0.5
      done > "$WORK/page.log" ) & PIDS+=($!)
    sleep 2
    kube rollout restart statefulset/controller > /dev/null
    kube rollout status statefulset/controller --timeout=600s > /dev/null 2>&1
    page_up() { [ "$(status GET "$BASE_URL/app" --max-time 3)" = 200 ]; }
    wait_until 120 page_up; sleep 2
    stop_probes
    GAP=$(longest_gap "$WORK/page.log")
    prove "controller: the page stayed reachable during its update (longest gap: $GAP s)" test "$GAP" = 0.0
    wait_writable 180 || failed "the cluster did not accept writes again within 3 minutes"
fi

# ======================================================================================================
requirement "Advanced: Kubernetes HPA (dynamic scaling)"
# Just after the workers were replaced, the metrics server has not measured the new pods yet.
reads_cpu() { kube get hpa worker -o jsonpath='{.status.currentMetrics[0].resource.current.averageUtilization}' | grep -q '[0-9]'; }
prove "the autoscaler reads the workers' CPU" wait_until 180 reads_cpu
# Only a scale-up because of load counts, not the first start (1 -> 4 workers).
scale_ups() {
    kube get events --field-selector reason=SuccessfulRescale -o json 2>/dev/null | jq -r '.items[]
        | select(.message | test("above target")) | "\(.lastTimestamp // .eventTime)  \(.message)"'
}
if [ -z "$(scale_ups)" ] && [ -z "$BUSY" ]; then
    run ./devops-demo.sh --no-push
fi
if [ -n "$(scale_ups)" ]; then
    prove "the autoscaler added workers because of load:" true
    scale_ups | show
    kube get pods -l app=worker 2>&1 | show
elif [ -n "$BUSY" ]; then
    unproven "the autoscaler adds a worker under load" "$BUSY"
else
    failed "the load did not make the autoscaler add a worker: more load with SCALE_CLIENTS=16 make requirements"
fi

# ======================================================================================================
say ""
say "== For the examiner to judge (no script can prove these)"
say "   Domain (5 marks), innovation (2 marks): the case is in docs/demo.md, \"Why this project\"."
if [ -n "$BUILDS" ]; then
    NIGHTLY=$(jq -r '[.[] | select(.timer and .result == "SUCCESS")][0] // empty | "#\(.number), \(.timestamp / 1000 | floor | strftime("%d %b %H:%M UTC"))"' <<<"$BUILDS")
    [ -n "$NIGHTLY" ] && say "   Faults injected into the live deployment every night: the last passed nightly build is $NIGHTLY." \
        || improve "no passed nightly build (fault injection) among the last 50: start one with MODE=full"
fi
say "   Worth a screenshot: the job's stages in Jenkins; GitHub > Settings > Webhooks > Recent Deliveries;"
say "   $KIBANA_URL/app/dashboards#/view/objectstore-overview"

say ""
say "== Result"
for i in "${!NAMES[@]}"; do printf '  %-11s %s\n' "${STATES[$i]}" "${NAMES[$i]}"; done
if [ ${#TODO[@]} -gt 0 ]; then say ""; say "To do:"; printf '  - %s\n' "${TODO[@]}"; fi
if [ ${#IMPROVE[@]} -gt 0 ]; then say ""; say "Worth improving (no requirement depends on it):"; printf '  - %s\n' "${IMPROVE[@]}"; fi
cleanup
[ ${#TODO[@]} -eq 0 ]
}

mkdir -p evidence
REPORT="evidence/requirements-$(date +%Y%m%d-%H%M%S).txt"
main 2>&1 | tee "$REPORT"
RESULT=${PIPESTATUS[0]}
echo
echo "Saved in $REPORT"
exit "$RESULT"
