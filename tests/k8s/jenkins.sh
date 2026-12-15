# Reading Jenkins through its JSON API (sourced, not run): used by devops-demo.sh and
# requirements-check.sh. Only GET requests: nothing is started or changed.
#
#   JENKINS_URL     default http://localhost:8080
#   JENKINS_USER    + JENKINS_TOKEN: an API token (Jenkins > your name > Security > API Token);
#                   needed unless anonymous users may read jobs
#   JENKINS_JOB     default: the pipeline job that builds this repository

JENKINS_URL="${JENKINS_URL:-http://localhost:8080}"
JENKINS_JOB="${JENKINS_JOB:-}"
JAUTH=()
[ -n "${JENKINS_USER:-}" ] && JAUTH=(-u "$JENKINS_USER:${JENKINS_TOKEN:-}")

# jenkins PATH : the answer, or failure. -g: the [ ] { } of "tree=" are part of the URL, not curl ranges.
jenkins() { curl -gsf ${JAUTH[@]+"${JAUTH[@]}"} "$JENKINS_URL/$1"; }

# Why Jenkins' history cannot be read, and what to do about it.
jenkins_problem() {
    local code
    code=$(curl -gs -o /dev/null -w '%{http_code}' ${JAUTH[@]+"${JAUTH[@]}"} "$JENKINS_URL/api/json")
    if [ "$code" = 000 ]; then echo "Jenkins does not answer at $JENKINS_URL"
    elif [ "$code" = 200 ]; then echo "several pipeline jobs, or none, build this repository: export JENKINS_JOB=<job name>"
    elif [ -z "${JENKINS_USER:-}" ] || [ -z "${JENKINS_TOKEN:-}" ]; then
        echo "JENKINS_USER and JENKINS_TOKEN are not set in this terminal: export both (token: Jenkins > your name > Security > API Token)"
    else echo "Jenkins refused JENKINS_USER and JENKINS_TOKEN (HTTP $code): use your login name and an API token"; fi
}

# Sets JENKINS_JOB: the only pipeline job, or the only one whose last build used this repository.
find_job() {
    [ -n "$JENKINS_JOB" ] && return 0
    local json repo jobs
    json=$(jenkins 'api/json?tree=jobs[name,_class,lastBuild[actions[remoteUrls]]]') || return 1
    jobs=$(jq -r '.jobs[]? | select(._class | test("WorkflowJob")) | .name' <<<"$json")
    if [ "$(grep -c . <<<"$jobs")" -gt 1 ]; then
        repo=$(git remote get-url origin 2>/dev/null | sed -e 's#\.git$##' -e 's#.*[:/]\([^/]*/[^/]*\)$#\1#')
        jobs=$(jq -r --arg repo "$repo" '.jobs[]? | select(._class | test("WorkflowJob"))
            | select(any(.lastBuild.actions[]?.remoteUrls[]?; ascii_downcase | contains($repo | ascii_downcase)))
            | .name' <<<"$json")
    fi
    [ "$(grep -c . <<<"$jobs")" -eq 1 ] && JENKINS_JOB="$jobs"
}
