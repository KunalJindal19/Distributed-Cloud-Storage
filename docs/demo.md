# The DevOps demo

One command runs and checks the whole cycle: `make devops-demo` (on the VM, ~15-20 minutes).
This page is the talk track: what is on the screen at each step, what to say, and which part of the
evaluation it shows.

## Before the demo (once, ~10 minutes ahead)

```bash
cd ~/Desktop/Distributed_Cloud_Storage/Distributed-Cloud-Storage
git pull
df -h /                       # at least ~5 GB free; else: make clean-images
make k8s-status elk-status    # every pod Running
make elk-check                # 19 PASS: logs flow into Elasticsearch, dashboard present
export JENKINS_USER=<your Jenkins user> JENKINS_TOKEN=<API token>   # Jenkins stages in the terminal
```

Open in the browser, side by side: Jenkins (`http://localhost:8080`, the job's page), the app
(`http://objectstore.local/app`), Kibana (`make kibana`), and GitHub (the repository). Check that ngrok
still runs (its URL is in the GitHub webhook).

### Pushing from the VM (once)

The demo commits and pushes on the VM, so git there needs your name and a GitHub token. It checks
both before changing anything.

```bash
git config --global user.name "<your name>"          # the same as on your laptop: git config user.name
git config --global user.email "<your e-mail>"       # ... and git config user.email
git config --global credential.helper 'cache --timeout=604800'   # the token stays in memory, 7 days
git push                                             # once: user name, then the token as the password
```

The token: GitHub → Settings → Developer settings → Personal access tokens → Fine-grained tokens,
only this repository, permission *Contents: Read and write*. After a reboot of the VM, run `git push`
once more (the cache is in memory only).

## The run

```bash
make devops-demo              # it asks before committing and pushing; answer y
```

| Step | On the screen | What to say | Evaluation |
|---|---|---|---|
| 1. Platform | nodes, StatefulSets, HPA; PASS for pods, HPA, ELK, Jenkins; the first line of `vault.yml`: `$ANSIBLE_VAULT;1.1;AES256` | One controller and 4 workers on Kubernetes, set up by Ansible roles. The only secret is encrypted in git with Ansible Vault; Ansible puts it into a Kubernetes Secret at deploy time, Jenkins holds the vault password as a credential. | Kubernetes, Ansible roles, Vault |
| 2. Before | the running image tag and the release label of `/app` | Show the label at the top of the app in the browser. | |
| 3. Change | the one-line diff of `app.html`, commit, push | A developer's change: committed and pushed, nothing else by hand. | Git / GitHub |
| 4. Live traffic | an object uploaded; one download per second starts | A client keeps downloading during the whole update, comparing every byte. | Live patching |
| 5. Pipeline | Jenkins build #N started (webhook), each stage as it passes; images on Docker Hub; "Ansible applied the new images"; workers updated 1/4 … 4/4 | Switch to Jenkins: checkout, preflight, build + 313 tests (JUnit report), images tagged with the commit pushed to Docker Hub, Ansible deploys them, smoke test through the Ingress; a failure would roll back automatically and e-mail. Workers are replaced one at a time, each only after the previous one has re-registered and resynced. | Jenkins + webhook, tests, Docker Hub, deployment |
| 6. Live | the new label; "N downloads, 0 failed, the slowest Xs" | Refresh the browser: the new label. No download failed: the update had no downtime. The slowest one waited out the controller's restart (one replica by design) and retried like any client. | Changes visible on refresh, zero downtime |
| 7. Autoscaling | CPU % rising, "4 -> 5 workers", the new worker pod | Load on the workers: the HPA adds a worker above 70% CPU. It removes it again only after 5 quiet minutes, one at a time, because a removed worker's chunks must be re-replicated first. | HPA |
| 8. ELK | log lines since the demo started by event kind (upload, download, delete, worker_state, http_request …), HTTP statuses, levels; the Kibana link | Switch to Kibana (the link shows exactly the demo's time): uploads and downloads, request latency per endpoint, the workers leaving and re-registering during the rolling update, warnings and errors. | ELK, dashboard with insights |

The end: `N passed, 0 failed`.

Without the push (a dry run, or if the network is down): `make devops-demo ARGS="--no-push"` runs steps
1, 7 and 8 in ~5 minutes. To show self-healing as well: `make k8s-resilience` (a worker restarted,
"hardware down" and a corrupted chunk repaired), then the *Cluster activity* and *Worker state changes*
panels in Kibana.

## If something goes wrong

| Problem | Do |
|---|---|
| No Jenkins build starts | GitHub → Settings → Webhooks → Recent deliveries; ngrok running? *Build Now* works as a fallback, and the demo follows that build as well |
| A stage fails | the build e-mails the log and rolls the deployment back; the demo prints FAIL for that step and lists it in the summary |
| HPA stays at 4 | more load: `SCALE_CLIENTS=16 make devops-demo ARGS="--no-push"`; a `Pending` worker: minikube is out of memory (stop ELK's Kibana for a moment, or skip with `--no-scale`) |
| Kibana is empty | widen the time range; `make elk-check` |
| FAIL "the admin password works" | `ADMIN_PASSWORD` set in the shell? `unset ADMIN_PASSWORD`; the scripts read the deployed one from the Secret (`make k8s-admin-password`) |
| "git does not know who commits" / "git push does not work here" | [Pushing from the VM](#pushing-from-the-vm-once) |

## Why this project: domain and innovation

**Domain (Big Data / cloud infrastructure).** The application is not a web app with a database: it is a
distributed object store in the style of HDFS (a controller that keeps the namespace, workers that
store 1 MiB chunks, every chunk on 2 workers). Its operational problems are those of real storage
systems, and the DevOps work is built around them:

- **Stateful rolling updates.** Workers are StatefulSet pods with their own volumes; one is replaced
  only after the previous one has re-registered and resynced its chunk list (readiness probe), so a
  deployment never takes both copies of a chunk away. The demo measures this: downloads during the
  update, byte-compared.
- **Scaling with data safety.** The HPA scales up fast but down one worker per 5 minutes, with a
  disruption budget, because scaling down is data loss unless the chunks are re-replicated first.
- **Self-healing tested in production.** The nightly pipeline injects faults into the live deployment
  (a restarted worker, a node cordoned, a chunk corrupted on disk) and checks the cluster repairs
  itself back to exactly 2 good copies.

**Innovation.**

- The pipeline verifies, not only deploys: a smoke test through the Ingress after every deployment and an
  automatic rollback of only what this build changed; the nightly run adds the fault-injection test.
- Least privilege: Jenkins deploys with a namespace-scoped service account, the Docker Hub token exists
  only inside the publish stage, the vault password only inside the deploy stage.
- The logs are turned into events: Logstash classifies each line (upload, download, replication,
  corruption, a worker going DEAD and coming back), so the dashboard shows what the storage system
  did, not only how many lines it wrote.
- Everything is reproducible and checked by scripts with PASS/FAIL: `smoke.sh`, `resilience.sh`,
  `elk-check.sh`, and this demo.
