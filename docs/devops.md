# DevOps: Ansible, Jenkins and the deployment tests

```text
 git push ──▶ GitHub ──webhook──▶ Jenkins (on the VM)
                                    1. checkout
                                    2. mvn verify: 313 unit + in-process system tests      (JUnit report)
                                    3. make publish: images tagged with the commit ──▶ Docker Hub
                                    4. ansible-playbook deploy.yml: rolling update on minikube
                                    5. tests/k8s/smoke.sh: every endpoint through the Ingress
                                    6. tests/k8s/resilience.sh: restart / remove / corrupt workers
                                    failure in 4-5 ──▶ kubectl rollout undo (previous images)
                                    7. e-mail with the result

 pod logs ──▶ Filebeat ──▶ Logstash (parse) ──▶ Elasticsearch ──▶ Kibana dashboard (http://kibana.local)
```

| Piece | Files |
|---|---|
| Secrets | `ansible/group_vars/all/vault.yml`: encrypted with **Ansible Vault** (AES-256); `make vault-init`, `vault-edit`, `vault-view` |
| Configuration management | `ansible/` : `site.yml` (VM setup + first deployment), `deploy.yml` (deploy a tag), roles `common`, `minikube`, `jenkins`, `objectstore`, `elk` |
| CI/CD | `Jenkinsfile` |
| Deployment tests | `tests/k8s/smoke.sh`, `tests/k8s/resilience.sh` (helpers in `tests/k8s/lib.sh`) |
| Kubernetes manifests | `k8s/` (see `k8s/README.md`) |
| One-command demo | `devops-demo.sh` (`make devops-demo`), talk track in `docs/demo.md` |
| Logging (ELK) | `k8s/logging/` (Elasticsearch, Logstash, Kibana, Filebeat, dashboard), role `elk`, `tests/k8s/elk-check.sh` |

## 1. Prepare the VM with Ansible (once)

Prerequisites already on the VM: Docker (your user in the `docker` group), minikube, kubectl, Jenkins
(from the Jenkins apt repository). Then:

```bash
sudo apt install -y ansible
cd ~/Desktop/Distributed_Cloud_Storage/Distributed-Cloud-Storage
git pull
make ansible-setup            # = cd ansible && ansible-playbook site.yml -K   (asks for your sudo password)
```

**Secrets (Ansible Vault).** The deployment's secret, the admin's password, is not in the repository in
plain text: it is in `ansible/group_vars/all/vault.yml`, encrypted with Ansible Vault (AES-256). The
`objectstore` role decrypts it and puts it into the Kubernetes Secret `objectstore-secrets` (through stdin,
so it appears in no file and no command line, and `no_log` keeps it out of the output); the controller
and the toolbox read it from there. Create it once, on the machine you commit from:

```bash
make vault-init        # asks for a vault password (saved in ansible/.vault-pass, never committed) and the
                       # admin's password (empty: one is generated); writes the encrypted vault.yml
git add ansible/group_vars/all/vault.yml && git commit -m "Secrets in Ansible Vault" && git push
make vault-view        # show the secrets          make vault-edit   change them (then deploy again)
make k8s-admin-password                            # the password the running deployment uses
```

The make targets read the vault password from `ansible/.vault-pass` if it exists, else ask for it; Jenkins
gets it as a credential (step 3 below). Copy `.vault-pass` to the VM (`scp`) to skip the question there.

What the roles do:

| Role | Does |
|---|---|
| `common` | installs JDK 21, Maven, make, curl, jq, git, acl; checks Docker, kubectl and minikube |
| `minikube` | starts minikube if it is not running (4 CPUs, 6 GB), enables `metrics-server` and `ingress`, waits for the ingress controller, points `objectstore.local` and `kibana.local` at `minikube ip` in `/etc/hosts`, installs a **boot service** (`minikube.service`) so the cluster comes back after a reboot, and a **nightly job** (03:30) removing images inside minikube that no pod uses |
| `jenkins` | adds `jenkins` to the `docker` group; creates a **service account** limited to the `objectstore` namespace (plus reading and cordoning nodes, and reading the ingress controller's pods) and gives Jenkins a kubeconfig for it, not cluster-admin; registers QEMU and creates a multi-arch `buildx` builder for the nightly run; restarts Jenkins |
| `objectstore` | puts the admin password from the Vault into the Secret `objectstore-secrets` (restarts the controller if it changed), generates `k8s/overlays/ci` with the image tag, `kubectl apply -k`, waits for the controller, 4 ready workers and the worker rollout |
| `elk` | `kubectl apply -k k8s/logging`, waits for Elasticsearch, Logstash, Kibana and Filebeat, then for the setup Job that loads the index template, the retention policy and the Kibana dashboard |

Re-run `make ansible-setup` after a VM reboot or a `minikube delete` (QEMU registration, the minikube
IP and jenkins' kubeconfig can change). It keeps the version that is running (it never undoes what Jenkins
deployed). Deploy a given tag by hand: `make ansible-deploy TAG=<commit>`.

## 2. Test the deployment by hand

```bash
make k8s-smoke           # ~30 s
make k8s-resilience      # ~5 min; cordons the node for step 2 and always uncordons it
SKIP_HARDWARE=1 make k8s-resilience    # without the "hardware down" step
```

**`smoke.sh`** (through `http://objectstore.local`, as users reach it):

| Area | Checks |
|---|---|
| Reachability | `/health`, `/app`, `/dashboard` answer 200; `/internal/**` is **not** reachable from outside (404); safe mode is over |
| Upload | 3.5 MB → 4 chunks, the last 354,272 bytes; object SHA-256; every chunk on 2 different workers; custom metadata |
| Idempotency | the same `Idempotency-Key` answers 200 with the same object |
| Download | byte-identical, `ETag` = SHA-256, the stored `Content-Type` |
| Metadata | PATCH changes, removes (`null`) and adds keys; checksum unchanged; invalid key → 400 |
| Listing | the object is listed |
| Accounts | register, sign in; another account gets 404 for the object and an empty listing; no credentials → 401; a client gets 403 on the cluster status |
| Delete | 204, then 404 |

**`resilience.sh`** (needs kubectl):

| Step | Fault | Checks |
|---|---|---|
| 1 | `kubectl delete pod <holder of chunk 0>` (quick restart) | 20 s of downloads all correct; the pod is Ready again; every chunk ends with exactly 2 good copies |
| 2 | `kubectl cordon <node>` + delete a holder ("hardware down") | downloads correct; the worker is DEAD; its chunks re-copied elsewhere (2 good copies, none on it); `uncordon`: it returns with its old disk and the surplus is trimmed back to exactly 2 |
| 3 | overwrite 4 bytes of a stored copy (`kubectl exec … dd`) | downloads stay correct; the copy is quarantined (`/data/quarantine`); the chunk is repaired to 2 good copies |

Both scripts print `PASS`/`FAIL` per check and exit non-zero if anything failed. Every run registers one
`smoke-…@example.test` account (there is no account deletion endpoint).

## 3. Jenkins (once)

**On any machine** (your laptop or a VM, amd64 or arm64), the prerequisites are: Docker, minikube,
kubectl, Jenkins, and `make ansible-setup` run once (it installs everything else and configures Jenkins).
Nothing in the Jenkinsfile names a user, a machine or a Docker Hub account.

1. **Plugins** (Manage Jenkins → Plugins): the suggested plugins (Pipeline, Git, GitHub, Credentials
   Binding, JUnit, Timestamper).
2. **Docker Hub credentials** (Manage Jenkins → Credentials → System → Global credentials → Add):
   kind *Username with password*, scope Global, **ID `dockerhub`**, username = **your** Docker Hub user,
   password = a Docker Hub **access token** (Read & Write). The images are published to that account.
   **Vault password**: Add → kind *Secret file*, **ID `ansible-vault-password`**, file = your
   `ansible/.vault-pass` (from `make vault-init`). The deploy stage gives it to Ansible as a temporary
   file (`ANSIBLE_VAULT_PASSWORD_FILE`) and nowhere else.
3. **The job** (New Item → *Pipeline*): tick **GitHub hook trigger for GITScm polling**; *Pipeline script
   from SCM* → Git → the repository URL, branch `*/v6-devops`, script path `Jenkinsfile`.
4. **The webhook**: expose Jenkins (`ngrok http 8080`), then on GitHub: Settings → Webhooks → payload URL
   `https://<ngrok host>/github-webhook/`, content type `application/json`, push events.
5. **E-mail** (optional): install the **Email Extension** plugin, then Manage Jenkins → System:
   - **Jenkins Location → System Admin e-mail address**: the sender, e.g. `Jenkins <you@gmail.com>`.
   - **Extended E-mail Notification**: SMTP server `smtp.gmail.com`, port `465`, *Use SSL*, and under
     *Advanced* add credentials (*Username with password*: the Gmail address and a Google **app
     password**, not the account password; Google Account → Security → 2-Step Verification → App
     passwords). Default content type *HTML*.
   - Test it under **E-mail Notification → Test configuration** (same SMTP settings).
   - **Global properties → Environment variables**: add `BUILD_MAIL_TO` = your address(es),
     comma-separated. Every build mails them, including those a push starts (a push always uses the
     parameters' defaults, so `NOTIFY_EMAIL` only helps for builds started by hand).
   Every build mails its result (SUCCESS, FAILURE, ABORTED, UNSTABLE, or FIXED for the first success
   after a failure) to the authors of its commits, whoever started it, `BUILD_MAIL_TO` and the addresses
   in the `NOTIFY_EMAIL` parameter; a failed build's mail has the log attached.
   Without the plugin or SMTP the build only logs "E-mail not sent".
6. **Build Now** once: Jenkins reads the triggers and parameters from the Jenkinsfile on the first run.

### What runs when

| Run | Images | Tests |
|---|---|---|
| every push (`MODE=auto`) | this machine's architecture only (fast) | 313 unit + system tests, deployment, smoke test |
| nightly, ~02:00 (`MODE=auto`) | `linux/amd64` + `linux/arm64` | the above + the resilience test |
| **Build with Parameters**, `MODE=quick` / `full` | as above | as above |

Other parameters: `DOCKERHUB_CREDENTIALS` (another credential ID), `K8S_OVERLAY` (`minikube-nodeport`
if the ingress addon is not used), `NOTIFY_EMAIL` (extra addresses for this build's result mail).

### What Jenkins does and does not do

- It **orchestrates**: every stage is a command that also runs by hand (`mvn verify`, `make publish`,
  `ansible-playbook deploy.yml`, `tests/k8s/*.sh`).
- **Preflight** checks the tools, Docker access and the cluster in seconds and says what is missing; it
  never installs or starts anything (Ansible sets the machine up; minikube starts at boot).
- **Build once, promote**: the images are tagged with the commit and that exact tag is deployed.
- **Least privilege**: the Docker Hub token exists only inside the publish stage; Kubernetes access is a
  namespace-scoped service account.
- **Verify and roll back**: a failed deployment or smoke test rolls back to the previous images.
- **Notify**: an e-mail with the result of every build (the log attached when it failed).
- **Keep the disk free**: after a successful build, older object-store images on the Jenkins machine are
  removed (they stay on Docker Hub, so a rollback still works) and the build cache is capped at 3 GB;
  inside minikube the nightly job of the `minikube` role does the same. By hand: `make clean-images`.
- **Secrets**: the vault password is a Jenkins credential, used only inside the deploy stage.

**Seeing a change live:** workers are replaced one at a time, each only after the previous one has
re-registered and resynced, so downloads never fail. The controller (one replica by design) restarts in a
few seconds plus safe mode (writes answer 503 with `Retry-After`; clients retry). Refresh
`http://objectstore.local/app` and the new version is there.

## 4. Logs: the ELK stack

Everything the controller and the workers log goes to Elasticsearch and is shown on a Kibana dashboard.
It runs in its own namespace, `logging`, next to the object store (`k8s/logging/`).

| Piece | Kind | Does |
|---|---|---|
| Filebeat | DaemonSet | tails `/var/log/containers/*_objectstore_*.log` on the node, joins stack traces into one event, adds the pod, container and node names; sends to Logstash |
| Logstash | Deployment | parses each line (`timestamp LEVEL [category] text`): level, category, the `key=value` fields (`object`, `name`, `size`, `chunks`, `ms`, `chunk`, `worker`, ...); HTTP lines become `http.method`, `http.route`, `http.status`, `duration_ms`; each line gets an `event` (`upload`, `download`, `delete`, `http_request`, `replicate`, `corruption`, `worker_state`, `sign_in`, `safe_mode`, ...) |
| Elasticsearch | StatefulSet, 5 Gi volume | one node, a daily index `objectstore-logs-YYYY.MM.DD`; an index template sets the field types and a lifecycle policy deletes indices after 7 days |
| Kibana | Deployment + Ingress | `http://kibana.local` |
| `elk-setup` | Job | loads the template, the policy, the data view and the dashboard (`k8s/logging/config/`) |

**Deploy.** `make ansible-setup` deploys it with everything else. On its own:

```bash
git pull
make elk-up          # apply k8s/logging and wait (first time: a few minutes for the images)
make elk-status      # pods, volume, ingress
make elk-check       # upload, download and delete an object; check each shows up, parsed, in Elasticsearch
```

On the machine whose browser you use, `kibana.local` must point at the minikube IP, like
`objectstore.local` (the `minikube` role does this on the VM): `echo "$(minikube ip) kibana.local" | sudo tee -a /etc/hosts`.

**Dashboard** "Object store" (`make kibana`, or `http://kibana.local/app/dashboards#/view/objectstore-overview`;
last hour, refreshed every 30 s):

| Panel | Shows |
|---|---|
| Uploads / Downloads | how many, and how many bytes |
| HTTP responses by status, Log levels | pies |
| Log lines over time, by service | controller vs workers over time |
| Cluster activity over time | uploads, downloads, deletes, replication, corruption, worker state changes over time |
| Request latency (ms) | average `duration_ms` over time |
| Endpoints: calls and latency | per route and method: requests, average and maximum latency |
| Worker state changes | which worker went STALE / DEAD / ALIVE, how often |
| Warnings and errors | the log lines themselves |
| Object activity | upload / download / delete lines with object, name and size |

To see it move: upload and download files in `http://objectstore.local/app`, or `make k8s-resilience`
(the restart, "hardware down" and corruption appear in *Cluster activity over time* and *Worker state changes*).
In *Discover* any field can be searched, e.g. `event:corruption`, `level:ERROR`, `object_id:<id>`.

**Memory.** ELK requests about 1.7 GiB (Elasticsearch 768 Mi with a 512 MB heap, Kibana 512 Mi, Logstash
384 Mi, Filebeat 64 Mi), the object store about 2.9 GiB: both fit in minikube's 6 GB.
`make elk-down` removes the stack **and the stored logs**; the object store is not touched.

## 5. The one-command demo

```bash
make devops-demo                     # asks before it commits and pushes; ARGS="--yes" does not
make devops-demo ARGS="--no-push"    # without the push: platform, autoscaling and ELK only (~5 min)
```

`devops-demo.sh` runs the whole cycle and checks every claim (PASS/FAIL, exit code):
the platform (pods, HPA, ELK, Jenkins, the encrypted secrets) → changes the release label shown at the
top of `http://objectstore.local/app`, commits and pushes it → follows the pipeline (Jenkins stages,
the images on Docker Hub, the rolling update worker by worker) while a client downloads an object every
second → the page shows the new label and no download failed → load until the HPA adds a worker →
what ELK recorded during the demo, and the Kibana dashboard for exactly that time.
With `JENKINS_USER` and `JENKINS_TOKEN` (an API token: your name → Security → API Token) it prints each
Jenkins stage as it passes; without them it follows the pipeline through Docker Hub and Kubernetes.
A push takes ~10-15 minutes end to end (313 tests, image build, rolling update). What to say at each
step: [`docs/demo.md`](demo.md).

## 6. Checking the requirements

```bash
export JENKINS_USER=<user> JENKINS_TOKEN=<API token>
make requirements                    # ARGS=--quick: without the load and the restarts
```

`requirements-check.sh` goes through the project guidelines in their order and collects the proof from
the real systems: the running images traced back to the Jenkins build and the push that made them, its
test count, the tags on Docker Hub, the served page compared with the deployed commit, the logs in
Elasticsearch, the Vault, and the autoscaler under load. Each requirement ends as PROVEN, FAILED or NOT
PROVEN (with what is missing). It commits and deploys nothing; the full run restarts the workers and the
controller to measure live patching. The report is saved in `evidence/` (not versioned, no passwords).

## Troubleshooting

| Symptom | Fix |
|---|---|
| *Preflight*: `cannot use Docker` / `permission denied … docker.sock` | the `jenkins` role adds jenkins to the `docker` group and restarts Jenkins: re-run `make ansible-setup` |
| *Preflight*: `The Kubernetes cluster is not reachable` | start it (`minikube start`, or `sudo systemctl start minikube`); if its IP changed, re-run `make ansible-setup` (new kubeconfig for jenkins) |
| `exec format error` while publishing | QEMU registration lost after a reboot: `make ansible-setup` |
| Pods `ImagePullBackOff` | the tag is not on Docker Hub: check the *Publish images* stage |
| `Internal error … validate.nginx.ingress` | the ingress controller was not ready; the playbook waits for it, re-run the build |
| The webhook does not trigger | check the delivery on GitHub (Settings → Webhooks → Recent deliveries) and that ngrok still runs (its URL changes on every start) |
| Kibana pod not ready for minutes | normal on first start (it optimises its plugins, ~2-3 min); `kubectl -n logging logs deploy/kibana` |
| Elasticsearch `Pending` or `OOMKilled` | not enough memory in minikube: `kubectl describe pod -n logging elasticsearch-0`; give minikube more memory or `make elk-down` |
| The dashboard is missing / `elk-setup` failed | `make elk-setup-logs`; then `make elk-up` runs the Job again |
| No logs in Kibana | `kubectl -n logging logs ds/filebeat` and `deploy/logstash`; widen the time range; documents tagged `unparsed` are lines that did not match the log format |
| Deploy: `vault_admin_password is missing` | `make vault-init` was not run or `vault.yml` not pushed; locally: no `ansible/.vault-pass` and the vault password not given |
| Deploy: `Attempting to decrypt but no vault secrets found` | Jenkins: the credential `ansible-vault-password` is missing; by hand: use the make targets (they pass the vault password) |
| `no space left on device`, pods `ErrImagePull` | `make clean-images`; check `df -h /` (Ubuntu gives `/` half the disk by default: `sudo vgs`, then `sudo lvextend -r -l +100%FREE /dev/ubuntu-vg/ubuntu-lv`) |
| Demo: the HPA does not scale up | the load did not reach 70% CPU: `make devops-demo ARGS="--no-push" SCALE_CLIENTS=16`, or `kubectl top pods -n objectstore`; a `Pending` extra worker means minikube is out of memory |
| Build: `LockFairnessTest` / timing assertions fail, pods in `Error` with restarts at the same moment | the VM ran out of memory (minikube 6 GB + ELK + the build). Check `free -h` and `sudo dmesg -T \| grep -i "killed process"`. Give the VM at least 10 GB (then minikube keeps 6 GB and the build gets the rest) |
