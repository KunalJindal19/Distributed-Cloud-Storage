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
```

| Piece | Files |
|---|---|
| Configuration management | `ansible/` : `site.yml` (VM setup + first deployment), `deploy.yml` (deploy a tag), roles `common`, `minikube`, `jenkins`, `objectstore` |
| CI/CD | `Jenkinsfile` |
| Deployment tests | `tests/k8s/smoke.sh`, `tests/k8s/resilience.sh` (helpers in `tests/k8s/lib.sh`) |
| Kubernetes manifests | `k8s/` (see `k8s/README.md`) |

## 1. Prepare the VM with Ansible (once)

Prerequisites already on the VM: Docker (your user in the `docker` group), minikube, kubectl, Jenkins
(from the Jenkins apt repository). Then:

```bash
sudo apt install -y ansible
cd ~/Desktop/Distributed_Cloud_Storage/Distributed-Cloud-Storage
git pull
make ansible-setup            # = cd ansible && ansible-playbook site.yml -K   (asks for your sudo password)
```

What the roles do:

| Role | Does |
|---|---|
| `common` | installs JDK 21, Maven, make, curl, jq, git, acl; checks Docker, kubectl and minikube |
| `minikube` | starts minikube if it is not running (4 CPUs, 6 GB), enables `metrics-server` and `ingress`, waits for the ingress controller, points `objectstore.local` at `minikube ip` in `/etc/hosts`, installs a **boot service** (`minikube.service`) so the cluster comes back after a reboot |
| `jenkins` | adds `jenkins` to the `docker` group; creates a **service account** limited to the `objectstore` namespace (plus reading and cordoning nodes, and reading the ingress controller's pods) and gives Jenkins a kubeconfig for it, not cluster-admin; registers QEMU and creates a multi-arch `buildx` builder for the nightly run; restarts Jenkins |
| `objectstore` | generates `k8s/overlays/ci` with the image tag, `kubectl apply -k`, waits for the controller, 4 ready workers and the worker rollout |

Re-run `make ansible-setup` after a VM reboot or a `minikube delete` (QEMU registration, the minikube
IP and jenkins' kubeconfig can change). Deploy a given tag by hand: `make ansible-deploy TAG=5.2.0`.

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

**Seeing a change live:** workers are replaced one at a time, each only after the previous one has
re-registered and resynced, so downloads never fail. The controller (one replica by design) restarts in a
few seconds plus safe mode (writes answer 503 with `Retry-After`; clients retry). Refresh
`http://objectstore.local/app` and the new version is there.

## Troubleshooting

| Symptom | Fix |
|---|---|
| *Preflight*: `cannot use Docker` / `permission denied … docker.sock` | the `jenkins` role adds jenkins to the `docker` group and restarts Jenkins: re-run `make ansible-setup` |
| *Preflight*: `The Kubernetes cluster is not reachable` | start it (`minikube start`, or `sudo systemctl start minikube`); if its IP changed, re-run `make ansible-setup` (new kubeconfig for jenkins) |
| `exec format error` while publishing | QEMU registration lost after a reboot: `make ansible-setup` |
| Pods `ImagePullBackOff` | the tag is not on Docker Hub: check the *Publish images* stage |
| `Internal error … validate.nginx.ingress` | the ingress controller was not ready; the playbook waits for it, re-run the build |
| The webhook does not trigger | check the delivery on GitHub (Settings → Webhooks → Recent deliveries) and that ngrok still runs (its URL changes on every start) |
