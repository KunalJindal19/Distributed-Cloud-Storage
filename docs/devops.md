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
| `minikube` | starts minikube if it is not running (4 CPUs, 6 GB), enables `metrics-server` and `ingress`, waits for the ingress controller, points `objectstore.local` at `minikube ip` in `/etc/hosts` |
| `jenkins` | adds `jenkins` to the `docker` group, gives it a self-contained kubeconfig for minikube, registers QEMU (amd64 images on the arm64 VM), creates its multi-arch `buildx` builder, restarts Jenkins |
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

1. **Plugins** (Manage Jenkins → Plugins): the suggested plugins, which include Pipeline, Git, GitHub,
   Credentials Binding, JUnit and Timestamper.
2. **Docker Hub credentials** (Manage Jenkins → Credentials → System → Global → Add):
   kind *Username with password*, ID **`dockerhub`**, username `kunaljindal19`, password = a Docker Hub
   **access token** (Account settings → Personal access tokens, read & write).
3. **The job** (New Item → *Pipeline*, name `objectstore`):
   - *Build Triggers*: tick **GitHub hook trigger for GITScm polling**;
   - *Pipeline*: *Pipeline script from SCM* → Git → `https://github.com/KunalJindal19/Distributed-Cloud-Storage.git`,
     branch `*/v6-devops`, script path `Jenkinsfile` (add GitHub credentials if the repository is private).
4. **The webhook.** GitHub must reach Jenkins, and the VM is not on the internet, so expose port 8080
   with a tunnel, e.g. `ngrok http 8080`, then on GitHub: repository → Settings → Webhooks → Add webhook:
   payload URL `https://<the ngrok host>/github-webhook/` (with the trailing slash), content type
   `application/json`, event *Just the push event*. GitHub shows a green tick once a delivery succeeds.
5. Run the job once by hand (**Build with Parameters**): Jenkins learns the trigger from the first run.

From then on every `git push` to `v6-devops` runs the pipeline. Parameters: `RUN_RESILIENCE` (default
on) and `PLATFORMS` (`linux/arm64` alone builds about twice as fast; the default publishes both
architectures).

**Seeing a change live:** a deployment is a rolling update. Workers are replaced one at a time, each
only after the previous one has re-registered and resynced, so downloads never fail. The controller (one
replica by design) restarts in a few seconds plus safe mode (writes answer 503 with `Retry-After`;
`oscli` and the web client retry). Refresh `http://objectstore.local/app` and the new version is there.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `permission denied … docker.sock` in Jenkins | the `jenkins` role adds jenkins to the `docker` group and restarts Jenkins: re-run `make ansible-setup` |
| `kubectl`: `Unable to connect to the server` in Jenkins | minikube stopped or its IP changed: `minikube start`, then `make ansible-setup` |
| `exec format error` while publishing | QEMU registration lost after a reboot: `make ansible-setup` |
| Pods `ImagePullBackOff` | the tag is not on Docker Hub: check the *Publish images* stage |
| `Internal error … validate.nginx.ingress` | the ingress controller was not ready; the playbook waits for it, re-run the build |
| The webhook does not trigger | check the delivery on GitHub (Settings → Webhooks → Recent deliveries) and that ngrok still runs (its URL changes on every start) |
