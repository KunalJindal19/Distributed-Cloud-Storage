# The object store on Kubernetes (minikube)

The same images and the same protocol as `docker-compose.yml`, deployed with kustomize.

```text
k8s/
  base/                          everything except how the controller is reached from outside
    namespace.yaml               namespace objectstore
    config.yaml                  ConfigMaps controller-config and worker-config (the compose settings)
    controller.yaml              Service controller (ClusterIP) + StatefulSet controller (1 replica, PVC)
    worker.yaml                  Service worker (headless) + StatefulSet worker (PVC per pod)
    worker-scaling.yaml          HorizontalPodAutoscaler (4..6 workers) + PodDisruptionBudget
    network-policy.yaml          workers reachable only from this namespace
    toolbox.yaml                 oscli/curl/jq, signed in as the admin
    kustomization.yaml           namespace, image tags (the Secret objectstore-secrets is not here: Vault)
  overlays/minikube/             + Ingress objectstore.local (public paths only)       <- recommended
  overlays/minikube-nodeport/    + NodePort 30900 instead of the Ingress
```

## Run it

```bash
minikube start --cpus 4 --memory 6g                    # add --cni=calico to enforce the network policies
minikube addons enable metrics-server                  # one addon per command
minikube addons enable ingress
make k8s-up                                            # = kubectl apply -k k8s/overlays/minikube, then waits
echo "$(minikube ip) objectstore.local" | sudo tee -a /etc/hosts
# open http://objectstore.local/app   (admin@gmail.com / the password from: make k8s-admin-password)
```

Without the ingress addon: `make k8s-up K8S_OVERLAY=minikube-nodeport`, then
`minikube service -n objectstore controller-public --url`.

Inside a VM, `objectstore.local` must resolve to `minikube ip` on the machine running the browser (or use
`kubectl -n objectstore port-forward svc/controller 9000:8000` and open `http://localhost:9000/app`).

| Command | What it does |
|---|---|
| `make k8s-status` | pods, volumes, autoscaler, services, ingress |
| `make k8s-oscli ARGS="list"` | the CLI inside the cluster, as the admin |
| `make k8s-logs P=worker-2` | follow a pod's log |
| `make k8s-down` | remove the deployment, **keep the volumes** (data survives the next `k8s-up`) |
| `make k8s-down-v` | remove the namespace and **all data** |

## How it maps onto the design

| Design element | Kubernetes object | Why |
|---|---|---|
| One controller (the NameNode) | StatefulSet `controller`, `replicas: 1`, PVC `data-controller-0` | It holds the block map, the single writer and the term; there must never be two. A StatefulSet never runs a second pod with the same identity, even during an update. |
| Workers reach the controller | Service `controller` (ClusterIP) | `CONTROLLER_URL=http://controller:8000`, unchanged from compose. |
| Workers, any number | StatefulSet `worker`, PVC `data-worker-N` per pod | Pod `worker-N` always gets `WORKER_ID=worker-N` and the same volume, so `/data/VERSION` keeps protecting the data. A restarted pod is the protocol's quick restart: new boot id, new fence, resync. |
| Every worker addressed individually | headless Service `worker` | Uploads, downloads and repair copies go to one specific worker, so each pod needs its own name (`worker-N.worker.objectstore.svc.cluster.local`), which a headless Service gives every pod automatically. A ClusterIP Service would send a chunk to a random worker. `publishNotReadyAddresses` keeps a pod reachable while not Ready: the protocol, not readiness, decides which workers are used. |
| Outside access to the controller only | Ingress `objectstore.local` (or NodePort 30900) | Only `/api`, `/app`, `/dashboard`, `/health` and `/` are routed; the worker protocol (`/internal/**`) is never exposed. |
| Settings | ConfigMaps | The compose values; per-pod values come from the pod's name. |
| Admin password | Secret `objectstore-secrets` (`ADMIN_PASSWORD`) | Not in the repository: Ansible creates it from the encrypted Ansible Vault `ansible/group_vars/all/vault.yml`; `make k8s-up` asks for one. Read it: `make k8s-admin-password`. |
| `stop_grace_period` | `terminationGracePeriodSeconds` 10 (workers) / 5 | Keeps the shutdown ordering the worker checks at start-up (3 s drain < 6 s < 10 s). |
| Healthchecks | startup, readiness, liveness probes | Below. |

### Probes

| Pod | startup | readiness | liveness |
|---|---|---|---|
| controller | `/health` | `/health` | `/health` |
| worker | `/health` | **`/ready`**: registered, first resync done, not fail-stopped | `/health` (503 only for a volume of another worker; never depends on the controller, so a controller outage does not restart the workers) |

### Scaling

The controller is never scaled. The workers are scaled by a HorizontalPodAutoscaler on CPU (70 % of a
250m request; hashing chunks for uploads, reads and the scanner):

- **up**: up to 6 workers, up to 4 pods at a time. A new worker registers, resyncs and takes new uploads
  and repair copies (existing chunks are not moved: there is no balancer);
- **down**: never below 4, **one worker per 5 minutes**. A removed worker goes DEAD after 12 s and its
  chunks are re-copied from their other copy; with 2 copies, a second worker must not go before that is
  done. The PodDisruptionBudget allows one voluntary eviction at a time for the same reason. The PVC is
  kept, so a worker scaled away and back returns with its data (resync, then the surplus is trimmed after
  VERIFY);
- the StatefulSet has no `replicas` field: the HPA owns it, so a later `kubectl apply` cannot reset the
  count and remove several workers at once.

### Rolling updates (no downtime for data)

`kubectl -n objectstore set image statefulset/worker worker=kunaljindal19/objectstore-worker:<tag>`
replaces one worker at a time and waits until it is Ready (registered and resynced) before the next, so
at most one worker is ever away and every chunk keeps a readable copy: downloads never fail during an
update. A controller update means a few seconds of downtime plus safe mode (writes answer `503` with
`Retry-After`; `oscli` and the web client retry), a consequence of having one controller.

### Assumptions that still hold

- One clock: single-node minikube, every pod shares the node's clock (the `too_old` check).
- One controller: guaranteed by the StatefulSet.
- Trusted internal network: the worker protocol is reachable only inside the namespace (enforced with a
  NetworkPolicy-capable CNI, e.g. `--cni=calico`).

## Demonstrations on Kubernetes

```bash
kubectl -n objectstore delete pod worker-1                     # a quick restart: back within seconds, no repair
kubectl -n objectstore exec worker-2 -- sh -c 'kill 1'         # the process stops: Kubernetes restarts it
kubectl -n objectstore scale statefulset worker --replicas=5   # (the HPA may scale it back) a worker joins
kubectl -n objectstore exec deploy/toolbox -- oscli where <object-id>
kubectl -n objectstore exec worker-0 -- sh -c 'printf XXXX | dd of=/data/chunks/<chunk-id> bs=1 seek=100 conv=notrunc'
                                                               # corrupt a copy: quarantined and repaired
kubectl -n objectstore get hpa worker -w                       # watch the autoscaler under upload load
```
