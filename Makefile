SHELL := /bin/bash
# The controller's port on this machine: docker-compose.yml publishes it as ${CONTROLLER_PORT:-9000}.
# Exported, so "make up" and every script below use the same port.
CONTROLLER_PORT ?= $(shell grep -m1 -oE 'CONTROLLER_PORT:-[0-9]+' docker-compose.yml | cut -d- -f2)
export CONTROLLER_PORT
BASE  ?= http://localhost:$(CONTROLLER_PORT)
# The admin account (sees every object). Compose and its targets below use admin123 unless you set
# ADMIN_PASSWORD in the environment or on the command line (make passes it on to the scripts then).
# The default is deliberately not exported: the Kubernetes scripts read the deployed password from
# the Secret objectstore-secrets (filled from the Vault), and make k8s-up asks for one.
ADMIN_EMAIL    ?= admin@gmail.com
ADMIN_PASSWORD ?= admin123
export ADMIN_EMAIL
ADMIN_CURL := curl -fsS -u "$(ADMIN_EMAIL):$(ADMIN_PASSWORD)"

# Published images: $(REPO)/objectstore-{controller,worker,client}:$(VERSION). The defaults come from
# docker-compose.yml, so the version lives in one place. Bump it there before every "make publish".
REPO      ?= $(shell grep -m1 -oE 'OBJECTSTORE_REPO:-[^}]+' docker-compose.yml | cut -d- -f2-)
VERSION   ?= $(shell grep -m1 -oE 'OBJECTSTORE_VERSION:-[^}]+' docker-compose.yml | cut -d- -f2-)
PLATFORMS ?= linux/amd64,linux/arm64
# Build from this checkout (docker-compose.build.yml) instead of downloading the published images.
COMPOSE_BUILD := docker compose -f docker-compose.yml -f docker-compose.build.yml

.DEFAULT_GOAL := help
.PHONY: elk-up elk-status elk-check elk-setup-logs elk-down kibana k8s-admin-password vault-init vault-edit vault-view clean-images devops-demo requirements
.PHONY: help pull publish build up down down-v restart ps logs status fsck app dashboard stop start pause unpause where corrupt corrupt-meta rmchunk rmmeta quarantine test test-scale scenarios chaos demo showcase showcase-up showcase-logs \
        k8s-up k8s-status k8s-down k8s-down-v k8s-oscli k8s-logs k8s-smoke k8s-resilience \
        ansible-setup ansible-deploy

help:            ## show this help
	@grep -E '^[a-z0-9-]+: .*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  make %-14s %s\n", $$1, $$2}'

pull:            ## download the published images (what "docker compose up" does on any machine)
	docker compose pull

publish:         ## build for amd64 + arm64 and push to Docker Hub (needs "docker login"; bump the version first)
	@if docker manifest inspect $(REPO)/objectstore-controller:$(VERSION) > /dev/null 2>&1; then \
		echo "$(REPO)/objectstore-*:$(VERSION) is already published; bump OBJECTSTORE_VERSION in docker-compose.yml first"; exit 1; fi
	@for target in controller worker client; do \
		echo "### $(REPO)/objectstore-$$target:$(VERSION) for $(PLATFORMS)"; \
		docker buildx build --platform $(PLATFORMS) --target $$target \
			-t $(REPO)/objectstore-$$target:$(VERSION) --push . || exit 1; \
	done

build:           ## build the three images from this checkout (controller, worker, client)
	$(COMPOSE_BUILD) build

up:              ## build from this checkout and start everything; returns when all containers are healthy
	$(COMPOSE_BUILD) up --build -d --wait
	@docker compose ps
	@echo
	@echo "API:        $(BASE)/api/v1/objects"
	@echo "Web client: $(BASE)/app"
	@echo "Dashboard:  $(BASE)/dashboard"

down:            ## stop and remove the containers (volumes, i.e. all data, are kept)
	docker compose down

down-v:          ## stop and wipe everything, including all stored data
	docker compose down -v

# ---- Kubernetes (minikube) ---------------------------------------------------------------------
K8S_OVERLAY ?= minikube
K8S_NS      := objectstore
KUBECTL     ?= kubectl

k8s-up:          ## deploy to Kubernetes, wait until ready (K8S_OVERLAY=minikube or minikube-nodeport)
	@# A just-enabled ingress addon rejects Ingress objects until its admission webhook is up.
	@if [ "$(K8S_OVERLAY)" = minikube ]; then \
		echo "waiting for the ingress controller..."; \
		$(KUBECTL) -n ingress-nginx wait --for=condition=ready pod \
			-l app.kubernetes.io/component=controller --timeout=180s || exit 1; fi
	@# The admin's password is not in the manifests (Ansible puts it there from the Vault): ask once.
	@$(KUBECTL) create namespace $(K8S_NS) --dry-run=client -o yaml | $(KUBECTL) apply -f - > /dev/null
	@if ! $(KUBECTL) -n $(K8S_NS) get secret objectstore-secrets > /dev/null 2>&1; then \
		pw="$${ADMIN_PASSWORD:-}"; \
		if [ -z "$$pw" ]; then read -rsp "Choose the admin's password (admin@gmail.com): " pw; echo; fi; \
		[ -n "$$pw" ] || { echo "no password given"; exit 1; }; \
		printf '%s' "$$pw" | $(KUBECTL) -n $(K8S_NS) create secret generic objectstore-secrets \
			--from-file=ADMIN_PASSWORD=/dev/stdin --dry-run=client -o yaml \
			| $(KUBECTL) label --local -f - app.kubernetes.io/part-of=objectstore -o yaml \
			| $(KUBECTL) apply -f -; fi
	$(KUBECTL) apply -k k8s/overlays/$(K8S_OVERLAY)
	$(KUBECTL) -n $(K8S_NS) rollout status statefulset/controller --timeout=300s
	@until [ "$$($(KUBECTL) -n $(K8S_NS) get statefulset worker -o jsonpath='{.status.readyReplicas}')" -ge 4 ] 2>/dev/null; do \
		echo "waiting for 4 ready workers..."; sleep 5; done
	$(KUBECTL) -n $(K8S_NS) rollout status statefulset/worker --timeout=300s
	@$(MAKE) --no-print-directory k8s-status

k8s-admin-password: ## print the deployed admin password (from the Secret the Vault filled)
	@$(KUBECTL) -n $(K8S_NS) get secret objectstore-secrets -o jsonpath='{.data.ADMIN_PASSWORD}' | base64 -d; echo

k8s-status:      ## pods, volumes, autoscaler, services and ingress
	$(KUBECTL) -n $(K8S_NS) get pods,pvc,hpa,svc,ingress -o wide

k8s-down:        ## remove the deployment but keep every volume (the data survives the next k8s-up)
	$(KUBECTL) -n $(K8S_NS) delete statefulset,deployment,service,ingress,hpa,pdb,networkpolicy,configmap,secret \
		-l app.kubernetes.io/part-of=objectstore --ignore-not-found

k8s-down-v:      ## remove everything, including all stored data (the whole namespace)
	$(KUBECTL) delete namespace $(K8S_NS) --ignore-not-found

k8s-oscli:       ## run the CLI inside the cluster as the admin: make k8s-oscli ARGS="list"
	$(KUBECTL) -n $(K8S_NS) exec deploy/toolbox -- oscli $(ARGS)

k8s-logs:        ## follow a pod's log: make k8s-logs P=worker-0 (default controller-0)
	$(KUBECTL) -n $(K8S_NS) logs -f $(or $(P),controller-0)

k8s-smoke:       ## test the deployment through the Ingress: every endpoint, accounts, errors
	tests/k8s/smoke.sh

k8s-resilience:  ## restart, remove ("hardware down") and corrupt workers in the live deployment
	tests/k8s/resilience.sh

# ---- Logging: the ELK stack (k8s/logging) -----------------------------------------------------------
ELK_NS     := logging
KIBANA_URL := http://kibana.local/app/dashboards\#/view/objectstore-overview

elk-up:          ## deploy Elasticsearch, Logstash, Kibana, Filebeat and the dashboard (http://kibana.local)
	@# A Job cannot be changed: the finished setup Job goes, so it runs again with the current files.
	$(KUBECTL) -n $(ELK_NS) delete job elk-setup --ignore-not-found
	$(KUBECTL) -n ingress-nginx wait --for=condition=ready pod -l app.kubernetes.io/component=controller --timeout=180s
	$(KUBECTL) apply -k k8s/logging
	@for r in statefulset/elasticsearch deployment/logstash deployment/kibana daemonset/filebeat; do \
		$(KUBECTL) -n $(ELK_NS) rollout status $$r --timeout=1200s || exit 1; done
	$(KUBECTL) -n $(ELK_NS) wait --for=condition=complete job/elk-setup --timeout=900s
	@echo "Kibana: $(KIBANA_URL)"

elk-status:      ## the ELK pods, volume and Kibana's address
	$(KUBECTL) -n $(ELK_NS) get pods,pvc,svc,ingress -o wide

elk-check:       ## end to end: object store actions appear, parsed, in Elasticsearch; the dashboard exists
	tests/k8s/elk-check.sh

elk-setup-logs:  ## what the setup Job did (index template, retention, dashboard import)
	$(KUBECTL) -n $(ELK_NS) logs job/elk-setup

elk-down:        ## remove the ELK stack and the stored logs (the object store is not touched)
	$(KUBECTL) delete -k k8s/logging --ignore-not-found

kibana:          ## open the Kibana dashboard in a browser
	@( open "$(KIBANA_URL)" || xdg-open "$(KIBANA_URL)" ) 2>/dev/null || echo "open $(KIBANA_URL)"

# ---- Ansible ---------------------------------------------------------------------------------------
# The secrets (ansible/group_vars/all/vault.yml) are encrypted with Ansible Vault. Its password is read
# from ansible/.vault-pass (git ignores it) when that exists, else asked for.
VAULT_ARGS = $(if $(wildcard ansible/.vault-pass),--vault-password-file .vault-pass,--ask-vault-pass)

ansible-setup:   ## prepare the VM (packages, minikube, Jenkins) and deploy; asks for your sudo password
	cd ansible && ansible-playbook site.yml -K $(VAULT_ARGS)

ansible-deploy:  ## deploy an image tag: make ansible-deploy TAG=<commit>  (no TAG: the running version again)
	cd ansible && ansible-playbook deploy.yml $(VAULT_ARGS) $(if $(TAG),-e image_tag=$(TAG))

vault-init:      ## create the encrypted secrets (Ansible Vault): asks for a vault password and the admin's
	ansible/vault-init.sh

vault-edit:      ## change a secret (opens the decrypted file in your editor, encrypts it again)
	cd ansible && ansible-vault edit $(VAULT_ARGS) group_vars/all/vault.yml

vault-view:      ## show the secrets
	cd ansible && ansible-vault view $(VAULT_ARGS) group_vars/all/vault.yml

# ---- Disk: every deployment adds images --------------------------------------------------------------
clean-images:    ## free disk: unused images (host and inside minikube) and the image build cache
	-minikube ssh -- docker image prune -a -f
	docker image prune -a -f
	-docker buildx prune -a -f
	docker builder prune -a -f
	@df -h /

# ---- The DevOps demonstration --------------------------------------------------------------------------
devops-demo:     ## one command: push a visible change, follow Jenkins to the live update, then HPA and ELK
	./devops-demo.sh $(ARGS)

requirements:    ## is every requirement of the guidelines met? Collects the proof (ARGS=--quick: no load, no restarts)
	./requirements-check.sh $(ARGS)

restart:         ## restart the controller only (workers keep running)
	docker compose restart controller

ps:              ## container status
	docker compose ps

logs:            ## follow the logs of all containers
	docker compose logs -f --tail=100

status:          ## cluster status as JSON (as the admin)
	@$(ADMIN_CURL) $(BASE)/api/v1/cluster/status | ( jq . 2>/dev/null || cat )

fsck:            ## end-to-end consistency check (disks vs. the controller's block map)
	@$(ADMIN_CURL) $(BASE)/api/v1/fsck | ( jq . 2>/dev/null || cat )

app:             ## open the web client in a browser
	@( open $(BASE)/app || xdg-open $(BASE)/app ) 2>/dev/null || echo "open $(BASE)/app"

dashboard:       ## open the dashboard in a browser
	@( open $(BASE)/dashboard || xdg-open $(BASE)/dashboard ) 2>/dev/null || echo "open $(BASE)/dashboard"

stop:            ## simulate a worker failure:   make stop W=worker2
	docker stop $(W)

start:           ## bring the worker back:       make start W=worker2
	docker start $(W)

pause:           ## freeze a container (STALE):   make pause W=worker2
	docker pause $(W)

unpause:         ## unfreeze it:                  make unpause W=worker2
	docker unpause $(W)

# Fault injection on one stored copy. Find chunk ids and their holders with "make where O=<object_id>".
# Touch one copy of a chunk at a time: the system repairs it from the other one. If both copies are
# gone or corrupt, that chunk (and its object) is lost.
need_wc = @if [ -z "$(W)" ] || [ -z "$(C)" ]; then echo "usage: make $@ W=<worker> C=<chunk_id>   (find them with: make where O=<object_id>)"; exit 2; fi

where:           ## chunks of an object and their holders (as the admin): make where O=<object_id>
	@if [ -z "$(O)" ]; then echo "usage: make where O=<object_id>   (object ids: ./oscli list)"; exit 2; fi
	OSCLI_EMAIL="$(ADMIN_EMAIL)" OSCLI_PASSWORD="$(ADMIN_PASSWORD)" ./oscli where $(O)

corrupt:         ## damage a stored chunk:       make corrupt W=worker3 C=<chunk_id>
	$(need_wc)
	@# Overwrites 4 bytes in the middle of the data file; its size and its .meta sidecar do not change.
	docker exec $(W) sh -c 'printf "XXXX" | dd of=/data/chunks/$(C) bs=1 seek=100 conv=notrunc status=none && echo "corrupted $(C) on $(W)"'

corrupt-meta:    ## damage a chunk's checksum file: make corrupt-meta W=worker3 C=<chunk_id>
	$(need_wc)
	@# Writes a wrong checksum (with the right size) into the .meta sidecar; the data file is untouched.
	docker exec $(W) sh -c 'test -f /data/chunks/$(C) && printf "%064d %s\n" 0 $$(stat -c %s /data/chunks/$(C)) > /data/chunks/$(C).meta && echo "corrupted the .meta of $(C) on $(W)"'

rmchunk:         ## lose a stored copy:          make rmchunk W=worker2 C=<chunk_id>
	$(need_wc)
	@# Deletes the data file and its .meta sidecar, as a lost disk would; the scanner reports it missing.
	docker exec $(W) sh -c 'rm /data/chunks/$(C) /data/chunks/$(C).meta && echo "deleted $(C) (data and .meta) on $(W)"'

rmmeta:          ## lose only a checksum file:   make rmmeta W=worker2 C=<chunk_id>
	$(need_wc)
	@# The copy can no longer be verified, so the scanner quarantines it.
	docker exec $(W) sh -c 'rm /data/chunks/$(C).meta && echo "deleted the .meta of $(C) on $(W)"'

quarantine:      ## list a worker's quarantined copies: make quarantine W=worker2
	@if [ -z "$(W)" ]; then echo "usage: make quarantine W=<worker>"; exit 2; fi
	@docker exec $(W) sh -c 'ls -l /data/quarantine | tail -n +2; echo "$$(ls /data/quarantine | wc -l) quarantined file(s) on $(W)"'

test:            ## unit tests + in-process system tests (JDK 21+ and Maven, or Docker)
	@if command -v mvn > /dev/null 2>&1; then \
		mvn -B -ntp verify; \
	else \
		docker run --rm -v "$(CURDIR)":/workspace -v objectstore_m2:/root/.m2 -w /workspace \
			maven:3.9-eclipse-temurin-21 mvn -B -ntp verify; \
	fi

test-scale:      ## the scale test: 500,000 chunks, 8 workers, no HTTP (a few minutes)
	mvn -B -ntp -Pscale test -pl controller -am

scenarios:       ## the acceptance-criteria scripts against Docker (about 15 min; wipes data)
	@for script in tests/scenarios/block*.sh; do echo "### $$script"; BASE_URL=$(BASE) $$script || exit 1; done

chaos:           ## chaos test: faults on, disruptions, then convergence checks (CHAOS_MINUTES=5)
	BASE_URL=$(BASE) python3 tests/chaos.py

demo:            ## run the seven demonstrations against the running stack
	BASE_URL=$(BASE) ./demo.sh

showcase:        ## guided tour: inner state, worker2 stopped and started again (--no-pause: ARGS=--no-pause)
	BASE_URL=$(BASE) ./showcase.sh $(ARGS)

showcase-up:     ## start the stack printing its inner state (every message, state every 10 s)
	docker compose -f docker-compose.yml -f docker-compose.build.yml -f docker-compose.showcase.yml up --build -d --wait

showcase-logs:   ## follow the controller and the four workers, with the showcase output
	docker compose -f docker-compose.yml -f docker-compose.showcase.yml logs -f --tail 40 controller worker1 worker2 worker3 worker4
