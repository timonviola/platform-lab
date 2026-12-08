CLUSTER := paper-company
KUBECTL := kubectl --context kind-$(CLUSTER)

.PHONY: cluster-up cluster-down bootstrap build-images load-images deploy undeploy \
        spark-simple spark-heavy demo agent observe test test-chaos status logs

cluster-up:
	kind create cluster --name $(CLUSTER) --config kind-cluster.yaml

cluster-down:
	kind delete cluster --name $(CLUSTER)

# Cluster-level third-party dependencies (spark-operator, redpanda via Helm charts).
# namespaces.yaml is applied here (not kustomize-able: raw manifest, no
# kustomization.yaml) since redpanda's Helm release needs the `streaming`
# namespace to already exist.
bootstrap:
	$(KUBECTL) apply -f k8s/base/namespaces/namespaces.yaml
	helm repo add spark-operator https://kubeflow.github.io/spark-operator --force-update
	helm repo add redpanda https://charts.redpanda.com --force-update
	helm repo update
	helm upgrade --install spark-operator spark-operator/spark-operator \
		--namespace spark-operator --create-namespace --set webhook.enable=true
	helm upgrade --install redpanda redpanda/redpanda \
		--namespace streaming --create-namespace -f k8s/base/event-backbone/redpanda-values.yaml

# NOTE: image tags below (erp-core:dev, event-backbone:local, mcp-gateway:local,
# lakehouse-catalog-init:local) must match the literal `image:` refs baked into
# each component's k8s manifests (no kustomize image remap exists for these).
build-images:
	docker build -t erp-core:dev ./erp-core
	docker build -t event-backbone:local ./event-backbone
	docker build -t mcp-gateway:local ./mcp-gateway
	docker build -t lakehouse-catalog-init:local ./lakehouse-catalog
	@echo "Spark jars are built via ./lakehouse-spark/build.sh (sbt), then baked into paper-company/spark-jobs:dev"
	./lakehouse-spark/build.sh

load-images:
	kind load docker-image erp-core:dev --name $(CLUSTER)
	kind load docker-image event-backbone:local --name $(CLUSTER)
	kind load docker-image mcp-gateway:local --name $(CLUSTER)
	kind load docker-image lakehouse-catalog-init:local --name $(CLUSTER)
	kind load docker-image paper-company/spark-jobs:dev --name $(CLUSTER)

# Namespaces first, then observability so every service has an OTLP endpoint
# from its first span, then each base in dependency order: erp-core and
# lakehouse-catalog are independent, event-backbone/mcp-gateway depend on
# erp-core's Postgres and API, and the Spark jobs need the catalog up.
deploy:
	$(KUBECTL) apply -f k8s/base/namespaces/namespaces.yaml
	$(KUBECTL) apply -k k8s/base/observability
	$(KUBECTL) apply -k k8s/base/erp-core
	$(KUBECTL) apply -k k8s/base/lakehouse-catalog
	$(KUBECTL) apply -k k8s/base/event-backbone
	$(KUBECTL) apply -k k8s/base/mcp-gateway
	$(KUBECTL) apply -k k8s/base/lakehouse-spark

undeploy:
	$(KUBECTL) delete -k k8s/base/lakehouse-spark --ignore-not-found
	$(KUBECTL) delete -k k8s/base/mcp-gateway --ignore-not-found
	$(KUBECTL) delete -k k8s/base/event-backbone --ignore-not-found
	$(KUBECTL) delete -k k8s/base/lakehouse-catalog --ignore-not-found
	$(KUBECTL) delete -k k8s/base/erp-core --ignore-not-found
	$(KUBECTL) delete -k k8s/base/observability --ignore-not-found
	$(KUBECTL) delete -f k8s/base/namespaces/namespaces.yaml --ignore-not-found

spark-simple:
	$(KUBECTL) apply -f k8s/base/lakehouse-spark/bronze-ingest-sparkapplication.yaml

spark-heavy:
	$(KUBECTL) apply -f k8s/base/lakehouse-spark/risk-analytics-sparkapplication.yaml

# Host-run clients export to the cluster's OTLP endpoint unless told otherwise.
demo agent: export OTEL_EXPORTER_OTLP_ENDPOINT ?= http://localhost:27318

demo:
	cd e2e && go run ./cmd/demo

agent:
	cd e2e && go run ./cmd/agent

# Clusters created before the 27300/27318 port mappings existed reach Grafana
# and the OTLP/HTTP endpoint through a port-forward instead. Ctrl-C to stop.
observe:
	@echo "Grafana http://localhost:27300  OTLP/HTTP http://localhost:27318"
	$(KUBECTL) -n observability port-forward svc/lgtm 27300:3000 27318:4318

test:
	cd e2e && go test -count=1 ./...

test-chaos:
	cd e2e && RUN_CHAOS_TESTS=1 go test -count=1 -v -run TestChaos ./...

status:
	$(KUBECTL) get pods -A

logs:
	$(KUBECTL) logs -n $(ns) -l app=$(app) --tail=200 -f
