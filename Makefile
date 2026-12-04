PYTHON := .venv/bin/python
PROTO := proto/polls/v1/polls.proto
KIND_CLUSTER := polls
NAMESPACE := polls
METRICS_SERVER := https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.7.2/components.yaml
K8S_OVERLAY ?= deploy/k8s/base
TEST_DATABASE_URL ?= host=localhost port=15432 dbname=polls_test user=polls password=polls

.PHONY: install proto lint format test test-pg infra up down bench-sis2 bench-sis3 bench-sis4 k8s-cluster k8s-images k8s-config k8s-up k8s-loadtest k8s-chart k8s-down

install:
	python3 -m venv .venv
	.venv/bin/pip install -e ".[dev]"

proto:
	$(PYTHON) -m grpc_tools.protoc -Iproto --python_out=src --grpc_python_out=src --pyi_out=src $(PROTO)

lint:
	.venv/bin/ruff check .
	.venv/bin/ruff format --check .

format:
	.venv/bin/ruff format .
	.venv/bin/ruff check --fix .

test:
	$(PYTHON) -m pytest

test-pg:
	TEST_DATABASE_URL="$(TEST_DATABASE_URL)" $(PYTHON) -m pytest tests/test_postgres.py

infra:
	docker compose up -d --build

up:
	docker compose --profile app up -d --build

down:
	docker compose --profile app down -v

bench-sis2:
	$(PYTHON) -m bench.sis2

bench-sis3:
	$(PYTHON) -m bench.sis3

bench-sis4:
	$(PYTHON) -m bench.sis4

k8s-cluster:
	kind create cluster --config deploy/k8s/kind-cluster.yaml
	kubectl apply -f $(METRICS_SERVER)
	kubectl -n kube-system patch deployment metrics-server --type=json \
		-p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'

k8s-images:
	docker build -t polls:sis4 .
	docker build -t polls-pgbouncer:sis4 deploy/pgbouncer
	kind load docker-image polls:sis4 polls-pgbouncer:sis4 --name $(KIND_CLUSTER)

k8s-config:
	kubectl apply -f deploy/k8s/base/namespace.yaml
	kubectl -n $(NAMESPACE) create configmap postgres-init \
		--from-file=01-roles.sql=deploy/postgres/01-roles.sql --from-file=02-schema.sql=db/schema.sql \
		--dry-run=client -o yaml | kubectl apply -f -
	kubectl -n $(NAMESPACE) create configmap postgres-config \
		--from-file=pg_hba.conf=deploy/postgres/pg_hba.conf --from-file=replica.sh=deploy/postgres/replica.sh \
		--dry-run=client -o yaml | kubectl apply -f -

k8s-up: k8s-images k8s-config
	kubectl apply -k $(K8S_OVERLAY)
	for workload in statefulset/postgres-primary statefulset/postgres-replica statefulset/kafka \
		deployment/pgbouncer deployment/redis deployment/polls-api deployment/polls-relay deployment/polls-aggregator; do \
		kubectl -n $(NAMESPACE) rollout status $$workload --timeout=300s || exit 1; done

k8s-loadtest:
	$(PYTHON) -m bench.k8s
	$(PYTHON) -m bench.k8s.chart

k8s-chart:
	$(PYTHON) -m bench.k8s.chart

k8s-down:
	kind delete cluster --name $(KIND_CLUSTER)
