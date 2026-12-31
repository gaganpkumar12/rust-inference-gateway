PYTHON ?= python3
CARGO ?= cargo
TERRAFORM ?= terraform
OUT ?= evidence/interview-scale

.PHONY: up down build test test-domain test-http test-races test-dispatch test-ambiguity demo-budget-burst drill-recovery verify verify-bundle bench-cell bench-fleet smoke-aws-stub demo-live bedrock-recovery bedrock-recovery-local interview interview-burst interview-scale

up:
	docker compose up -d --build

down:
	docker compose down

build:
	$(CARGO) build --locked --bins

test: build
	$(CARGO) test --locked
	$(PYTHON) tests/acceptance.py

test-domain:
	$(CARGO) test --locked --test state_machine

test-http: build
	$(PYTHON) tests/acceptance.py GatewayTests.test_rotating_jwks_and_tenant_denials_do_not_dispatch GatewayTests.test_cancelled_reservation_and_client_disconnect

test-races: build
	$(PYTHON) tests/acceptance.py GatewayTests.test_reserve_concurrent_replicas_admit_only_two GatewayTests.test_lost_reserve_response_reloads_the_same_attempt GatewayTests.test_lane_epoch_rejects_stale_reserve_but_allows_old_settle

test-dispatch: build
	$(PYTHON) tests/acceptance.py GatewayTests.test_uncertain_dispatch_is_never_reissued GatewayTests.test_retry_can_bill_twice_but_canonical_response_is_single GatewayTests.test_killed_after_provider_result_before_settlement GatewayTests.test_replay_sees_canonical_result_when_settlement_crosses_its_reads

test-ambiguity: build
	$(PYTHON) tests/acceptance.py GatewayTests.test_timeout_after_charge_retains_and_later_settles_hold GatewayTests.test_zero_charge_and_independent_execution_evidence GatewayTests.test_breach_records_real_overage_and_fences_the_model

demo-budget-burst: build
	$(PYTHON) bench/fairness.py

drill-recovery: build
	$(PYTHON) tests/acceptance.py GatewayTests.test_uncertain_dispatch_is_never_reissued GatewayTests.test_timeout_after_charge_retains_and_later_settles_hold GatewayTests.test_lane_epoch_rejects_stale_reserve_but_allows_old_settle

.PHONY: test-scheduler-evidence
test-scheduler-evidence:
	$(PYTHON) -m unittest discover -s demo -p 'test_*.py'

verify: test test-scheduler-evidence
	$(CARGO) fmt --check
	$(CARGO) clippy --locked --all-targets -- -D warnings
	docker compose config -q

verify-bundle: verify demo-budget-burst
	$(TERRAFORM) -chdir=infra fmt -check
	$(TERRAFORM) -chdir=infra init -backend=false
	$(TERRAFORM) -chdir=infra validate

bench-cell:
	@test -n "$(MANIFEST)" && test -n "$(SAMPLES)" || (echo "Set MANIFEST and SAMPLES"; exit 1)
	$(CARGO) run --locked --release --bin gateway-load -- "$(MANIFEST)" "$(SAMPLES)"

bench-fleet:
	@test -n "$(PLAN)" || (echo "Set PLAN to the verifier's qualification plan"; exit 1)
	$(PYTHON) bench/qualify.py "$(PLAN)"

smoke-aws-stub:
	$(PYTHON) bench/cloud_probe.py stub

demo-live:
	$(PYTHON) bench/cloud_probe.py bedrock

bedrock-recovery:
	$(PYTHON) bench/bedrock_recovery.py

bedrock-recovery-local:
	$(CARGO) build --locked --features bedrock-drill --bin rust-inference-gateway
	$(PYTHON) bench/bedrock_recovery_local.py

interview:
	$(PYTHON) demo/interview.py spotlight --step

interview-burst:
	$(PYTHON) demo/interview.py burst --step

interview-scale:
	STUB_DELAY_MS=180 $(PYTHON) demo/scale.py --total-workers 2 --out "$(OUT)"

.PHONY: test-skew
SKEW_OUT ?= evidence/skew-$(shell date +%Y%m%d-%H%M%S)
test-skew: build
	bash demo/run_skew.sh "$(SKEW_OUT)"

.PHONY: test-elastic
ELASTIC_OUT ?= evidence/elastic-$(shell date +%Y%m%d-%H%M%S)
test-elastic: build
	bash demo/run_skew.sh "$(ELASTIC_OUT)" --elastic

.PHONY: test-tiers
TIERS_OUT ?= evidence/tiers-$(shell date +%Y%m%d-%H%M%S)
test-tiers: build
	bash demo/run_skew.sh "$(TIERS_OUT)" --tiers

OBS_STACK = docker compose -f observability/compose.yaml
TENANTS ?= 5
ROUNDS ?= 45
PREFLIGHT ?= 0
OBS_ARGS = --tenants $(TENANTS) --rounds $(ROUNDS)$(if $(filter 1,$(PREFLIGHT)), --preflight)

.PHONY: observe observe-mac observe-check observe-down
observe-mac:
	CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 $(CARGO) build --locked --bins
	$(OBS_STACK) up -d prometheus grafana
	@echo 'Dashboard at http://127.0.0.1:13000/d/inference-live/inference-gateway-live-operations'
	$(PYTHON) -u demo/observe.py --native $(OBS_ARGS)

observe:
	CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 $(CARGO) build --locked --bins
	$(OBS_STACK) up -d
	$(OBS_STACK) exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
	curl -sS --retry 40 --retry-all-errors --retry-delay 1 --max-time 3 http://127.0.0.1:18000/ >/dev/null
	@curl -fsS --retry 60 --retry-all-errors --retry-delay 1 --max-time 8 http://127.0.0.1:13000/api/dashboards/uid/inference-live >/dev/null
	@echo 'Dashboard at http://127.0.0.1:13000/d/inference-live/inference-gateway-live-operations'
	$(PYTHON) -u demo/observe.py $(OBS_ARGS)

observe-check:
	$(PYTHON) demo/check_observe.py
	curl -fsS http://127.0.0.1:19100/metrics | $(OBS_STACK) exec -T prometheus promtool check metrics
	curl -fsS http://127.0.0.1:19101/metrics | $(OBS_STACK) exec -T prometheus promtool check metrics

observe-down:
	@mkdir -p .local && touch .local/observe.stop
	@$(PYTHON) -c 'import fcntl; f = open(".local/observe.lock","a"); fcntl.flock(f, fcntl.LOCK_EX)'
	$(OBS_STACK) down --volumes
