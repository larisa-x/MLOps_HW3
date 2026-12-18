CONFIG ?= baseline
CONCURRENCY ?= 1
REQUESTS ?= 10
STAMP := $(shell date +%Y%m%d-%H%M%S)
COMPOSE = docker compose
RUN = $(COMPOSE) run --rm --no-deps -T agent

.PHONY: env up health seed test eval load trace release-check down clean

env:
	python3 tools/init_env.py || python tools/init_env.py

up:
	CONFIG=$(CONFIG) $(COMPOSE) up -d --build --wait

health:
	$(COMPOSE) exec -T agent python -m nimbus.client health

seed:
	$(COMPOSE) exec -T agent python -m nimbus.seed

test:
	$(COMPOSE) run --rm --no-deps -T -e DATABASE_URL=postgresql://nimbus:$${POSTGRES_PASSWORD:-nimbus}@db:5432/nimbus_test -e LLM_PROVIDER=mock -e ENVIRONMENT=test agent python -m pytest -q

release-check: test

eval:
	CONFIG=$(CONFIG) $(COMPOSE) up -d --wait agent
	mkdir -p reports/results
	$(RUN) python -m nimbus.evaluate --config $(CONFIG) > reports/results/eval-$(CONFIG)-$(STAMP).jsonl
	$(RUN) python -m nimbus.evaluate --summary < reports/results/eval-$(CONFIG)-$(STAMP).jsonl

load:
	CONFIG=$(CONFIG) $(COMPOSE) up -d --wait agent
	mkdir -p reports/results
	$(RUN) python -m nimbus.load --concurrency $(CONCURRENCY) --requests $(REQUESTS) > reports/results/load-$(CONFIG)-c$(CONCURRENCY)-$(STAMP).jsonl
	$(RUN) python -m nimbus.load --summary < reports/results/load-$(CONFIG)-c$(CONCURRENCY)-$(STAMP).jsonl

trace:
	mkdir -p reports/traces
	$(COMPOSE) exec -T agent python -m nimbus.client trace $(REQUEST) | tee reports/traces/trace-$(REQUEST).json

down:
	$(COMPOSE) down

clean:
	$(COMPOSE) down -v --remove-orphans
