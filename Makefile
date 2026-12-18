# Команды стенда ДЗ3. Все запускаются из корня репозитория.
CONFIG ?= baseline
CONCURRENCY ?= 4
REPEATS ?= 2
SPLIT ?= eval
DC = docker compose

.PHONY: init up health seed test eval load down clean switch logs ps

init:  ## создать .env со случайными токенами (если его нет)
	@test -f .env || (cp .env.example .env && \
	  for v in DOMAIN_SERVICE_TOKEN TOKEN_ALICE TOKEN_ANTON TOKEN_OLGA TOKEN_BORIS; do \
	    t=$$(openssl rand -hex 16); sed -i.bak "s/^$$v=.*/$$v=$$t/" .env; done; rm -f .env.bak; echo ".env created")

up: init  ## собрать и запустить; тома с данными сохраняются
	$(DC) up -d --build
	@echo "waiting for app..."; for i in $$(seq 1 60); do \
	  curl -sf localhost:8000/health >/dev/null && break; sleep 5; done; $(MAKE) -s health

health:  ## приложение + зависимости; LLM показан отдельно
	@curl -s localhost:8000/health | python3 -m json.tool

seed:  ## загрузить базу знаний (идемпотентно, обращения не трогает)
	$(DC) exec app python -m scripts.seed

test:  ## автоматические проверки без платных вызовов (LLM заменён имитатором)
	$(DC) up -d postgres qdrant domain
	$(DC) run --rm --no-deps -e LLM_BASE_URL=http://127.0.0.1:9/v1 -e OTEL_EXPORTER_OTLP_ENDPOINT= app python -m pytest -q tests

switch:  ## переключить конфигурацию агента (baseline/candidate) и перезапустить app
	@sed -i.bak "s/^APP_CONFIG=.*/APP_CONFIG=$(CONFIG)/" .env && rm -f .env.bak
	$(DC) up -d app
	@for i in $$(seq 1 40); do curl -sf localhost:8000/health >/dev/null && break; sleep 3; done
	@curl -s localhost:8000/health | python3 -c "import sys,json; print('active:', json.load(sys.stdin)['config_version'])"

eval:  ## оценка с настоящей моделью: make eval CONFIG=baseline [SPLIT=eval REPEATS=2]
	$(MAKE) switch CONFIG=$(CONFIG)
	python3 scripts/eval.py --config $(CONFIG) --split $(SPLIT) --repeats $(REPEATS)

load:  ## нагрузка: make load CONFIG=baseline CONCURRENCY=4
	python3 scripts/load.py --config $(CONFIG) --concurrency $(CONCURRENCY)

down:  ## остановить, данные сохранить
	$(DC) down

clean:  ## удалить контейнеры и тома ТОЛЬКО проекта nimbus-hw3 (диалоги, память, индекс, обращения, кеш моделей)
	$(DC) --profile gpu down -v --remove-orphans

logs:
	$(DC) logs -f --tail=100 app

ps:
	$(DC) ps
