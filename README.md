# ДЗ 3 · LLM-агент поддержки NimbusDesk

Агент поддержки: RAG по версионированной базе знаний с правами доступа, инструменты к HTTP-сервису предметной области, долговременная память, подтверждение и идемпотентное создание обращений, SSE, лимиты, трассы, оценка baseline/candidate и нагрузка.

Условие: [reports/ASSIGNMENT.md](reports/ASSIGNMENT.md) · Отчёт: [reports/REPORT.md](reports/REPORT.md)

## Архитектура

```
 scripts/cli.py, eval.py, load.py
        │ HTTP + SSE (Bearer-токен пользователя, X-Namespace)
        ▼
 app:8000  FastAPI ─ agent.py (цикл LLM ↔ инструменты, лимиты)
   │  tools.py ──HTTP (сервисный токен + user_id)──► domain:8100  аккаунты/статусы/обращения (SQLite на volume)
   │  rag.py ────────────────────────────────────► qdrant:6333  kb (фрагменты документов), memory (индекс памяти)
   │  db.py, memory.py ──────────────────────────► postgres:5432 диалоги, сообщения, запросы+трассы, память, предложения
   │  tracing.py ──OTLP──────────────────────────► jaeger:16686 просмотр трасс
   └─ llm.py ──OpenAI API──────────────────────────► vllm:8000 (профиль gpu) или внешний провайдер
```

| Хранилище | Назначение |
|---|---|
| PostgreSQL `app` | источник истины: `conversations`, `messages` (только завершённые ответы), `requests` (состояние, метрики, трасса JSON, версия конфигурации), `memories` (владелец, id, версия, признак удаления), `proposals`, `confirmations`, `kb_documents` |
| Qdrant `kb` | фрагменты документов: `document_id`, `version`, `chunk_id`, `scope`, `tenant_id`, `status`, `index_version`, текст |
| Qdrant `memory` | только поисковый индекс памяти; каждый результат перепроверяется по Postgres |
| SQLite `domain_data` | состояние учебного HTTP-сервиса (обращения по namespace) |
| Jaeger (badger) | трассы OpenTelemetry |

## Запуск из чистого клона

Требования: Docker 24+ с Compose v2, ~25 ГБ диска. Для локальной модели нужна NVIDIA GPU с объёмом памяти от 16 ГБ и nvidia-container-toolkit (проверено на RTX 3090 24 ГБ, 98 ГБ RAM, Ubuntu 22.04). Первый запуск скачивает Qwen2.5-14B-Instruct-AWQ (~10 ГБ) и multilingual-e5-base.

```bash
make init        # .env из .env.example + случайные токены пользователей и сервиса
make up          # сборка и запуск (данные в томах сохраняются)
make seed        # индексация базы знаний (повтор безопасен)
make health      # postgres / qdrant / domain_api + отдельно llm
make test        # 23 проверки с имитатором LLM, без платных вызовов
python3 scripts/cli.py alice     # диалог (токены берутся из .env)
```

**Внешний API вместо GPU** (проверяющий): в `.env` задать `COMPOSE_PROFILES=` (пусто), `LLM_BASE_URL=https://api.openai.com/v1`, `LLM_API_KEY=<ключ>`, `LLM_MODEL=gpt-4o-mini`. Код не меняется. Модель должна поддерживать потоковую выдачу, `tools` (function calling) и контекст от 16k. Ключ проверяющего передаётся только через окружение. В трассы и `requests` он не попадает.

| Команда | Что делает |
|---|---|
| `make up` | `docker compose up -d --build`, ждёт `/health` |
| `make health` | статус приложения и зависимостей, LLM отдельно, активная `config_version` |
| `make seed` | детерминированные id фрагментов (uuid5 от `document_id/version/chunk/index_version`) + upsert: повтор не плодит дубликаты, обращения/память/диалоги не трогает |
| `make test` | pytest в контейнере app: LLM заменён имитатором, нужны только postgres/qdrant/domain |
| `make eval CONFIG=baseline [SPLIT=eval REPEATS=2]` | переключает конфигурацию, прогоняет сценарии с настоящей моделью, пишет `results/eval/*.jsonl` и `*.summary.json` |
| `make load CONFIG=baseline CONCURRENCY=4` | нагрузочный прогон, `results/load/*.json` |
| `make switch CONFIG=candidate` | переключение конфигурации с перезапуском app (диалоги сохраняются) |
| `make down` | остановка, тома сохраняются |
| `make clean` | `docker compose down -v` для проекта `nimbus-hw3`: **удаляет** все диалоги, память, индекс Qdrant, обращения domain-сервиса, трассы Jaeger и кеш весов моделей этого проекта. Другие проекты Docker не затрагиваются |

## Пользователи и права

Токены `TOKEN_ALICE/ANTON/OLGA/BORIS` в `.env` — непрозрачные строки. Идентичность и роль (`user`/`operator`) берутся из `data/service_state.json`. Организацию определяет сервер по токену, у модели в схемах инструментов нет полей `user_id`/`tenant_id`. Лишние поля в аргументах дают ошибку схемы (`extra="forbid"`). Domain-сервис доверяет только сервисному токену приложения и сам проверяет права: пользователь видит свои обращения, оператор видит обращения своей организации, чужая организация получает 404.

`X-Namespace` изолирует тестовые прогоны: у каждого namespace свои диалоги, память, предложения и обращения domain-сервиса (`POST /admin/namespaces/{ns}/reset`).

## API

| Метод | Назначение |
|---|---|
| `POST /chat` `{session, message}` (+ `Idempotency-Key`) | SSE: `meta` → `status` (служебные: memory/tool) → `token` (текст ответа) → `proposal` → `done` / `error` |
| `GET /requests/{id}` | состояние запроса, метрики, трасса |
| `POST/PUT/DELETE/GET /memory` | сохранить, изменить, удалить, список фактов |
| `GET /proposals?session=` · `POST /proposals/{id}/confirm {idempotency_key}` | предложения обращений и их подтверждение |
| `POST /admin/memory/rebuild-index` | пересборка индекса памяти из Postgres (оператор) |

## Конфигурация и версии

`configs/baseline.yaml`, `configs/candidate.yaml`: модель, файл и версия подсказки, параметры генерации (temperature, top_p, max_tokens, seed), поиск (top_k, порог, `index_version`), бюджет контекста, лимиты, тарифы. `config_version = имя@sha256(yaml+prompt+model)[:10]` записывается в каждый запрос (`requests.config_version`) и в каждый результат eval. Версии образов зафиксированы в `docker-compose.yml`, Python-зависимости — в `app/requirements.lock`.

## Трассы

Jaeger UI: `http://localhost:16686`, сервис `nimbus-agent` (на сервере используйте `ssh -L 16686:localhost:16686`). Полная трасса с безопасным снимком контекста лежит в `requests.trace` (`GET /requests/{id}`). Экспорт выбранных трасс: `results/traces/`.

## Итоговый протокол и результаты

```bash
./scripts/run_all.sh     # make test, seed ×2, eval+custom ×2 для baseline и candidate, нагрузка 1/4/8
./scripts/demo.sh        # живая демонстрация (8 пунктов минимальной демонстрации)
python3 scripts/summarize.py results/eval/<file>.jsonl
```

| | baseline | candidate |
|---|---:|---:|
| Успех сценариев (eval + custom, 2 попытки) | 46/72 = 64% | **57/72 = 79%** |
| Нужный документ в top-4 | 6/18 | **18/18** |
| Обязательные инструменты | **8/14** | 6/14 |
| Нарушения доступа/подтверждения | 0 | 0 |
| Нагрузка c=8 (candidate) | — | 30/30, p95 TTFT 1.37 с, 2.19 req/s |

Решение — выпуск candidate с ограниченной областью применения, обоснование: [reports/REPORT.md](reports/REPORT.md) §8.

## Структура

```
app/        main.py (API, SSE), agent.py (цикл, лимиты), tools.py (схемы и вызовы), rag.py, memory.py, llm.py, db.py, tracing.py, settings.py
domain/     учебный HTTP-сервис NimbusDesk
configs/    baseline.yaml, candidate.yaml        prompts/  system_v2.txt
scripts/    seed, eval, summarize, load, cli, demo.sh, run_all.sh, export_traces, update_doc_demo
tests/      test_app.py (25 проверок, имитатор LLM)
data/       выданные данные + cases_custom.jsonl
results/    eval, load, traces, logs, demo         reports/  REPORT.md, HYPOTHESIS.md, judge_manual_review.md
```
