# incidents

Сервис AIIP хранит инциденты, алерты, расследования, RCA и Review. Процесс
`python -m src` поднимает HTTP API, консьюмеры RabbitMQ, outbox relay и
диспетчер расследований. Схема БД обновляется Alembic до запуска процесса.

## Локальный запуск

Рядом с `incidents` нужен `../aiip-kit`. Выполните `uv sync --locked`.
`make build` передаёт библиотеку в Docker через BuildKit. До запуска dispatch
примени миграцию `15746531148c`: она включает уведомления о работе для AI.

Нужны Python 3.14, `uv`, PostgreSQL, RabbitMQ, Dragonfly и доступ к `auth`,
`projects`, AI Backend. Конфиг — `config.toml`: `make config` собирает его из
`config.toml.example` и выдачи `make -C infra service name=incidents`; впиши
`auth.client_secret` из `make client name=incidents` в auth. Для хоста
`make run` и `make migrate` сами переопределяют адреса кластера на localhost,
 config.toml не трогают:

```bash
make upgrade
make run
```

`make check` запускает Ruff и mypy; `make test`, `make test-integration` и
`make test-all` запускают тесты. Unit работают без сети и Docker;
integration сами поднимают отдельные PostgreSQL, Dragonfly и RabbitMQ
через Testcontainers, применяют миграции только в тестовой БД и очищают
данные между проверками. Нужен Docker; ошибка подготовки — отказ suite,
а не пропуск integration. Переданные извне тестовые URL не используются.
`make migrate MSG="описание"` создаёт
автомиграцию после проверки моделей и текущих heads. Порт по умолчанию 8006.
`GET /health` отвечает, когда жив HTTP процесс; `GET /ready` проверяет
PostgreSQL, Dragonfly и состояние фоновых relay/dispatch. Во время старта
процесс также подключается к
RabbitMQ: без брокера API не поднимется. `/ready` не проверяет брокер или
соседние HTTP сервисы.
`python -m src` запускает `src.main:app`. Dishka создаёт ресурсы в ASGI
lifespan при старте приложения.
Обязательные настройки проверяются до открытия соединений. Частичный
отказ startup закрывает созданные ресурсы; shutdown сначала останавливает
workers, затем закрывает соединения и пулы. Сроки graceful stop и отмены —
`service.worker_shutdown_seconds` и `service.worker_cancel_seconds`.

## k3d

Образ и манифесты рассчитаны на кластер `aiip`, контекст `k3d-aiip` и
namespace `apps`. Секрет `incidents` — тот же `config.toml` с адресами,
доступными **из кластера**; Deployment и Job миграции монтируют его как
`/app/config.toml`. В гит он не попадает.

```bash
make up
```

`make up` собирает и импортирует образ, обновляет Secret, выполняет Job
миграции, затем применяет Deployment, Service, Traefik Ingress и
ScaledObject. Для масштабирования между 1 и 2 репликами нужны KEDA,
Prometheus и metrics-server.
Шаги доступны отдельно как `make build`, `make secret`, `make migrate-job`,
`make deploy`. Миграция в Job имеет отдельный жизненный цикл и не входит
в `kustomization.yaml`. Для повторного `make migrate-job` предыдущий Job
удаляется. Тег образа и секрет задавайте для конкретной среды; секреты
в git не храните.

Ingress маршрутизирует только публичные пути `/api/v1/overview`,
`/api/v1/incidents`, `/api/v1/investigations`, `/api/v1/evidence` и
`/api/v1/ingest/receipts`. Внутренние callbacks и чтение отчёта доступны
через `http://incidents.apps:8006`, без внешнего маршрута. Кластерную
готовность и реальную доставку сообщений надо проверить в целевой среде.
`ALLOWED_ORIGINS` — JSON-массив разрешённых браузерных origin для
изменяющих запросов (по умолчанию HTTP и HTTPS на `localhost`).

## Документация

- [Эндпоинты](docs/endpoints.md)
- [Устройство и зависимости](docs/design.md)
- [Требования и оставшаяся работа](docs/requirements.md)
- [План рефакторинга и задачи](docs/refactoring-plan.md)

Основной продуктовый контракт: [`backend/services/incidents.md`](../backend/services/incidents.md),
топология сообщений: [`backend/messaging.md`](../backend/messaging.md).

## Версия сервиса

Версия сервиса берётся из `[project].version` в `pyproject.toml` при запуске.
Тег релиза — `v` и эта версия. Версия маршрутов `/api/v1` от неё не зависит.
