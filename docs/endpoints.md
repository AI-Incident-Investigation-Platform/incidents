# HTTP API

При исчерпании бюджета пользователя, проекта или сервиса — `429 rate_limited`
с `Retry-After` в секундах. При отказе лимитера — `503 dependency_unavailable`.

Текущие маршруты определены в `src/api/*/router.py`. Ответы и поля следует
сверять с OpenAPI запущенного приложения (`/openapi.json`); продуктовый
целевой контракт описан в `backend/services/incidents.md`.

## Служебные метрики

`GET /metrics` отдаёт метрики Prometheus для Alloy по внутреннему порту
8006 без пользовательской сессии. В Ingress этот маршрут не опубликован.

## Публичные маршруты

При истечении времени ожидания соединения из пула БД сервис возвращает
`503 dependency_unavailable`. В ответе нет SQL или данных подключения.
Остальные непредвиденные ошибки SQLAlchemy дают `500 internal_error`.

| Метод | Путь | Назначение |
|---|---|---|
| POST | `/api/v1/incidents` | Ручное создание; проверяет принадлежность окружения и сервисов проекту. Необязательный `Idempotency-Key` (16–128 символов) |
| GET | `/api/v1/incidents` | Список, `project_id` обязателен |
| GET | `/api/v1/overview` | Счётчики проекта. `project_id` обязателен, `environment_id`, `from` и `to` необязательны |
| GET, PATCH | `/api/v1/incidents/{id}` | Карточка и правка; PATCH требует `If-Match`, при смене `service_ids` проверяет каталог projects |
| PATCH | `/api/v1/incidents/{id}/status` | Resolve или Reopen; поддерживает `Idempotency-Key` |
| GET | `/api/v1/incidents/{id}/timeline` | Таймлайн |
| GET | `/api/v1/incidents/{id}/alerts` | Алерты |
| GET, POST | `/api/v1/incidents/{id}/reviews` | Список и добавление Review; POST поддерживает `Idempotency-Key` |
| GET, POST | `/api/v1/incidents/{id}/investigations` | Попытки и Start |
| GET | `/api/v1/investigations` | Обязателен `project_id`, статус и курсор необязательны |
| GET | `/api/v1/investigations/{id}` | Одна попытка |
| POST | `/api/v1/investigations/{id}/cancel` | Отмена |
| POST | `/api/v1/investigations/{id}/retry` | Новая попытка |
| GET | `/api/v1/investigations/{id}/events` | События после sequence |
| GET | `/api/v1/investigations/{id}/hypotheses` | Гипотезы |
| GET | `/api/v1/investigations/{id}/evidence` | Доказательства |
| GET | `/api/v1/investigations/{id}/report` | RCA при наличии итога |
| GET | `/api/v1/evidence/{id}` | Одно доказательство |
| GET | `/api/v1/ingest/receipts/{id}` | Статус квитанции ingest |

Публичные операции используют пользовательскую HttpOnly-куку `access_token`
и права проекта. Для изменяющих запросов нужен разрешённый `Origin`;
запрос без `Origin` или с чужим `Origin` получает `403 security.origin_forbidden`.
Квитанция принимает также `X-Ingest-Key`. Для Start и Retry нужен
`Idempotency-Key`; для Review, смены статуса и ручного создания он необязателен.
Ключ действует для пользователя, проекта и операции до удаления проекта,
даже спустя 24 часа. Доступ проверяется заново. При ручном создании
повтор возвращает исходный `201` без нового номера и событий; без ключа
каждый успешный POST создаёт новый инцидент. Повтор с тем же
ключом и телом возвращает сохранённый объект без новых записей, с другим
телом — `409`; без ключа Review добавляет отдельную запись, Resolve не
меняет уже установленный статус. Детали ошибок
и параметров запроса смотрите в OpenAPI текущей версии. В ответе с конвертом
`Problem`, включая неожиданный `500`, `error.request_id` совпадает с
заголовком `X-Request-ID`. Сервис использует входящий идентификатор или
создаёт его, если заголовок не передан.

`PATCH /incidents/{id}` проверяет `If-Match` и возвращает текущую карточку
без смены версии, записи в timeline и live, если значения совпали. Порядок
`service_ids` не учитывается. Для очистки связей передайте `[]`.

`context_note` при ручном Start — внутренняя заметка попытки. Retry копирует
её; в запрос Start к AI она не входит. В replay событий расследования
доступны также локальные `investigation.canceled` и `investigation.timed_out`.

Timeline требует `project.read`. Без `report.read` он выдаёт только вехи
создания/правки/закрытия/повторного открытия инцидента, запуска/окончания
расследования и добавления Review: фиксированный заголовок, пустые
`description` и `service_ids`, `source={"source_type":"manual"}`,
`causality="observed"`. Исходные тексты и диагностические ссылки не
загружаются в эту проекцию, даже у AI-записи с техническим типом.
Фильтр применяется до пагинации, права перепроверяются на каждой странице.
С `report.read` доступен полный timeline. Список Review, события
расследования/replay, гипотезы, Evidence и RCA требуют `report.read`;
`review.write` не заменяет это право.

## Внутренние маршруты

| Метод | Путь | Назначение |
|---|---|---|
| POST | `/internal/v1/ai/events` | Событие расследования от AI |
| POST | `/internal/v1/ai/results` | Терминальный результат от AI |
| GET | `/internal/v1/ai/incidents/{id}/context` | Инцидент, связанные сервисы и выкатки в окне от −30 до +5 минут от `detected_at`. Нужен токен `ai-backend` с правом `incidents.ai.context` |
| GET | `/internal/v1/investigations/{id}/report` | Данные отчёта для content-pdf. Нужен служебный токен с `aud=incidents` и правом `incidents.reports.read` |
| GET | `/internal/v1/projects/{project_id}/reviews/{review_id}` | Проверка цели вложения для content. Оба ID — UUID. Нужен пользовательский Bearer (`aud=aiip`) и `review.write` в проекте |

Проверка Review возвращает `204` без тела, `404` для отсутствующей или чужой
записи, `401` без действительного пользовательского токена, `403` без права,
`422` при неверном UUID. Cookie не принимается. `report.read` не требуется.

Остальные внутренние маршруты требуют служебный bearer-токен. Все доступны только
через кластерный Service; Ingress их не публикует.

У трёх маршрутов `/internal/v1/ai/*` общий клиент `ai-backend`, аудитория
`main-ai-sink` и отдельные права `incidents.ai.events`, `incidents.ai.results`,
`incidents.ai.context`. Чужой клиент с подходящим scope получает `403`.
После commit оба POST возвращают `202`: `accepted=true` для новой записи
либо `deduplicated=true` для повтора или события, которое уже нельзя
применить после локального завершения. Конфликт идентификаторов события
или занятого номера последовательности возвращает `409`.

Callback результата принимает полные RCA, Hypothesis, Evidence,
TimelineEntry и SourceLink. В Evidence и TimelineEntry `source_type` также
принимает `elasticsearch` и `docker` с сохранением исходного значения.
Расхождения с общими схемами перечислены в [requirements.md](requirements.md#main-ai).
Проверяются UUID,
timezone дат, enum, родительские ID, уникальность ID в коллекциях и все
межартефактные ссылки внутри bundle. `completed` и `inconclusive` требуют
RCA с совпадающим outcome; для `completed` нужны непустая root_cause и
ссылки на Evidence. Ошибочные terminal-статусы допускают частичные
артефакты с `report=null`. Неверное тело — `422`, без записи итога,
артефактов или outbox. Та же валидация используется для AI result readback.
Заголовки артефактов ограничены 300 символами, тип timeline — 64,
гипотез не больше трёх. Event callback принимает только контрактный enum
`type` и целочисленный `sequence >= 1`; `data` остаётся JSON-object.
Для `investigation.progress` сервис читает `data.step` (прежнее имя —
`current_step`) и `data.tool_calls_count`. Отрицательные числа, значения
вне диапазона int32 и значения других типов не меняют счётчики.

## Служебные маршруты

`GET /health` — ответ процесса. `GET /ready` — PostgreSQL, Dragonfly,
завершённый startup и отсутствие неожиданного завершения relay/dispatch.
До startup, после начала shutdown или при остановившемся worker — `503`.
Встроенные FastAPI `/docs` и `/openapi.json` доступны при прямом обращении
к Service, но не маршрутизируются Ingress.

`/overview` проверяет `project.read` и получает текущее здоровье всех
сервисов выбранного проекта или окружения через `GET /internal/v1/projects/{project_id}/health-counts`.
Недоступность `projects` или некорректные счётчики дают `503`.
Пропущенный `project_id` даёт `422` с полем
`query.project_id` в `error.details.errors[]`. Каждый элемент этого
массива содержит `field` и `message`.
Для контекста AI `incidents` читает каталог и выкатки из внутреннего
`projects` API со служебным scope `projects.config.read`; при недоступности
этого источника отвечает `503`. Для инцидента без связей списки сервисов
и выкаток пусты.
