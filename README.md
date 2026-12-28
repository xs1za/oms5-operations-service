# OMS5 operations service

`OMS5` - микросервис операционного контура. Он владеет бизнес-сущностями `Клиент`, `Смена`, `Исполнитель`, `Табель` и статусной моделью смен.

## Почему эти сущности объединены

На старте эти сущности тесно связаны одним бизнес-процессом:

- клиент заказывает работы;
- под клиента создаются смены;
- смены предлагаются нескольким исполнителям;
- первый откликнувшийся исполнитель назначается на смену;
- по сменам и исполнителям формируется табель.

Поэтому отдельные микросервисы для каждой сущности пока были бы избыточны. Когда модель усложнится, можно выделить `Client Service`, `Planning Service` и `Timesheet Service`.

## Функции

- Клиенты, смены и FSM смен.
- Проекция профиля исполнителя из OMS2: тип оформления, подтверждение, стадия и счётчик смен.
- Предложения только исполнителям с подтверждённым типом и готовой стадией.
- Транзакционный outbox публикует факты назначения и завершения в Kafka с повторной отправкой.
- Табели и сводка по операционным данным.
- Проверка пользовательских токенов локально по JWKS OMS1 и ролевой доступ к операциям операторов.

## Технологии

- Python 3.11
- FastAPI
- Uvicorn
- PostgreSQL для постоянного операционного состояния
- SQL-миграции и транзакции PostgreSQL
- confluent-kafka

## Термины

- Shift / смена - центральная бизнес-сущность OMS5.
- Performer / исполнитель - локальная проекция профиля исполнителя из OMS2.
- User / пользователь портала - аккаунт и роли в OMS1.

## Границы владения

- OMS5 владеет клиентами, сменами, проекцией исполнителя, предложениями, назначениями, табелями и FSM смен.
- OMS2 владеет профилем исполнителя и персональными данными; OMS5 хранит операционную проекцию.
- OMS1 владеет учетными записями, ролями, JWT и связью user -> person_id.
- OMS4 владеет шаблонами уведомлений и доставкой email.

## Доступ

Защищенные операции оператора проверяют Bearer-токен локально: OMS5 скачивает JWKS OMS1 по `GET /.well-known/jwks.json`, кэширует public keys по `kid` и проверяет RS256-подпись и claims `iss=urn:it-spectr:oms1`, `aud=oms-api`, `typ=user`, `exp`, `uid`, `roles` и `scopes`. На каждый пользовательский запрос OMS1 не вызывается. При холодном кэше и недоступном OMS1 возвращается `503 auth_keys_unavailable`; при известном закэшированном `kid` запрос продолжает работать во время отказа issuer-а. Требуется роль manager, supervisor или administrator. Это относится к созданию клиентов, смен, переходу статусов, кампаниям предложений, табелям и `GET /operations/summary`. Внешний пользователь создает смены только в рамках своей организации. Публичное чтение проекции `GET /v1/performers/{performerId}` требует одновременно пользовательский Bearer JWT и `X-Service-Token` от OMS2. Внутренние `POST /internal/performers/sync` и `GET /internal/performers/by-person/{person_id}` требуют только `X-Service-Token` и не маршрутизируются через API host. Internal endpoints `/internal/shifts` и `/internal/shifts/auto-close-unfilled` требуют `X-Service-Token` со значением `OMS5_INTERNAL_SERVICE_SECRET`. Service-token guards не используют пользовательский JWT и проверяются отдельно.

## Статусы смены

```text
A00_DRAFT       Создание
A10_CONFIRM     Подтверждение
A20_SOURCING    Подбор исполнителя
A30_CHOICE      Ожидание начала смены
A40_EXECUTION   Исполнение
A50_VERIFY      Проверка / подтверждение табеля
A60_SETTLE      Оплата
A70_CONFIRM     Закрывающие документы
A80_CLOSED      Закрыта
A90_ARCHIVE     Архив
```

История переходов хранится в `ShiftStatusHistory`.

Разрешенные переходы:

```text
A00_DRAFT -> A10_CONFIRM
A10_CONFIRM -> A20_SOURCING
A20_SOURCING -> A30_CHOICE
A20_SOURCING -> A80_CLOSED
A30_CHOICE -> A20_SOURCING
A30_CHOICE -> A40_EXECUTION
A30_CHOICE -> A80_CLOSED
A40_EXECUTION -> A50_VERIFY
A50_VERIFY -> A60_SETTLE
A50_VERIFY -> A80_CLOSED
A60_SETTLE -> A70_CONFIRM
A70_CONFIRM -> A80_CLOSED
A80_CLOSED -> A90_ARCHIVE
```

Для `A80_CLOSED` используются `close_reason`: `paid`, `canceled`, `failed`, `deleted`.

Для неуспешного закрытия используются `failure_reason`: `absence`, `no_performer_found`, `client_rejected`, `timesheet_invalid`, `manual_admin_decision`.

## Reporting period

Отчетный период считается по `shift.starts_at`. Дата закрытия отчетного периода - конец 10-го числа месяца, следующего за месяцем `shift.starts_at`.

Если отчетный период уже закрыт, создание смены задним числом отклоняется с `409 reporting_period_closed`.

Для незаполненных смен в статусе `A20_SOURCING` есть internal endpoint авто-закрытия:

```http
POST /internal/shifts/auto-close-unfilled
```

Он переводит подходящие смены в `A80_CLOSED` с `close_reason=failed`, `failure_reason=no_performer_found`, `auto_closed=true`.

Для отчетов OMS3 есть read-only internal endpoint выборки смен по `starts_at`:

```http
GET /internal/shifts?startsAtFrom=2026-10-01T00:00:00Z&startsAtTo=2026-10-31T23:59:59Z
```

Endpoint возвращает смены внутри периода, отсортированные по `starts_at`, затем по `id`, и не публикует Kafka events.

## Offers

Одна смена имеет одного назначенного исполнителя. Предлагать смену можно нескольким исполнителям через offer campaign.

MVP-правило выбора исполнителя:

```text
first accepted wins
```

Правила public token endpoints:

- `GET /public/shift-offers/{token}` только показывает данные.
- `POST /public/shift-offers/{token}/viewed` логирует каждый просмотр, даже если offer уже недоступен.
- `POST /public/shift-offers/{token}/accept` является transactional command в рамках текущей реализации.
- Если смена уже занята, второй исполнитель получает `409 offer_lost`.
- `POST /public/shift-offers/{token}/decline` публикует событие отказа.

## Интеграция Kafka и RabbitMQ

OMS5 принимает people.performer.v1 и обновляет локальную проекцию исполнителя.

Факты operations.shift.assigned и operations.shift.completed публикуются в operations.performer.v1 через транзакционный outbox PostgreSQL с ключом Kafka person_id. Фоновый publisher повторяет отправку после ошибки.

OMS5 публикует operations.shift.status_changed напрямую после транзакции смены, с ключом shift_id и без outbox. OMS3 и OMS4 читают событие в независимых группах потребителей.

Остальные события OMS5 идут в отдельные топики с именами, совпадающими с event_type.

RabbitMQ передает фоновые команды. OMS5 не выполняет email- и report-задачи.

## API

### Health check

```http
GET /health
```

### Создать клиента

```http
POST /clients
Content-Type: application/json
```

Тело запроса:

```json
{
  "name": "ООО Клиент",
  "external_id": "CLIENT-0001"
}
```

### Создать смену

```http
POST /shifts
Content-Type: application/json
```

Тело запроса:

```json
{
  "client_id": "client-uuid",
  "starts_at": "2026-01-20T09:00:00Z",
  "ends_at": "2026-01-20T18:00:00Z",
  "location": "Москва"
}
```

Созданная смена получает статус:

```text
A00_DRAFT
```

### Перевести смену в новый статус

```http
POST /shifts/{shiftId}/transition
Content-Type: application/json
```

```json
{
  "new_status": "A10_CONFIRM",
  "reason": "confirmed by manager",
  "actor_user_id": "user-uuid"
}
```

### Синхронизировать исполнителя

OMS5 получает профиль из topic people.performer.v1. POST /internal/performers/sync оставлен для внутренней синхронизации.

Пример тела:

```json
{
  "person_id": "1042",
  "display_name": "Иванов Иван",
  "status": "active",
  "source_version": 1,
  "engagement_type": "self_employed",
  "engagement_type_validation_status": "verified",
  "funnel_stage": "PERFORMER_READY_FOOD",
  "medical_book_status": "food",
  "completed_shifts_count": 0
}
```

Поля проекции nullable для старых записей. Внутреннее чтение по person_id доступно через `GET /internal/performers/by-person/{person_id}` и требует только `X-Service-Token` со значением `OMS2_SERVICE_SECRET`. Публичное чтение `GET /v1/performers/{performerId}` требует одновременно пользовательский Bearer JWT и `X-Service-Token`.

```http
GET /internal/performers/by-person/{person_id}
X-Service-Token: service token

GET /v1/performers/{performer_id}
Authorization: Bearer user JWT
X-Service-Token: service token
```

### Создать кампанию предложений смены

Смена должна быть в статусе `A20_SOURCING`.

```http
POST /shifts/{shiftId}/offer-campaigns
Content-Type: application/json
```

```json
{
  "performer_ids": ["performer-uuid-1", "performer-uuid-2"]
}
```

Ответ кампании содержит `token` и относительный `public_url` вида `/public/shift-offers/{token}`. Правило MVP:

```text
first accepted wins
```

### Public offer endpoints

```http
GET /public/shift-offers/{token}
POST /public/shift-offers/{token}/viewed
POST /public/shift-offers/{token}/accept
POST /public/shift-offers/{token}/decline
```

Accept возвращает снимок assignment.engagement_type. Публичный ответ не содержит token_hash и responded_at.

### Создать табельную запись

```http
POST /timesheets
Content-Type: application/json
```

Тело запроса:

```json
{
  "performer_id": "performer-uuid",
  "shift_id": "shift-uuid",
  "work_date": "2026-01-20",
  "hours": 8
}
```

### Получить смены для internal отчетов

```http
GET /internal/shifts?startsAtFrom=2026-10-01T00:00:00Z&startsAtTo=2026-10-31T23:59:59Z
```

Ответ:

```json
[
  {
    "id": "shift-uuid",
    "client_id": "client-uuid",
    "starts_at": "2026-10-05T09:00:00Z",
    "ends_at": "2026-10-05T18:00:00Z",
    "status": "A30_CHOICE",
    "location": "Москва",
    "assigned_performer_id": null,
    "close_reason": null,
    "failure_reason": null,
    "created_at": "2026-10-01T12:00:00Z",
    "updated_at": "2026-10-05T12:00:00Z"
  }
]
```

### Получить сводку

```http
GET /operations/summary
```

Ответ:

```json
{
  "clients": 1,
  "performers": 1,
  "shifts": 1,
  "offerCampaigns": 1,
  "offers": 2,
  "assignments": 1,
  "timesheets": 1
}
```

Через Gateway сводка доступна по `http://ops.oms.test/v1/operations/summary`.

## Оплата, прайс-листы и каталог смен

Смена хранит `publish_at`, требования `required_engagement_type` / `required_medical_book_status`, ставку `pay_rate`, валюту `pay_currency` (только `RUB`), единицу `pay_unit` (`shift` или `hour`), ссылку `rate_line_id`, описание `description`, контакт `on_site_contact` и счётчик `version`. При создании смены оператор передаёт либо `rate_line_id`, либо явные `pay_rate`/`pay_unit`; одновременная передача возвращает `422 rate_source_conflict`. Ставка из строки прайс-листа копируется в смену, поэтому последующее изменение или архивация карты не меняет уже сохранённые условия.

Расчёт суммы: для `pay_unit=shift` итог равен ставке, для `pay_unit=hour` итог равен `pay_rate * (ends_at - starts_at)` в часах с округлением `ROUND_HALF_UP` до двух знаков. API отдаёт `pay` строками с двумя знаками: `{"rate": "400.00", "currency": "RUB", "unit": "hour", "total": "3200.00"}`.

Прайс-листы клиента ведутся через операторские маршруты OMS5 (через gateway — `/v1/operations/...`):

- `POST /operations/rate-cards` — создать карту в статусе `draft`;
- `PATCH /operations/rate-cards/{card_id}` — изменить карту и перевести её в `active` или `archived`; у клиента может быть только одна активная карта, конфликт возвращает `409 active_rate_card_exists`;
- `PUT /operations/rate-cards/{card_id}/lines` — upsert строки ставки по паре `engagement_type + pay_unit`; архивированная карта возвращает `409 rate_card_archived`, неверная ставка — `422 invalid_rate`;
- `PATCH /operations/settings` — изменить глобальную настройку `cancellation_deadline_hours` (целое от 1 до 720, по умолчанию 24; ошибка — `422 invalid_setting`).

Опубликованная смена `A20_SOURCING` (`publish_at IS NOT NULL AND publish_at <= now()`) доступна исполнителю в каталоге через performer JWT:

```http
GET /shifts/available?starts_at_from=...&starts_at_to=...&city=...&country_code=...&client_id=...&engagement_type=...&medical_book_status=...&min_rate=...&eligible_only=true&cursor=...&limit=20
GET /shifts/{shift_id}
```

Каталог поддерживает фильтры, keyset-пагинацию по `(starts_at, shift_id)` с непрозрачным подписанным `X-Next-Cursor`, расчёт допуска единой функцией `app/eligibility.py:evaluate_performer_eligibility`, активный оффер исполнителя, признак собственной брони и текущий дедлайн отмены. Деталь дополнительно содержит `description`, `on_site_contact`, `cancellation_policy` и `booking`. Смена не из `A20_SOURCING` или неопубликованная отдаётся только владельцу активной брони, остальным — `404 shift_not_found`. Коды причин допуска: `profile_incomplete`, `documents_pending`, `documents_rejected`, `engagement_type_not_verified`, `medical_book_missing`, `account_blocked`, `rating_blocked`.

Проекция `performers` расширена полями `rating`, `booking_blocked`, `block_reason`, `documents_status`; `PerformerSync` и консьюмер `people.performer.v1` обновляют эти поля, если они присутствуют в payload, и сохраняют прежние значения при их отсутствии.

Метрики Prometheus доступны на `GET /metrics`: `oms5_catalog_requests_total{result}`, `oms5_catalog_query_duration_seconds`, `oms5_rate_card_changes_total`, `oms5_settings_updates_total`.

## PostgreSQL

Операционное состояние OMS5 хранится в PostgreSQL. При старте приложения выполняется идемпотентная миграция:

```text
app/migrations/001_create_operational_state.sql
app/migrations/002_performer_funnel_and_outbox.sql
app/migrations/003_pay_rate_cards_and_catalog.sql
app/migrations/004_booking_offers_and_outbox.sql
app/migrations/005_booking_history_and_rating_projection.sql
```

Подключение задается переменной `DATABASE_URL`. В Kubernetes она передается через Secret. Для локального запуска:

```powershell
$env:DATABASE_URL = "postgresql://oms5:oms5@localhost:5435/oms5"
uvicorn app.main:app --host 0.0.0.0 --port 8005
```

Принятие предложения выполняется в транзакции PostgreSQL с блокировкой строки смены. Это обеспечивает правило `first accepted wins` при запросах из разных экземпляров OMS5. При недоступности PostgreSQL in-memory fallback не используется.

## Kafka events

- `operations.client_created` - создан клиент.
- `operations.performer.created` - создана projection исполнителя.
- `operations.performer.updated` - обновлена projection исполнителя.
- `operations.shift.created` - создана смена.
- `operations.shift.status_changed` - смена перешла в новый статус.
- `operations.shift.offer_campaign_created` - создана кампания предложений.
- `operations.shift.offer_sent` - предложение отправлено исполнителю.
- `operations.shift.offer_viewed` - предложение просмотрено.
- `operations.shift.offer_declined` - исполнитель отказался.
- `operations.shift.offer_won` - предложение победило.
- `operations.shift.offer_lost` - предложение проиграло, смена уже занята.
- `operations.shift.performer_assigned` - legacy-событие назначения, сохранено для совместимости.
- `operations.shift.assigned` и `operations.shift.completed` - event_type values in topic `operations.performer.v1`, ключ — `person_id`.
- `operations.timesheet.submitted` - табель отправлен.
- `operations.shift.closed` - смена закрыта.

Consumer-ы есть только у `operations.shift.status_changed`, `operations.performer.v1` и его event_type `operations.shift.assigned`/`operations.shift.completed`; у остальных событий `operations.*` consumer-ов сейчас нет.

### `operations.shift.status_changed`

`OMS5` публикует событие после каждого успешного валидного перехода статуса смены. Kafka key сообщения: `shift_id`.

```json
{
  "event_id": "uuid",
  "event_type": "operations.shift.status_changed",
  "schema_version": 1,
  "occurred_at": "2026-10-05T12:00:00Z",
  "correlation_id": "uuid",
  "producer": "OMS5",
  "shift_id": "uuid",
  "previous_status": "A20_SOURCING",
  "new_status": "A30_CHOICE",
  "reason": "performer_assigned"
}
```

Consumer-ы должны выполнять идемпотентность по `event_id`. `OMS3` помечает report cache смены как stale. `OMS4` принимает решение о необходимости уведомления.

## Переменные окружения

| Переменная | Значение по умолчанию | Назначение |
| --- | --- | --- |
| `SERVICE_NAME` | `OMS5` | Имя сервиса |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka.oms.svc.cluster.local:9092` | Kafka bootstrap servers |
| `DATABASE_URL` | `postgresql://oms5:oms5@oms5-postgres:5432/oms5` | PostgreSQL connection string; в Kubernetes передается через Secret |
| `OMS1_AUTH_BASE_URL` | `http://oms1.oms.svc.cluster.local` | Базовый URL OMS1; из него строится JWKS URL, если не задан `OMS1_JWKS_URL` |
| `OMS1_JWKS_URL` | `<OMS1_AUTH_BASE_URL>/.well-known/jwks.json` | JWKS endpoint OMS1 для локальной проверки RS256 user JWT |
| `JWT_ISSUER` | `urn:it-spectr:oms1` | Ожидаемый `iss` пользовательского токена |
| `JWT_AUDIENCE` | `oms-api` | Ожидаемый `aud` пользовательского токена |
| `JWKS_CACHE_TTL_SECONDS` | `300` | Срок кэширования public keys OMS1 |
| `OMS5_INTERNAL_SERVICE_SECRET` | _нет_ | Секрет для `X-Service-Token` на `/internal/shifts` и `/internal/shifts/auto-close-unfilled` |
| `ENABLE_FUNNEL_OUTBOX` | `true` | Включает фоновый publisher; `0`, `false` и `no` отключают его |
| `FUNNEL_OUTBOX_BATCH_SIZE` | `100` | Размер пакета outbox |
| `FUNNEL_OUTBOX_POLL_INTERVAL` | `1.0` | Интервал опроса outbox в секундах |
| `ENABLE_PERSON_CONSUMER` | `true` | Включает Kafka-консьюмер `people.performer.v1`; `0`, `false` и `no` отключают его |
| `ENABLE_RATING_CONSUMER` | `true` | Включает Kafka-консьюмер `people.performer.rating.v1`; `0`, `false` и `no` отключают его |
| `ENABLE_OFFER_SWEEP` | `true` | Включает фоновый sweep просроченных офферов; `0`, `false` и `no` отключают его |
| `RATING_PROJECTION_GROUP_ID` | `oms5.rating-projection` | Kafka group консьюмера `people.performer.rating.v1` |
| `PERSON_CONSUMER_MAX_ATTEMPTS` | `5` | Лимит попыток обработки события person до фиксации в `person_event_failed` |
| `OFFER_SWEEP_INTERVAL_SECONDS` | `60` | Интервал фонового sweep просроченных офферов |
| `OFFER_SWEEP_BATCH_SIZE` | `100` | Размер пачки sweep офферов |
| `BOOKING_HISTORY_MAX_RANGE_DAYS` | `366` | Максимальный диапазон `starts_at_from`/`starts_at_to` в истории броней |
| `OFFER_LINK_BASE_URL` | `https://pwa.oms.test/shift-offers#` | Базовый адрес страницы PWA для capability URL; значение должно заканчиваться на `#` |

`k8s/configmap.yaml` содержит значение kind. Для staging и production отдельно лежат overlays, которые отличаются от базового ConfigMap только значением `OFFER_LINK_BASE_URL`:

| Среда | ConfigMap | `OFFER_LINK_BASE_URL` | Итоговая capability-ссылка |
| --- | --- | --- | --- |
| kind | `k8s/configmap.yaml` | `https://pwa.oms.test/shift-offers#` | `https://pwa.oms.test/shift-offers#/v1/shift-offers/{token}` |
| staging | `k8s/overlays/staging/configmap.yaml` | `https://pwa.stg.oms.it-spectr.com/shift-offers#` | `https://pwa.stg.oms.it-spectr.com/shift-offers#/v1/shift-offers/{token}` |
| production | `k8s/overlays/production/configmap.yaml` | `https://pwa.oms.it-spectr.com/shift-offers#` | `https://pwa.oms.it-spectr.com/shift-offers#/v1/shift-offers/{token}` |

OMS5 не меняет генератор: он добавляет к `OFFER_LINK_BASE_URL` путь `/v1/shift-offers/{token}`, поэтому base URL заканчивается на `#`, а `token` остаётся во fragment и не отправляется в HTTP-запросе документа. Для staging и production применяйте соответствующий overlay ConfigMap вместо базового: `kubectl apply -f k8s/overlays/staging/configmap.yaml` или `kubectl apply -f k8s/overlays/production/configmap.yaml`. `OFFER_LINK_BASE_URL` OMS4 остаётся на API origin и этой задачей не меняется.

## Локальный запуск

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
uvicorn app.main:app --reload --host 0.0.0.0 --port 8005
```

Встроенный Swagger UI FastAPI для OMS5:

```text
http://localhost:8005/docs
```

Это Swagger только текущего сервиса OMS5. Общая Swagger UI страница для единой спецификации `platform/contracts/openapi_oms_microservices.json` запускается отдельно из корня проекта и открывается без `/docs`:

```powershell
docker rm -f oms-swagger-ui 2>$null
docker run -d --rm `
  --name oms-swagger-ui `
  -p 8088:8080 `
  -e SWAGGER_JSON=/spec/platform/contracts/openapi_oms_microservices.json `
  -v "D:/ProjectsDocker/extrawork:/spec" `
  swaggerapi/swagger-ui:v5.17.14
```

```text
http://localhost:8088
```

Через Gateway доступны API и операционный health endpoint `http://ops.oms.test/oms5/health`. Встроенный Swagger UI через Gateway не публикуется; для него используйте port-forward из раздела Kubernetes.

## Docker

```bash
docker build -t oms5:latest .
docker run --rm -p 8005:8000 oms5:latest
```

## Kubernetes

```bash
kubectl apply -f ../platform/k8s/namespace.yaml
kubectl apply -f k8s/
# Для staging/production примените соответствующий overlay ConfigMap вместо k8s/configmap.yaml:
# kubectl apply -f k8s/overlays/staging/configmap.yaml
# kubectl apply -f k8s/overlays/production/configmap.yaml
kubectl -n oms port-forward svc/oms5 8005:80
```

После port-forward встроенный Swagger UI OMS5 доступен по адресу:

```text
http://localhost:8005/docs
```

## Бронирование, отмена, неявка и события офферов

Миграция `app/migrations/004_booking_offers_and_outbox.sql` добавляет снимок оплаты и времени в назначения, exclusion constraint по пересечениям, мьютексы `performer_booking_locks`, идемпотентность запросов, решения по неявке, исправления исхода, `performer_payables`, версии агрегатов и расширенные поля outbox.

Публичные и операторские маршруты:

- `POST /shifts/{shift_id}/bookings` - бронирование из каталога с обязательным `Idempotency-Key`;
- `POST /bookings/{booking_id}/cancel` - отмена брони исполнителем с оценкой своевременности;
- `POST /shifts/{shift_id}/absence-decisions` - подтверждение или отклонение неявки менеджером или администратором;
- `POST /shifts/{shift_id}/outcome-corrections` - исправление исхода закрытой смены администратором;
- `GET /internal/offers/{offer_id}/delivery-link` - выдача capability URL для OMS4 по service JWT со scope `offers:delivery`.

Каталог и приём оффера используют единую транзакционную функцию `assign_shift`: перед транзакцией проверяется `booking-state` OMS2 с кэшем 5 секунд, внутри транзакции выполняются блокировки в порядке `shifts -> performer_booking_locks -> shift_assignments -> shift_offers`, проверяются допуск и пересечения, закрывается кампания и проигравшие офферы получают `lost`.

Закрытие отчётного периода без клиентского табеля выполняется планировщиком `python -m app.absence_close` (CronJob `k8s/cronjob-absence-close.yaml`, ежедневно в 00:15 UTC). Смена закрывается с `failure_reason=client_timesheet_missing`, назначение остаётся `completed`, создаётся `performer_payables` со статусом `owed`, а в OMS2 уходит завершённая смена без штрафа.

События `operations.offer.*` и `operations.shift.*` пишутся в `operations_outbox` в той же транзакции, что и изменение состояния. Публикация идёт с учётом `aggregate_version` и порядка версий в пределах агрегата, лидером через advisory lock и с ограничением попыток `OUTBOX_MAX_ATTEMPTS`; после исчерпания попыток строка помечается `dead=true`. Топики: `operations.offer.v1` (ключ `offer_id`), `operations.shift.v1` (ключ `shift_id`), `operations.performer.v1` (ключ `person_id`, сохранённые funnel-факты OMS2).

Дополнительные настройки: `OUTBOX_BATCH_SIZE=100`, `OUTBOX_MAX_ATTEMPTS=10`, `OUTBOX_POLL_INTERVAL=1.0`, `OMS2_INTERNAL_BASE_URL`, `OMS1_AUTH_BASE_URL`, `OFFER_URL_ENCRYPTION_KEY` (Secret, AES-GCM), `OFFER_URL_RETENTION_DAYS=7`. Приложение и планировщик завершают текущую пачку по SIGTERM, закрывают producer/consumer и не начинают новую работу; в Kubernetes заданы `terminationGracePeriodSeconds` и `preStop`.

## История броней, проекция рейтинга, sweep офферов и отчёт по payable

Миграция `app/migrations/005_booking_history_and_rating_projection.sql` создаёт таблицы `booking_events` и `person_event_failed`, а также индексы для истории и отчётного join `performer_payables`.

История броней доступна исполнителю по JWT:

```http
GET /v1/bookings?status=booked,completed&starts_at_from=...&starts_at_to=...&cursor=...&limit=20&order=desc
GET /v1/bookings/{booking_id}
```

Список поддерживает повторяемый или переданный через запятую `status`, период не длиннее `BOOKING_HISTORY_MAX_RANGE_DAYS` дней, keyset-курсор по `(starts_at, assignment.id)` и возвращает `X-Next-Cursor` при наличии следующей страницы. Элемент содержит снапшот оплаты назначения, клиента, локацию, табель, `rating_status`, `rating_delta` и статус брони. Деталь возвращает также `shift` с `description`/`on_site_contact` и timeline `events[]` (`booked`, `started`, `completed`, `cancelled`); рейтинговые события в `events[]` не выводятся. Чужая или несуществующая бронь возвращает `404 booking_not_found`.

`booking_events` заполняется в транзакциях бронирования, старта, завершения, отмены, неявки и исправления исхода. `rating_pending` создаётся с тем же `source_event_id`, что и `event_id` соответствующего события `operations.shift.*` в outbox. Консьюмер `RatingProjectionConsumer` (`app/rating_projection_consumer.py`, группа `RATING_PROJECTION_GROUP_ID`) читает `people.performer.rating.v1`; для новой группы существующий топик стартует с конца (`latest`), чтобы не переигрывать рейтинговые события до релиза, а отсутствующий топик — с начала (`earliest`), чтобы не потерять первые события. Консьюмер идемпотентно записывает `rating_applied` по `rating_event_id` и `source_event_id` и обновляет проекцию `rating_status`/`rating_delta`. Контрактные ошибки, отсутствие pending или назначения фиксируются в `person_event_failed` с алертом; ошибки БД повторяются ограниченное число раз.

Проекция `performers` обновляет `rating`, `booking_blocked`, `block_reason`, `documents_status` из `people.performer.v1` и `/internal/performers/sync`, сохраняя значения при отсутствии полей. `booking_blocked=true` исключает исполнителя из допуска каталога и кампаний, но не блокирует вход, историю и просмотр офферов. Консьюмер `oms5.people.performer` делает ограниченное число попыток `PERSON_CONSUMER_MAX_ATTEMPTS`, затем фиксирует проблемное событие в `person_event_failed`, продвигает offset и продолжает партицию.

Фоновый sweep (`app/offer_sweep.py`) под advisory lock переводит просроченные офферы `sent`/`viewed` в `expired` пачками `OFFER_SWEEP_BATCH_SIZE` с интервалом `OFFER_SWEEP_INTERVAL_SECONDS`, увеличивает `shift_offers.version`, пишет `operations.offer.lost` с `reason=expired` в `operations.offer.v1` и закрывает кампании без активных офферов. Статус смены не меняется; закрытые офферы и повторный sweep события не дублируют.

`GET /internal/shifts` дополнительно возвращает `assigned_person_id`, `assigned_display_name`, `payable_id`, `payable_amount`, `payable_currency`, `payable_status`, `payable_reason`; при отсутствии payable поля равны `null`, смена остаётся в выдаче. Смены с `failure_reason=client_timesheet_missing` сохраняют исполнителя и `payable_status=owed`.

Настройки: `RATING_PROJECTION_GROUP_ID=oms5.rating-projection`, `PERSON_CONSUMER_MAX_ATTEMPTS=5`, `OFFER_SWEEP_INTERVAL_SECONDS=60`, `OFFER_SWEEP_BATCH_SIZE=100`, `BOOKING_HISTORY_MAX_RANGE_DAYS=366`. Метрики: `oms5_rating_projection_total{result}`, `oms5_person_consumer_failed_total`, `oms5_offer_sweep_total{result}`, `oms5_offer_sweep_expired_total`, `oms5_booking_history_requests_total{result}`.
