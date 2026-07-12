# TrackFlow — event-driven трекинг грузов

Демонстрационный проект под вакансию **Senior Go Developer** (логистическая
платформа CargoFlow). Тестового задания не было, поэтому проект придуман так,
чтобы каждая позиция стека вакансии работала по назначению, а не для галочки:
микросервисы на Go, PostgreSQL, Redis, NATS (JetStream), gRPC, REST, Docker,
CI/CD и осознанные решения по распределённым системам.

Суть: события трекинга (сканы курьеров, ворота хабов) льются с высокой
частотой в gRPC-ингест, проходят через брокер и идемпотентно материализуются
в статус груза, который клиенты читают через REST с Redis-кешем на горячем
пути.

```mermaid
flowchart LR
    D[Курьерские устройства / сканеры] -- gRPC :8131 --> I[ingest]
    I -- "publish (Nats-Msg-Id)" --> N[(NATS JetStream)]
    N -- "pull, батчи" --> C[consumer]
    subgraph T [tracker]
        C --> A[REST API :8130]
    end
    C -- "TX: события + статус" --> P[(PostgreSQL)]
    C -- "инвалидация" --> R[(Redis)]
    A -- cache-aside --> R
    A --> P
    U[Клиенты] -- REST --> A
```

Два сервиса, потому что у домена ровно один настоящий шов: write-path
(приём фактов) и read/materialize-path (состояние и история). Третий сервис
был бы декорацией.

## Гарантии доставки

| Слой | Механизм | Что закрывает |
|---|---|---|
| Producer → брокер | `Nats-Msg-Id` = `event_id`, окно дедупликации 2 мин | ретраи клиента и ingest |
| Брокер → consumer | at-least-once, ack только после коммита транзакции | падение consumer между apply и ack |
| Consumer → БД | `UNIQUE (event_id)` + `ON CONFLICT DO NOTHING` | повторная доставка за пределами окна |
| Порядок | сортировка батча по `occurred_at`, поздние события не двигают статус назад | out-of-order и гонки устройств |
| Некорректные переходы | конечный автомат в домене; событие записывается в историю с `applied=false` | аудит без порчи статуса |

Итого: at-least-once доставка + идемпотентное применение = эффективно
exactly-once материализация статуса.

## Стек (версии проверены на дату разработки)

| Компонент | Версия |
|---|---|
| Go | 1.26 |
| PostgreSQL | 18 |
| Redis | 8 |
| NATS Server (JetStream) | 2.14 |
| golangci-lint | v2.12.2 |
| buf | v1.71.0 |

Библиотеки: chi (REST), pgx/v5 (PostgreSQL), nats.go/jetstream,
go-redis/v9, goose (миграции, embedded), testify, prometheus/client_golang.

## Запуск

Нужны только Docker (compose v2) и git — никаких локальных Go/psql/protoc.

```bash
git clone <repo> && cd trackflow
docker compose up -d
```

Всё. Миграции применяются на старте tracker автоматически. Порты наружу:

- REST API — http://localhost:8130
- gRPC ingest — localhost:8131 (с reflection, удобно смотреть grpcurl-ом)

`.env` не обязателен: у compose безопасные дефолты (`.env.example` — если
нужно переопределить порты/логин БД).

### Попробовать руками

```bash
# 1. Зарегистрировать груз
curl -s -X POST http://localhost:8130/api/v1/shipments \
  -H 'Content-Type: application/json' \
  -d '{"origin":"Moscow","destination":"Kazan"}'
# → {"tracking_number":"CF...", "status":"REGISTERED", ...}

# 2. Отправить событие через gRPC (grpcurl в контейнере, сеть compose)
docker run --rm --network trackflow_default fullstorydev/grpcurl \
  -plaintext -d '{"events":[{"event_id":"11111111-1111-4111-8111-111111111111",
    "tracking_number":"<CF...>","type":"EVENT_TYPE_PICKED_UP",
    "occurred_at":"2026-07-12T10:00:00Z"}]}' \
  ingest:9090 cargoflow.tracking.v1.TrackingIngestService/PublishEvents

# 3. Статус обновился асинхронно (обычно < 0.5 c)
curl -s http://localhost:8130/api/v1/shipments/<CF...>
curl -s http://localhost:8130/api/v1/shipments/<CF...>/events
```

REST-контракт: [docs/openapi.yaml](docs/openapi.yaml). gRPC-контракт:
[api/proto/cargoflow/tracking/v1/tracking.proto](api/proto/cargoflow/tracking/v1/tracking.proto).

## Тесты и качество

```bash
make test              # unit, с race detector
make test-integration  # против реальных postgres/redis/nats из compose
make test-e2e          # полный путь: REST -> gRPC -> JetStream -> consumer -> REST
make lint              # golangci-lint (gosec, gocritic, misspell, ...)
make cover             # покрытие unit + integration
```

Пирамида: много unit-тестов на домен и обработчики (state machine, валидация,
маппинг ошибок, ack/nak/poison-логика consumer), интеграционные — на
репозиторий, идемпотентность батчей и кеш (включая сценарий «Redis лёг —
читаем из БД»), четыре e2e — на публичные интерфейсы всего стека. CI
(`.github/workflows/ci.yml`) гоняет то же самое в тех же контейнерах + `gofmt`,
`go vet`, `govulncheck`.

## Производительность

Замер на ноутбуке (Docker Desktop, Windows): `make loadgen` — 10 000 событий
по 200+ грузам, батчи по 100, 8 воркеров:

- **~1 100–1 200 событий/с** принимает ingest (валидация + publish с дедупом);
- consumer забирает пачками до 128 сообщений и применяет батч **одной
  транзакцией**: события — одним `INSERT ... SELECT unnest(...)`, статусы —
  `UPDATE` по заблокированным `FOR UPDATE` строкам;
- 8 воркеров loadgen сознательно публикуют события каждого груза вразнобой —
  часть фактов consumer фиксирует как `out_of_order`/`invalid_transition`
  (видно в метриках): статус не регрессирует даже под хаотичной нагрузкой,
  при этом каждый принятый факт остаётся в аудит-истории;
- горячий `GET /shipments/{tn}` идёт из Redis (cache-aside, TTL 5 мин +
  точечная инвалидация из consumer после каждого коммита).

Образы: ingest — 28 MB, tracker — 41 MB (multi-stage, distroless static,
non-root, статический бинарь).

## Наблюдаемость

У каждого сервиса отдельный админ-порт (не публикуется наружу): `/healthz`
(liveness, его же дергает Docker HEALTHCHECK через сам бинарь — в distroless
нет curl), `/readyz` (проверка PostgreSQL/Redis/NATS), `/metrics` (Prometheus):

- `trackflow_ingest_events_total{result}` — принято/отклонено на входе;
- `trackflow_consumer_events_total{outcome}` — applied / duplicate /
  out_of_order / invalid_transition / unknown_shipment / poison;
- `trackflow_consumer_batch_apply_seconds` — латентность применения батча;
- `trackflow_cache_requests_total{result}` — hit / miss / invalidated / error.

Логи — структурированный JSON (slog) с request id в REST-слое. Graceful
shutdown везде: HTTP-серверы дренируются, gRPC — GracefulStop с таймаутом,
consumer дорабатывает текущий батч; ack строго после коммита.

## Структура

```
api/proto/            gRPC-контракт (buf lint clean; generated код закоммичен)
cmd/ingest            main write-path сервиса
cmd/tracker           main read-path сервиса (REST + consumer)
cmd/loadgen           генератор нагрузки для демонстрации
internal/domain       чистый домен: state machine, события, валидация
internal/eventstream  общий контракт producer/consumer: стрим, кодек, дедуп
internal/ingest       gRPC-сервер + JetStream publisher
internal/tracker      api (REST), app (use cases), storage (pgx + goose),
                      consumer (pull-батчи), cache (Redis-декоратор)
docs/                 openapi.yaml, DECISIONS.md (журнал решений)
```

Паттерны по делу: **Repository** (шов персистентности, подменяется фейком в
unit-тестах), **Decorator** (кеш поверх репозитория — включается/выключается
без правки сервиса), **State** (машина статусов груза). Ошибки домена —
типизированные, в HTTP превращаются ровно в одном месте; единый конверт
ошибок задокументирован в OpenAPI.

## Ключевые решения

Полный журнал с обоснованиями — [docs/DECISIONS.md](docs/DECISIONS.md).
Самое важное:

- **NATS JetStream, а не Kafka** (вакансия допускает оба): те же семантики
  at-least-once/durable consumers, но стек поднимается секундами — ревьюеру
  важнее один рабочий `docker compose up`, чем гигабайт Kafka. Принципы
  переносимы 1:1.
- **Два сервиса, не шесть**: у домена один естественный шов.
- **Outbox не нужен by design**: ingest не пишет в БД, поэтому классической
  проблемы «БД + брокер атомарно» здесь нет.
- **События неудаляемы**: невалидные переходы и опоздавшие сканы попадают в
  историю с `applied=false` — аудит полный, статус не портится.
- **Без аутентификации**: оба сервиса — внутренние, за шлюзом платформы
  (зафиксировано как допущение).

## Безопасность

- Параметризованные запросы везде (pgx), никакого SQL-конкатената.
- Валидация на границе (REST DTO + gRPC), лимиты размера тела и батча.
- Внутренние ошибки не утекают клиенту (единый конверт, детали — в лог).
- Контейнеры non-root, distroless (нет шелла), наружу — только два порта.
- `gosec` в линте, `govulncheck` в CI, секретов в репозитории нет
  (`.env` в `.gitignore`, дефолты compose — только для локальной разработки).

## Что бы я улучшил при большем времени

- AuthN/AuthZ: mTLS между сервисами, API-ключи/JWT на REST — сейчас это
  сознательно за скоупом.
- DLQ-стрим для «отравленных» сообщений вместо Term + метрики (сейчас
  poison-сообщения терминируются и считаются).
- OpenTelemetry-трейсинг сквозь gRPC → NATS → consumer (заголовки уже
  пробрасываются брокером).
- Партиционирование `tracking_events` по времени при реальных объёмах;
  read-реплики под историю.
- Rate limiting на REST-регистрации грузов.
- Горизонтальный скейл consumer: субъекты уже разложены по трек-номерам,
  достаточно перейти на consumer-per-subject-filter.
