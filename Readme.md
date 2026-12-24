# Stockio

Stockio — учебный Go-сервис, который получает закрытые свечи через Kafka и отправляет платформе рекомендации `BUY`, `SELL` или `HOLD` по внутридневной стратегии пробоя диапазона после снижения объёма. Платформа использует их в симуляции.

Автор: **Max Burenko**.
Подробности — в [описании проекта](docs/project-description.md). В проекте есть [контекстная схема](docs/diagrams/context.drawio), [крупноузловая компонентная схема](docs/diagrams/components.drawio) и дополнительная C4-схема контейнеров (уровень 2) ([исходник](docs/diagrams/containers.mmd)).

## План работ

Задачи проекта ведутся в [GitHub Issues](https://github.com/Team-ReBOOT-Academy/Stockio/issues).

- [x] Настроить регистрацию, heartbeat, чтение свечей, отправку рекомендаций и `/health`.
- [x] Задание 4. Реализовать Volume Dry-Up Release и покрыть основные решения модульными тестами.
- [x] Задание 5. Сохранять состояние и Kafka offsets в PostgreSQL, проверять перезапуск сервиса и повторную доставку свечи интеграционным тестом.
- [ ] Настроить GitHub Actions для тестирования и сборки.
- [ ] Проверить восстановление после перезапуска брокера интеграционным сценарием.

## Требования

- Go 1.23 или новее для локального запуска и тестов.
- Docker и Docker Compose для запуска сервиса, PostgreSQL и интеграционного окружения.
- Для подключения к учебной платформе нужны Kafka-логин и пароль, назначенный `CANDLE_TOPIC` и учебный `GROUP_ID`.

## Настройка

При первой настройке скопируйте `.env.example` в `.env` и заполните значения, выданные платформой и преподавателем. Файл `.env` исключён из Git и контекста сборки Docker.

`KAFKA_USERNAME` — ключ/логин Kafka, `KAFKA_PASSWORD` — секрет/пароль Kafka. В `ACCOUNT_SECRET_KEY` указывается именно ключ, совпадающий с логином, а не пароль. `GROUP_ID` — учебная группа; `KAFKA_GROUP_ID` — отдельный уникальный технический Kafka group ID. У каждого студента должен быть свой `KAFKA_GROUP_ID`.

`ACCOUNT_ID`, `ACCOUNT_NAME`, `GROUP_ID`, `STRATEGY_ID`, `STRATEGY_NAME` и `SERVICE_NAME` отправляются в запросе регистрации. Сохраняйте эти идентификаторы при следующих запусках: повторный запрос отправляет тот же `ACCOUNT_ID`, а не генерирует нового студента. `CANDLE_TOPIC` нужно согласовать с преподавателем: он должен соответствовать потоку, назначенному портфелю платформой. Изменение подписки сервиса само по себе не меняет тему портфеля.

По умолчанию `KAFKA_BROKERS=omsu.7bits.it:9094`. Соединение использует `SASL_SSL` и `SCRAM-SHA-256`. Служебные топики можно переопределить переменными из `.env.example`.

Для PostgreSQL в Compose используются `POSTGRES_DB`, `POSTGRES_USER` и `POSTGRES_PASSWORD`. Контейнер сервиса подключается к `postgres:5432`, а с хоста база доступна через `127.0.0.1:15432`.

## Запуск локально

Запустите PostgreSQL, загрузите окружение и запустите Go-сервис с хоста:

```bash
docker compose up -d --wait postgres
set -a
source .env
set +a
export DATABASE_URL='postgres://stockio:stockio-local@127.0.0.1:15432/stockio?sslmode=disable'
go run ./cmd/server
```

В примере `DATABASE_URL` использует параметры из `.env.example`. Если поменяли имя базы, пользователя или пароль, укажите новые значения в URL.

## Запуск в Docker

В корне проекта:

```bash
docker compose up --build -d
```

Compose запускает PostgreSQL и ждёт его готовности перед запуском сервиса. Чтобы посмотреть последние сообщения и следить за новыми, выполните:

```bash
docker compose logs -f --tail=100 volume-dry-up-release
```

Для отдельной сборки:

```bash
docker compose build volume-dry-up-release
```

Остановить сервис и базу можно командой `docker compose down`. Данные PostgreSQL сохраняются в томе `strategy-postgres-data`. Команда `docker compose down -v` удаляет этот том вместе с историей и offsets.

## Регистрация и обмен Kafka

1. Клиент готовит позиции чтения для свечей и результатов, затем начинает ждать ответы в `account.registration.result`.
2. Он публикует `account.registration.request` и ждёт свой ответ `REGISTERED`, связанный с запросом через `causationId`.
3. После подтверждения сервис начинает читать свечи и публикует heartbeat в `account.service.heartbeat` примерно раз в 5 секунд.
4. Для корректного события `market.candle.closed` из `CANDLE_TOPIC` сервис рассчитывает сигнал и сохраняет рекомендацию для публикации в `strategy.recommendation.created`. Она связана со свечой через `sourceEventId`, `correlationId`, `causationId`, `runId` и `sequenceNumber`.
5. Сервис пишет результат своей рекомендации в лог `received recommendation result`. Поле `status` показывает ответ платформы.

Сообщения используют JSON-конверт версии `1.0`. Kafka-пароль используется при подключении. В логе `published recommendation` видны `signal`, `ticker`, `seq`, `reason` и `metadata`. Прогрев отображается в `reason` как «Прогрев: N из 12 свечей». Для проверки приёма платформой найдите `received recommendation result` с тем же `recommendation_id` и статусом `ACCEPTED`.

Если регистрация прошла, но нет `published recommendation`, проверьте, идёт ли активный прогон и совпадает ли `CANDLE_TOPIC` с назначенной темой портфеля.

Во время работы ошибки чтения Kafka журналируются, и цикл обработки продолжает работать; отдельное пересоздание Kafka-клиента не реализовано. Повторные соединения выполняет franz-go. Восстановление после перезапуска брокера пока не покрыто интеграционной проверкой. Если сбой происходит до подтверждения регистрации, процесс завершается, а Compose применяет политику перезапуска контейнера.

## Стратегия volume-dry-up-release-burenko

Stockio хранит последние 12 пригодных для расчёта свечей отдельно для каждой пары `runId + ticker`. Порядок проверяется по `candleTime`, при смене `tradingDate` окно очищается. Допустимость свечи определяется данными сессии, в том числе в календарные выходные.

Из 12 предыдущих свечей стратегия берёт девять для базового объёма и три для диапазона. Ширина диапазона должна быть не больше 1% от предыдущей цены закрытия. Медианный объём трёх свечей должен быть строго ниже 60% от положительной медианы объёма предыдущих девяти.

Если текущая свеча закрывается выше диапазона, пробой даёт `BUY`, если ниже — `SELL`. Текущий объём должен быть положительным и как минимум вдвое больше медианы объёма последних трёх свечей. При входе стратегия рекомендует один лот с `confidence = 1`. При прогреве и отсутствии сигнала она возвращает `HOLD` с нулевой уверенностью и количеством. Сигнал пробоя возможен с 13-й подходящей свечи.

Для задания 4 используйте `ALLOW_OUTSIDE_SESSION=false`. Входы разрешены в `MAIN_SESSION`, а свечи `MAIN_SESSION_WARMUP` и `OUTSIDE_MAIN_SESSION` могут пополнять окно. Значение `true` разрешает стратегии рекомендовать вход в `OUTSIDE_MAIN_SESSION`. Платформа проверяет допустимость исполнения.

Фаза `FLATTEN` блокирует новые входы и для открытой позиции формирует `metadata.positionEffect = CLOSE` и `metadata.targetPosition = 0`. Противоположный пробой тоже закрывает текущую позицию. Пока стратегия ждёт подтверждения входа, повторный вход блокируется. [Код стратегии](internal/core/domain/volume_breakout.go)

## Состояние стратегии

При запуске Stockio применяет [миграции Goose](internal/adapters/postgres/migrations/) и восстанавливает последний обработанный `sequenceNumber`. Окно свечей и состояние позиции загружаются из PostgreSQL при обработке очередной свечи нужного прогона и тикера.

Для свечей и результатов Kafka сервис после перезапуска продолжает чтение с сохранённого следующего offset каждой партиции. Для партиции без сохранённой позиции сервис начинает с конца и прогревается на новых свечах. Для восстановления сохраняйте том PostgreSQL и значения `ACCOUNT_ID`, `STRATEGY_ID`, `KAFKA_BROKERS`, `KAFKA_GROUP_ID` и `CANDLE_TOPIC`.

Свеча, рекомендация, обновлённое состояние и offset записываются одной транзакцией. Повторная доставка свечи с тем же `sourceEventId` использует уже сохранённую рекомендацию в рамках этой конфигурации.

Отдельная горутина отправляет сохранённые рекомендации, пока сервис продолжает обрабатывать свечи. При повторной отправке сохраняется тот же идентификатор события. Такая отправка возможна, например, если процесс завершился после записи в Kafka, но до отметки о публикации в PostgreSQL.

## Тесты

```bash
go test ./... -count=1
go build ./...
```

Для проверки стратегии из задания 4 и просмотра покрытия:

```bash
go test ./internal/core/domain -run '^Test(VolumeBreakout|NewerPortfolioSnapshot)' -count=1 -v
go test ./... -coverprofile=coverage.out
go tool cover -func=coverage.out
```

Для задания 5 запустите интеграционный тест с отдельными Kafka и PostgreSQL. Он перезапускает сервис посреди прогона, проверяет восстановление окна и offsets двух партиций и убеждается, что повторная доставка свечи не создаёт дубликат рекомендации. Обычный запуск `go test ./...` пропускает этот сценарий, если не заданы обе тестовые переменные окружения.

```bash
docker compose -p stockio-restart-test -f docker-compose.integration.yml up -d --wait
STOCKIO_TEST_KAFKA=127.0.0.1:19092 \
STOCKIO_TEST_DATABASE_URL='postgres://stockio_test:stockio_test@127.0.0.1:25432/stockio_test?sslmode=disable' \
  go test ./internal/adapters/kafka -run TestRestartReplaysMissedCandlesWithoutDuplicateRecommendations -count=1 -v
docker compose -p stockio-restart-test -f docker-compose.integration.yml down
```

## HTTP health

Сервис слушает `HTTP_PORT` (по умолчанию `:8080`). Проверка доступна без авторизации:

```bash
curl http://localhost:8080/health
```

Endpoint возвращает HTTP `200`, `Content-Type: application/json` и поля `status`, `service`, `version`, `components`. Версия — SemVer `1.0.0`, `service` берется из `SERVICE_NAME`. Это базовая проверка HTTP-доступности; статус Kafka не является активной проверкой соединения.

## Структура проекта

```text
cmd/server/                     composition root и жизненный цикл приложения
internal/config/                чтение переменных окружения
internal/core/domain/            модели событий, правила стратегии и состояние позиции
internal/core/ports/             входящие и исходящие контракты ядра
internal/core/usecases/          сценарии регистрации, свечей и health
internal/adapters/postgres/      состояние стратегии, очередь и миграции
internal/adapters/kafka/         реализация событийных портов через franz-go
internal/adapters/http/          HTTP adapter для GET /health
internal/adapters/identity/      генерация UUID
docs/project-description.md      описание архитектуры и поведения
docs/diagrams/                   контекст, компоненты и C4-контейнеры
```
