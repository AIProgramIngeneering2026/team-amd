# Локальная программа обработки геомагнитных данных

## Проблема

Исследователям необходимо получать геомагнитные измерения
обсерваторий, сохранять их происхождение, выполнять обработку
и получать результаты для дальнейшего научного анализа.

Программа предоставляет единый способ получения данных
INTERMAGNET, их локального хранения, обработки и чтения.

## Для кого

Исследователи и аналитики геофизических данных.

## Возможности проекта

- Получение сырых геомагнитных данных из INTERMAGNET HAPI.
- Выбор обсерватории, publication state, cadence, компонент
  и временного периода.
- Создание отдельных Job для импорта и обработки.
- Просмотр состояния и результата Job.
- Защита от повторного выполнения через ключи идемпотентности.
- Сохранение исходных данных и метаданных происхождения.
- Обработка выбранного сырого набора отдельным методом.
- Сохранение обработанного результата без изменения исходного.
- Получение локальных наборов по идентификатору и фильтрам.
- Стабильная пагинация результатов.
- Обработка ошибок запроса, источника и выполнения задания.
- Рекомендации автономного агента по завершённым импортам и ручная фиксация решения оператора.

## Что не входит

- Обучение нейросетей и прогнозирование временных рядов.
- Автоматическое восстановление пропусков.
- Автоматическое удаление необычных измерений.
- Карта и трёхмерная визуализация.
- Регистрация пользователей и разграничение прав доступа.
- Распределённая очередь заданий и удалённые worker.
- Отмена выполняющихся Job.

## Текущее состояние — практика 8

Локальный FastAPI-сервис хранит задания, ключи идемпотентности и наборы
в PostgreSQL или SQLite. Структурированные события связывают входящие запросы
с Job и фоновым исполнением. Liveness и readiness доступны отдельно.
Импорт обращается к INTERMAGNET через заменяемый HTTP-адаптер.
Адаптер проверяет HTTP-ответ и JSON, ограничивает время ожидания и допускает
один повтор при временной ошибке. Import Tool проверяет форму записей по
метаданным. Получение данных происходит до транзакции записи результата.

По умолчанию используется автономный DemoSource. Для импорта из BGS задайте
`AMD_HAPI_BASE_URL=https://imag-data.bgs.ac.uk/GIN_V1/hapi` при запуске приложения.
Processing Tool поддерживает демонстрационный метод `count_records`.

Доменные операции и переходы Job описаны в [архитектуре](docs/architecture.md).
Границы адаптера и правила ошибок приведены в [контракте HAPI](docs/hapi-http-contract.md).

П8 добавляет локальный mock-агент: только рекомендация по завершённому
импорту и отдельное решение оператора. Подтверждение не запускает обработку,
не изменяет Job и не обращается к внешнему источнику. Контракт и политика
сохранения описаны в [контракте агента](docs/p8-agent-contract.md).

## Демонстрация mock-агента (П8)

Запустите в активированном Python-окружении на отдельной SQLite БД
(не требуется API-ключ, сеть или PostgreSQL). Существующая БД не используется.

```bash
P8_TMP="$(mktemp -d)"
AMD_DATABASE_URL= AMD_DB="$P8_TMP/demo.sqlite3" AMD_HAPI_BASE_URL= AMD_BACKGROUND_JOBS=0 \
  python -m uvicorn api.app:app --host 127.0.0.1 --port 8000 --workers 1 --no-access-log
```

В другом терминале, в активированном окружении:

```bash
base=http://127.0.0.1:8000
job=$(curl -fsS -X POST "$base/v1/jobs" \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: p8-demo-1' \
  -d '{"operation":"import","parameters":{"observatoryId":"ARS","publicationState":"quasi-def","cadence":"PT1M","components":"xyzf","timeRange":{"start":"2025-01-25T00:00:00Z","stop":"2025-01-25T00:02:00Z"}}}' \
  | python -c 'import sys,json; print(json.load(sys.stdin)["jobId"])')
curl -fsS "$base/v1/jobs/$job"
curl -fsS "$base/v1/jobs/$job/result"
curl -fsS "$base/v1/jobs/$job/analysis"
proposal=$(curl -fsS -X POST "$base/v1/jobs/$job/analysis" \
  | python -c 'import sys,json; print(json.load(sys.stdin)["proposal"]["proposalId"])')
curl -fsS -X POST "$base/v1/jobs/$job/analysis/$proposal/decision" \
  -H 'Content-Type: application/json' -d '{"choice":"accept","comment":"Проверены параметры импорта."}'
curl -fsS "$base/v1/jobs/$job/analysis"
```

DemoSource возвращает успешный пустой импорт, поэтому рекомендация —
`review_import_parameters`. До явного анализа proposal равен null;
после решения его статус Accepted, а исходный Job остаётся Completed.
В журнале найдите agent.analysis.finished и agent.decision.finished:
разные correlation_id, одинаковые job_id и proposal_id.
Для отказа повторите демонстрацию с новым ключом идемпотентности
и решением reject. Повтор с другим решением для прежнего предложения даёт 409.

Остановите Uvicorn через Ctrl+C. При повторном запуске с той же БД
предложение и решение доступны через GET analysis.

Приёмочные тесты (локально без PostgreSQL серверные тесты пропускаются):

```bash
python -m unittest tests.test_p8_agent tests.test_p8_acceptance -v
AMD_PRINT_P8_EVENTS=1 python -m unittest \
  tests.test_p8_acceptance.TestP8AcceptanceSQLite.test_real_http_source_unchanged_and_safe_linked_events -v
```

CI запускает полный набор через `scripts.run_ci_tests` с реальным PostgreSQL 17:
не допускаются пропущенные тесты и покрытие строк ниже 85%.
Дополнительный Compose job проверяет запуск и восстановление readiness.
См. [тестирование](docs/testing.md).

## Структура проекта

| Путь | Содержание |
|---|---|
| `api/` | FastAPI, HTTP-схемы, контекст запросов, DemoSource и адаптер HAPI |
| `core/` | Job, Registry, Dispatcher, события и интерфейсы Tool, источника и хранения |
| `storage/` | SQLite и PostgreSQL, миграции, общие репозитории и транзакции |
| `tools/` | Импорт, обработка, чтение наборов и mock-агент |
| `tests/` | Модульные, интеграционные и сквозные тесты, HTTP fake и образец BGS |
| `docs/` | Контракты, примеры, тестирование и ADR |
| `scripts/` | Проверка покрытия, перенос данных и Compose-приёмка |
| `Dockerfile`, `compose.yaml` | Воспроизводимый запуск приложения и PostgreSQL |
| `.github/workflows/tests.yml` | CI на Python 3.9 и 3.13 |

## Требования к окружению

- Python 3.9 и 3.13 входят в матрицу CI.
- Для сервиса установите `requirements.txt`. Для тестов и покрытия используйте `requirements-dev.txt`.
- Для сетевых тестов требуется loopback. SQLite работает с временными локальными файлами. Серверные тесты дополнительно используют `AMD_TEST_POSTGRES_DSN`.

## Запуск через Docker Compose

Из чистого клона с работающим Docker Desktop или Docker Engine и Compose:

```bash
docker compose up --build --wait
```

Приложение запускается на `http://127.0.0.1:8000` с PostgreSQL и
фоновыми Job. По умолчанию используется DemoSource. Пример настроек
содержится в `.env.example`. Для пользовательских значений можно создать
локальный `.env`. PostgreSQL использует отдельный постоянный volume и
доступен внутри сети Compose. Контейнер приложения слушает один worker,
а порт API опубликован только на loopback.

```bash
curl -i http://127.0.0.1:8000/health/live
curl -i http://127.0.0.1:8000/health/ready
docker compose logs app
docker compose down
```

Скрипт приёмки создаёт отдельный Compose-проект с тестовой БД, выполняет
демонстрационный импорт и проверяет остановку и восстановление PostgreSQL
без перезапуска приложения. Запуск из чистой копии:

```bash
python3 scripts/check_compose.py
```

Для локальной серверной приёмки миграции и тестов см.
[PostgreSQL и перенос данных](docs/postgres.md). Полный CI включает
PostgreSQL в обеих версиях Python и отдельную проверку Compose.

## Запуск сервиса без Docker

```bash
python -m pip install -r requirements.txt
python -m uvicorn api.app:app --host 127.0.0.1 --port 8000 --workers 1 --no-access-log
```

Swagger: http://127.0.0.1:8000/docs. По умолчанию используется локальная `amd.sqlite3` и явно синтетический пустой источник, а не реальный INTERMAGNET. Не публикуйте сервис в сеть: аутентификации нет.

Переменная `AMD_BACKGROUND_JOBS=1` включает фоновые Job. Каждый запрос
получает собственный `X-Correlation-ID`. Структурированные JSON-события
Job выводятся в stdout. [Диагностика Job](docs/job-observability.md)

## Запуск тестов

Из корня репозитория:

```bash
python -m pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
```

Отдельный [сквозной тест через Uvicorn](docs/testing.md#запуск-и-порог)
запускается командой `python -m unittest tests.test_e2e_http -v`.

### Тесты HAPI

Из корня репозитория после установки `requirements-dev.txt`:

```bash
python -m unittest discover -s tests -p "test_hapi_*.py" -v
```

Интеграционные проверки запускают HTTP fake на свободном порту `127.0.0.1`.
Им достаточно loopback и локальной SQLite. Доступ к BGS и внешние ключи не требуются.

### Покрытие и CI

```bash
python -m pip install -r requirements-dev.txt
python -m coverage run -m unittest discover -s tests -v
python -m coverage report
python -m coverage json
python scripts/check_coverage.py
```

Измеряются строки и ветви пакетов `api`, `core`, `storage` и `tools`.
Отдельный порог для строк — **85%**. Покрытие ветвей выводится отдельно.
Полный набор тестов включает сквозной HTTP-тест,
для которого требуется разрешение слушать локальный
интерфейс `127.0.0.1`.

Workflow запускается на PR и при push в `main`. При слиянии изменений
применяются правила защищённой ветки и проверки `Tests Python 3.9`
и `Tests Python 3.13`. [Правила участия](CONTRIBUTING.md) ·
[Прогон CI на итоговой версии П6](https://github.com/AIProgramIngeneering2026/team-amd/actions/runs/49098493908)

## Документация

- [Требования](docs/requirements.md)
- [Архитектура](docs/architecture.md)
- [Контракт Tool](docs/tool-contract.md)
- [Спецификация CLI из П2–П3](docs/api/cli.schema.json)
- [HTTP API и SQLite](docs/api/http.md)
- [PostgreSQL и перенос данных](docs/postgres.md)
- [Диагностика Job](docs/job-observability.md)
- [Проверки готовности и Compose](docs/readiness.md)
- [OpenAPI](docs/api/openapi.json)
- [Контракт HTTP-импорта HAPI](docs/hapi-http-contract.md)
- [Проверка контрактов](docs/contract-check.md)
- [Стратегия тестирования](docs/testing.md)
- [Аудит тестовых сценариев с помощью ИИ](docs/p5-ai-review.md)
- [Архитектурные решения](docs/adr/)
- [Правила участия](CONTRIBUTING.md)
