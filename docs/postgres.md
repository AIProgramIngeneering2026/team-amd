# PostgreSQL и перенос данных

Сервис выбирает PostgreSQL по `AMD_DATABASE_URL` (DSN libpq) и сохраняет
SQLite как локальный режим. Явный `create_app(db_path=...)` выбирает SQLite
даже при установленной переменной окружения. В PostgreSQL схема версионирована
в `storage/postgres_migrations/`. Миграции применяются транзакционно при старте.

Обе СУБД используют общий SQL-репозиторий. PostgreSQL сериализует
резервирование одинакового ключа транзакционной advisory-блокировкой
и повторной проверкой в READ COMMITTED. Dataset и Completed записываются
в одной транзакции. HAPI-ожидание выполняется до транзакции результата.
Текст JSON и существующие идентификаторы сохраняются при переносе.

## Серверная проверка

Для изолированной демонстрационной БД на Mac можно выполнить:

```bash
docker run --rm -d --name amd-p7-pg-test -e POSTGRES_USER=amd \
  -e POSTGRES_PASSWORD=amd-local-dev -e POSTGRES_DB=amd \
  -p 127.0.0.1:55432:5432 postgres:17
docker exec amd-p7-pg-test pg_isready -U amd -d amd
python -m pip install -r requirements-dev.txt
AMD_TEST_POSTGRES_DSN=postgresql://amd:amd-local-dev@127.0.0.1:55432/amd \
  python -m unittest tests.test_postgres -v
```

Повторите проверку готовности `pg_isready`, если контейнер ещё инициализирует БД.
Тесты используют отдельные временные схемы. CI предоставляет DSN серверной
БД обеим версиям Python и запускает тесты через общий discovery.

## Перенос SQLite → PostgreSQL

Остановите сервисы, работающие с исходным и целевым хранилищами.
Источник должен содержать только конечные Job. При необходимости сначала
запустите и остановите прежний SQLite-сервис для восстановления прерванных
заданий. Цель должна иметь пустые таблицы приложения. Для ручной демонстрации
оставьте тестовый PostgreSQL-контейнер из предыдущего раздела запущенным.
В отдельном терминале запустите SQLite-сервис с автономным источником:

```bash
AMD_DATABASE_URL= AMD_DB=./demo.sqlite3 AMD_HAPI_BASE_URL= AMD_BACKGROUND_JOBS=0 \
  python -m uvicorn api.app:app --host 127.0.0.1 --port 8000 --workers 1 --no-access-log
```

Создайте тестовую Job из второго терминала, сохраните запрос и её ID:

```bash
printf '%s\n' '{"operation":"import","parameters":{"observatoryId":"ARS","publicationState":"quasi-def","cadence":"PT1M","components":"xyzf","timeRange":{"start":"2025-01-25T00:00:00Z","stop":"2025-01-25T00:02:00Z"}}}' > demo-p7-request.json
curl -fsS http://127.0.0.1:8000/v1/jobs -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: p7-migration-demo' --data-binary @demo-p7-request.json > demo-p7-receipt.json
job_id=$(python -c 'import json; print(json.load(open("demo-p7-receipt.json"))["jobId"])')
curl -fsS "http://127.0.0.1:8000/v1/jobs/$job_id/result" > demo-p7-result.json
```

Остановите SQLite-сервис через Ctrl+C. Из терминала с PostgreSQL DSN
выполните перенос, затем запустите API с новой БД:

```bash
export AMD_DATABASE_URL='postgresql://amd:amd-local-dev@127.0.0.1:55432/amd'
python -m scripts.migrate_sqlite_to_postgres --sqlite ./demo.sqlite3
python -m uvicorn api.app:app --host 127.0.0.1 --port 8000 --workers 1 --no-access-log
```

Проверьте по сохранённому ID и ключу:

```bash
curl -fsS "http://127.0.0.1:8000/v1/jobs/$job_id/result" | cmp - demo-p7-result.json
curl -fsS http://127.0.0.1:8000/v1/jobs -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: p7-migration-demo' --data-binary @demo-p7-request.json | cmp - demo-p7-receipt.json
```

После остановки демонстрационного API выполните `docker stop amd-p7-pg-test`.
Автоматизированный
`test_migrate_completed_and_failed_jobs_preserves_api_and_replay` создаёт
тестовые raw, processed и Failed Job, проверяет байты всех трёх таблиц,
равенство публичных результатов и отсутствие дополнительного импорта.
После П8 перенос поддерживает версии SQLite 1 и 2; для версии 2 также
копируются предложения агента и зафиксированные решения. Для версии 1
таблица предложений на целевой стороне остаётся пустой.

Перенос читает согласованный снимок SQLite. На стороне PostgreSQL вся
история переносится одной транзакцией с блокировками таблиц. Обратная
ссылка Completed → Dataset проверяется при commit. Повтор с непустой целью
завершается отказом. Существующий файл SQLite сохраняется.
