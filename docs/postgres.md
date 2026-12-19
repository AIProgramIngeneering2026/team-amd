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
docker stop amd-p7-pg-test
```

Повторите проверку готовности `pg_isready`, если контейнер ещё инициализирует БД.
Тесты используют отдельные временные схемы. CI предоставляет DSN серверной
БД обеим версиям Python и запускает тесты через общий discovery.

## Перенос SQLite → PostgreSQL

Остановите сервисы, работающие с исходным и целевым хранилищами.
Источник должен содержать только конечные Job. При необходимости сначала
запустите и остановите прежний SQLite-сервис для восстановления прерванных
заданий. Цель должна иметь пустые таблицы приложения.

```bash
export AMD_DATABASE_URL='postgresql://amd:amd-local-dev@127.0.0.1:55432/amd'
python -m scripts.migrate_sqlite_to_postgres --sqlite ./demo.sqlite3
python -m uvicorn api.app:app --host 127.0.0.1 --port 8000 --workers 1 --no-access-log
```

Для демонстрации исходный SQLite Job создаётся публичным POST с уникальным
ключом. Сохраните его jobId и ответ GET результата. После переноса проверьте
те же GET по jobId и повтор POST с прежним ключом. Автоматизированный
`test_migrate_completed_and_failed_jobs_preserves_api_and_replay` создаёт
тестовые raw, processed и Failed Job, проверяет байты всех трёх таблиц,
равенство публичных результатов и отсутствие дополнительного импорта.

Перенос читает согласованный снимок SQLite. На стороне PostgreSQL вся
история переносится одной транзакцией с блокировками таблиц. Обратная
ссылка Completed → Dataset проверяется при commit. Повтор с непустой целью
завершается отказом. Существующий файл SQLite сохраняется.
