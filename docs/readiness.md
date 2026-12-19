# Liveness и readiness

- `GET /health` сохраняет прежнее поведение liveness.
- `GET /health/live` отвечает 200, пока процесс может обслуживать HTTP.
- `GET /health/ready` делает новую проверку обязательного хранилища.
  PostgreSQL проверяется через новое асинхронное соединение и запрос к
  таблицам приложения. Сессия должна быть пригодна для записи.
  SQLite проверяется открытием существующего файла в read-only режиме.
  При отказе соединения, запроса или истечении трёхсекундного срока
  readiness возвращает 503 и `database_unavailable`.

Проверка доступности не сохраняет старый успешный ответ. После восстановления
PostgreSQL новый запрос может завершиться успешно в том же приложении.
Сервис использует один процесс, чтобы восстановление прерванных Job не
пересекалось с работой другого экземпляра.

## Ручная приёмка на настоящей PostgreSQL

Из чистого клона:

```bash
docker compose up --build --wait
curl -i http://127.0.0.1:8000/health/live
curl -i http://127.0.0.1:8000/health/ready
docker inspect --format '{{.Id}} {{.State.StartedAt}} {{.RestartCount}}' "$(docker compose ps -q app)"
docker compose stop db
curl -i http://127.0.0.1:8000/health/live
curl -i http://127.0.0.1:8000/health/ready
docker compose start db
# Повторите GET readiness после инициализации БД.
curl -i http://127.0.0.1:8000/health/live
curl -i http://127.0.0.1:8000/health/ready
docker inspect --format '{{.Id}} {{.State.StartedAt}} {{.RestartCount}}' "$(docker compose ps -q app)"
docker compose down
```

Ожидается последовательность 200/200 → 200/503 → 200/200 при совпадающих
ID контейнера, StartedAt и RestartCount. Это ожидаемый контракт.
`python3 scripts/check_compose.py` проверяет его автоматически, включая
сохранённый результат, повторный POST и выполнение новой Job после восстановления. Скрипт
использует временный Compose-проект и удаляет только его тестовый volume.

При обычном `docker compose down` именованный volume проекта сохраняется.
Параметры порта, локальной демонстрационной БД и внешнего источника
приведены в `.env.example`. Запуск с настройками по умолчанию не требует
учётных данных INTERMAGNET.
