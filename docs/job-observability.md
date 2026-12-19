# Диагностика Job

Каждый входящий HTTP-запрос получает новый UUID в заголовке
`X-Correlation-ID`. Пользовательский заголовок не становится ID приложения.
События POST, worker и отдельных попыток HAPI содержат ID исходного POST
и общий `job_id`. Последующие GET получают свои correlation ID и добавляют
сохранённый идентификатор Job после успешного поиска.

По умолчанию API исполняет Job синхронно. `AMD_BACKGROUND_JOBS=1` включает
executor из четырёх потоков. Dispatcher сохраняет Job и ключ до отправки
в executor, передаёт копию контекста и исполняет каждую Job один раз.
Приложение ждёт завершения принятых Job при штатной остановке.
Состояние прерванных Job после аварийного перезапуска восстанавливается
при старте одного процесса приложения.

JSON-события пишутся в stdout. Job получает `job.accepted` при резервировании,
`job.started` после записи рабочего состояния и `job.finished` после commit
результата или сохранения Failed. Если запись отказа недоступна, отдельно
фиксируется `job.persistence_failed`. Повтор запроса обозначается
`job.replayed`, восстановление при старте — `job.recovered`.
HTTP-события показывают код ответа и correlation ID. HAPI-события показывают
номер и исход наблюдаемой попытки. Итоговый Job подтверждается по сохранённому состоянию.

Разрешены время UTC, уровень, тип события, correlation ID, идентификатор
Job, имя операции, исход, код ошибки, номер попытки и HTTP-статус. Содержимое
запроса, ключи идемпотентности, пользовательские заголовки, URL, тексты
исключений, payload и Dataset исключены из событий. При запуске Uvicorn
используйте `--no-access-log`, чтобы не журналировать пользовательские пути.

## Воспроизводимое расследование

```bash
AMD_PRINT_P7_EVENTS=1 python -m unittest \
  tests.test_p7_observability.TestBackgroundObservability.test_background_failure_investigation -v
```

HapiFake последовательно возвращает два HTTP 503 с допустимым текстовым
ответом посредника. Третий ответ подготовлен для проверки предела.
Job выполняется в worker. Тест проверяет два GET, Failed, HTTP 503 при GET
результата, код `intermagnet_unavailable`, отсутствие Dataset и безопасность
логов. Повтор POST с тем же ключом сохраняет исходное подтверждение.

События попыток и `job.finished` подтверждают, что приложение классифицировало
две попытки как временно недоступные, исчерпало разрешённые попытки и сохранило
Failed. Запрос состояния имеет свой correlation ID, но тот же job_id.
Гипотезы о причине 503 включают перегрузку сервиса или отказ промежуточного
прокси. Журнал приложения не позволяет определить первопричину.
Для проверки нужны журналы и метрики поставщика и посредников за тот же
интервал. В данном сценарии fake фиксирует фактическое число GET.
Для внешнего поставщика таймаут сам по себе не доказывает, что эффект
на его стороне отсутствовал.

Фрагмент фактического локального прогона через анонимный socketpair
(обмен HTTP/1.1 с HapiFake, TCP bind недоступен в среде подготовки):

```json
{"time":"2026-12-19T09:24:59.230473+00:00","level":"INFO","event":"job.accepted","correlation_id":"e54977d51f104c56b2eccd37236330f3","job_id":"f064585c-e810-4479-8051-fa2967bb7250","operation":"import","outcome":"accepted"}
{"time":"2026-12-19T09:24:59.231003+00:00","level":"INFO","event":"http.request.finished","correlation_id":"e54977d51f104c56b2eccd37236330f3","job_id":"f064585c-e810-4479-8051-fa2967bb7250","operation":"import","outcome":"completed","status_code":201}
{"time":"2026-12-19T09:24:59.231078+00:00","level":"INFO","event":"job.started","correlation_id":"e54977d51f104c56b2eccd37236330f3","job_id":"f064585c-e810-4479-8051-fa2967bb7250","operation":"import","outcome":"started"}
{"time":"2026-12-19T09:24:59.236629+00:00","level":"WARNING","event":"hapi.attempt.finished","correlation_id":"e54977d51f104c56b2eccd37236330f3","job_id":"f064585c-e810-4479-8051-fa2967bb7250","operation":"import","outcome":"failed","error_code":"intermagnet_unavailable","attempt":1}
{"time":"2026-12-19T09:24:59.238238+00:00","level":"WARNING","event":"hapi.attempt.finished","correlation_id":"e54977d51f104c56b2eccd37236330f3","job_id":"f064585c-e810-4479-8051-fa2967bb7250","operation":"import","outcome":"failed","error_code":"intermagnet_unavailable","attempt":2}
{"time":"2026-12-19T09:24:59.239017+00:00","level":"WARNING","event":"job.finished","correlation_id":"e54977d51f104c56b2eccd37236330f3","job_id":"f064585c-e810-4479-8051-fa2967bb7250","operation":"import","outcome":"failed","error_code":"intermagnet_unavailable"}
{"time":"2026-12-19T09:24:59.279343+00:00","level":"INFO","event":"http.request.finished","correlation_id":"3ddd7eb51a8247d68b2fdb4ed56441c9","job_id":"f064585c-e810-4479-8051-fa2967bb7250","operation":"import","outcome":"completed","status_code":200}
{"time":"2026-12-19T09:24:59.280858+00:00","level":"WARNING","event":"http.request.finished","correlation_id":"f1d6a71f45234b818670ba337867f67b","job_id":"f064585c-e810-4479-8051-fa2967bb7250","operation":"import","outcome":"failed","status_code":503}
```
