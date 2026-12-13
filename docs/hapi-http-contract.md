# HTTP-контракт импорта INTERMAGNET HAPI

## Интерфейсы

| Граница | Сигнатура и гарантия |
|---|---|
| Создание приложения | `create_app(db_path=None, source=None)`. Явный `source` выигрывает у `AMD_HAPI_BASE_URL`. Пустая настройка выбирает DemoSource. Ошибка непустого URL обнаруживается при создании приложения |
| Источник | `IntermagnetSource.fetch(parameters: Dict[str, Any]) -> HapiResponse`. DemoSource и внедрённые источники сохраняют прежние сигнатуру и поведение |
| Ответ | `HapiResponse(dataset_id: str, status: int, metadata: Dict[str, Any], body: str, payload: Optional[Dict[str, Any]] = None)`. HTTP-адаптер задаёт разобранный payload из того же тела. Метаданные содержат заголовок HAPI без массива data. Позиционный вызов из четырёх аргументов сохраняется |
| HTTP-адаптер | `HapiHttpSource(base_url: str, *, transport: Optional[httpx.AsyncBaseTransport] = None, attempt_timeout: float = 4.0, max_body_bytes: int = 8 * 1024 * 1024, operation_timeout: float = 8.0)`. Реализует `fetch` и предоставляет `async fetch_async(parameters) -> HapiResponse`. `transport` позволяет подменить транспорт в тесте |
| Граница попытки | `async _attempt(client: httpx.AsyncClient, parameters: Dict[str, Any], timeout: float) -> HapiResponse`. Выполняет максимум один GET. `fetch_async` ограничивает таймаут попытки остатком общего бюджета. Один клиент обслуживает обе попытки |
| Ошибка адаптера | `HapiHttpError(code: str, message: str, *, retryable: bool = False, retry_after: Optional[str] = None)` наследует DomainError. `fetch_async` читает `retryable` и исходный `Retry-After`. SQLite и публичный API используют прежние поля DomainError и не сериализуют транспортные сведения |
| Подготовка | `Tool.prepare_execution(parameters: Dict[str, Any], job_id: str) -> Callable[[], ToolResult]`. Default откладывает прежний execute до транзакции. У HTTP-импорта подготовка выполняет I/O, строит результат в памяти и возвращает короткий вызов записи |

`fetch` адаптера вызывается из синхронного FastAPI-обработчика, который выполняет AnyIO worker. Он использует `anyio.from_thread.run`, поддерживаемый из потока, созданного `anyio.to_thread.run_sync`. Для прямого вызова в асинхронном тесте доступен `await source.fetch_async(...)`; для обычного синхронного теста — `anyio.run(source.fetch_async, parameters)`. Произвольный поток и вызов из собственного event loop у синхронного метода выходят за этот контракт. Встроенный Dispatcher API работает синхронно без внешнего executor. Явно переданный HapiHttpSource выбирает тот же HTTP-вариант Tool, что и конфигурация URL. [AnyIO и worker threads](https://anyio.readthedocs.io/en/stable/threads.html)

Зависимости HTTPX 0.28.1 (Python ≥3.8) и AnyIO 4.12.1 (Python ≥3.9) совместимы по метаданным пакетов с Python 3.9 и 3.13. Полный набор для обеих версий запускает CI репозитория. [HTTPX 0.28.1](https://pypi.org/project/httpx/0.28.1/) · [AnyIO 4.12.1](https://pypi.org/project/anyio/4.12.1/)

## Запрос и профиль ответа

Базовый адрес BGS — `https://imag-data.bgs.ac.uk/GIN_V1/hapi`. URL задаётся доверенной настройкой приложения, поддерживаются HTTPS и HTTP на loopback для fake. Query, fragment и userinfo в базовом URL отклоняются. Адаптер добавляет `/data`, отключает редиректы и использование настроек прокси из окружения, оставляет проверку TLS. GET отправляет dataset, start, stop, format=json, include=header. Код станции в dataset приводится к нижнему регистру, даты отправляются в UTC с Z. Публичные параметры и подпись идемпотентности сохраняются. [BGS HAPI](https://imag-data.bgs.ac.uk/GIN_V1/hapi) · [Каталог BGS](https://imag-data.bgs.ac.uk/GIN_V1/hapi/catalog) · [HAPI 3.1, data](https://github.com/hapi-server/data-specification/blob/master/hapi-3.1.0/HAPI-data-access-spec-3.1.0.md#37-data)

Передаём `Accept: application/json` и `Accept-Encoding: identity`. В профиле П6 читается identity или отсутствующий Content-Encoding. Поэтому размер декодированного JSON равен размеру HTTP-тела после транспортного framing. Иное кодирование отклоняется до буферизации. Это ограничение клиента, реализующее предел без распаковки неограниченного чанка. Успешный ответ требует единственный `Content-Type: application/json`; регистр и параметры MIME допустимы. Content-Length, CORS и reason phrase HAPI-кодом не заменяют JSON status.

Успех допускается только с HTTP 200, HAPI 3.1 или 3.1.0, целочисленным status.code (bool исключён), строковым status.message и кодом 1200/1201. Обязательны непустые строковые startDate/stopDate и массив parameters с первичным isotime и типами метаданных. С запрошенным include=header поле format обязательно и равно json. data — массив массивов; 1201 допускает только пустой массив, 1200 допускает пустой результат. Отклоняются невалидный UTF-8, дубликаты ключей, NaN, Infinity, не представимые конечным float числа и escaped одиночные surrogate, которые нельзя записать в SQLite UTF-8. Import Tool сверяет ширину каждой записи с числом параметров. Параметр с `size` занимает один элемент записи, содержащий массив указанной формы. `size` задаётся непустым массивом положительных целых размеров. При отсутствии `size` ожидается скалярное значение. Проверка формы сохраняет значения в исходном виде, включая fill. [HAPI 3.1, метаданные и JSON](https://github.com/hapi-server/data-specification/blob/master/hapi-3.1.0/HAPI-data-access-spec-3.1.0.md#3743-json)

В профиле проверяются форма записей и метаданные, перечисленные выше.
Тип и научная корректность каждого скалярного значения отдельно не проверяются.

## Классификация

Вторая попытка допустима для временной ошибки при положительном остатке бюджета после паузы.

| Событие | Доменный код | Допустимость повторной попытки |
|---|---|---|
| 200 + корректный HAPI 1200/1201 | Успех | Нет |
| Обычный 4xx + известный 14xx | dataset_unavailable для 1406/1407, иначе intermagnet_request_rejected | Нет |
| 401/403 и согласованный HAPI либо обычный ответ посредника | intermagnet_request_rejected | Нет |
| 429 и согласованный HAPI либо обычный ответ посредника | intermagnet_unavailable | Нет |
| 500 и согласованный HAPI 1500/1501 | intermagnet_unavailable | Да |
| 502/503/504 и согласованный HAPI 1500/1501 либо распознаваемый ответ посредника | intermagnet_unavailable | Да |
| Остальные 5xx, в том числе 501/505 при допустимом envelope | intermagnet_unavailable | Нет |
| Таймаут connect/read или истечение срока отдельной попытки, явно типизированный сброс/обрыв соединения, временный DNS EAI_AGAIN | intermagnet_unavailable | Да |
| Неизвестный ConnectError/ReadError, отказ TLS, постоянный DNS, write/pool timeout | intermagnet_unavailable | Нет |
| Прочие 2xx, 3xx, неверный MIME, непонятный протокол, противоречие HTTP/HAPI, неизвестный HAPI-код или невалидный JSON/структура | intermagnet_invalid_response | Нет |

Сначала проверяем допустимость HTTP и MIME, затем JSON и согласованность кодов. Для 401/403/429 и 5xx кроме 500 допустим ответ посредника без HAPI envelope с пустым типом, text/plain, text/html либо обычным JSON-объектом. JSON-подобное тело при неверном MIME отклоняется. Присутствие полей профиля HAPI (HAPI, parameters, data, format, startDate, stopDate) или объекта status с code требует полной проверки HAPI envelope и соответствия классу HTTP даже для посредника. Битый заявленный JSON не считается обычной временной ошибкой. Обычные 4xx и 500 требуют HAPI JSON. Неполное тело, которое HTTPX классифицирует как `ProtocolError`, считается нарушением контракта без повтора. Явно типизированная временная ошибка транспорта обрабатывается по таблице. Разрешение повтора ограничено перечисленными случаями, незнакомые коды не расширяют список. [HAPI 3.1, статусы](https://github.com/hapi-server/data-specification/blob/master/hapi-3.1.0/HAPI-data-access-spec-3.1.0.md#4-status-codes)

## Таймауты и повторы

На попытку отводится до **4 секунд**, на внешнюю операцию — до **8 секунд**.
Монотонный срок начинается при входе в `fetch_async`. Он охватывает
установление соединения, получение заголовков, чтение тела, разбор JSON и
паузу перед повтором. Срок внешней операции не распространяется на входящую
обработку запроса приложения, проверку формы записей в Import Tool и ожидание SQLite.

Адаптер отправляет максимум два GET. Таймаут каждой попытки равен меньшему из
её лимита и оставшегося времени. Фазовые таймауты HTTPX дополняются сроками
отмены AnyIO для отдельной попытки и всей операции. Это ограничивает и поток
с регулярными чанками. После синхронного разбора адаптер сверяет срок перед
возвратом результата. Синхронный разбор завершается в памяти до этой проверки.
Поток закрывается с защитой от отмены, клиент закрывается после выхода из
области отмены операции. Успех сверяется со сроком до возврата результата.
Закрытие ресурсов не инициирует новых GET.

Стандартная пауза — **250 мс**. Для допустимого HTTP 503 заголовок `Retry-After`
заменяет её целым неотрицательным числом секунд или задержкой до указанного
HTTP-date. Дата преобразуется в задержку по текущему времени UTC. Прошедшая
дата даёт нулевую задержку. Бюджет и ожидание паузы используют монотонное
время. Некорректный заголовок или задержка без положительного остатка для второй
попытки запрещают повтор. По истечении общего срока опоздавший результат
не передаётся на сохранение. [HTTPX Timeouts](https://www.python-httpx.org/advanced/timeouts/) ·
[AnyIO Timeouts](https://anyio.readthedocs.io/en/stable/cancellation.html#timeouts) ·
[RFC 9110, Retry-After](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.2.3)

## Job, SQLite и fake

Job и ключ резервируются атомарно. После сохранения рабочего состояния
HTTP-импорт получает и проверяет ответ вне write-транзакции. Dataset и Completed
записываются вместе. Если подготовка или транзакция результата завершается
ошибкой, Dataset не публикуется. Dispatcher сохраняет Failed отдельной
транзакцией. Повтор с тем же ключом и телом возвращает исходное подтверждение
даже во время импорта. Изменённое тело с тем же ключом даёт конфликт до сети.
[HTTP API и SQLite](api/http.md)

Интерфейс локального HTTP fake определён в `tests/hapi_fake.py`.

```python
@dataclass(frozen=True)
class HapiFakeReply:
    status: int
    headers: Mapping[str, str]
    body: bytes = b""
    chunks: Optional[Tuple[bytes, ...]] = None
    before_headers: Optional[threading.Event] = None
    between_chunks: Optional[threading.Event] = None
    chunk_gates: Optional[Tuple[Optional[threading.Event], ...]] = None

@dataclass(frozen=True)
class HapiFakeRequest:
    method: str
    path: str
    query: Mapping[str, Tuple[str, ...]]
    headers: Mapping[str, str]

class HapiFake:
    def __init__(self, replies: Sequence[HapiFakeReply]) -> None: ...
    def __enter__(self) -> "HapiFake": ...
    def __exit__(self, exc_type, exc, tb) -> None: ...
    @property
    def base_url(self) -> str: ...
    @property
    def requests(self) -> Tuple[HapiFakeRequest, ...]: ...
    def wait_for_requests(self, count: int, *, timeout: float = 5.0) -> bool: ...
```

Используйте один `HapiFake(replies)` на контекст `with`. Адрес доступен
как `base_url` и имеет вид `http://127.0.0.1:<ephemeral>/hapi`. Запись запроса
и выдача ответа из очереди происходят под одной блокировкой. Наблюдатели
уведомляются до ожидания заголовков. `requests` возвращает неизменяемый снимок.
В `query` сохраняются все значения ключа, а имена `headers` приведены
к нижнему регистру. Лишний запрос или обращение к другому пути получает
тестовый HTTP 500. Такой запрос доступен в журнале и оставляет очередь
ответов для `GET /hapi/data` без расхода.

`before_headers` удерживает заголовки. При `chunks` первый чанк отправляется
сразу после заголовков. `between_chunks` можно открыть один раз для всех
оставшихся чанков. Для пошаговой выдачи используйте `chunk_gates` с одним
событием или `None` на каждый промежуток. По умолчанию чанки передаются с
`Transfer-Encoding: chunked`. Явный `Content-Length` позволяет передать части
по отдельности или воспроизвести неполное тело. Ожидание управляющего события
ограничено 15 секундами. На выходе из контекста fake освобождает события,
прерывает открытые соединения и дожидается рабочих потоков.

Регрессионный тест отправляет усечённую запись с отсутствующим F при HTTP 200 и
HAPI 1200. При чтении результата проверяются `Failed`, HTTP 502 и отсутствие
Dataset. Повтор исходного POST проверяет идемпотентность по подтверждению и
одному наблюдаемому GET.

Повторами HTTP владеет `fetch_async`. DemoSource и внедряемые программные источники используют свою обработку ошибок доступности в Import Tool.

## Запуск проверок

После установки `requirements-dev.txt` выполните из корня:

```bash
python -m unittest discover -s tests -p "test_hapi_*.py" -v
```

Для полного набора и покрытия используются команды из [README](../README.md#покрытие-и-ci).

## Ручная проверка BGS

Для ручной проверки BGS задайте `AMD_HAPI_BASE_URL=https://imag-data.bgs.ac.uk/GIN_V1/hapi` при запуске приложения. URL fake подставляется тем же параметром. Исторический прогон BGS выполнен 12.12.2026. Ручной запрос к ars/quasi-def/PT1M/xyzf за период 2025-01-25T00:00:00Z — 2025-01-25T00:02:00Z вернул HTTP 200, Content-Type application/json, HAPI 3.1, status 1200 и две записи. Размер тела — 1964 байта, время запроса curl — 0,804 с. Повторная проверка через HTTP-адаптер и публичный API подтвердила Completed, HTTP 200 при чтении результата и recordCount=2. Реальный ответ содержит три параметра: Time, Field_Vector (size: [3]) и Field_Magnitude. Вложенный вектор XYZ сохраняется без изменений. Smoke поставщика выполняется отдельно от CI.
