# Контракт Tool

> Описаны внутренние операции проекта. Внешние поля и коды приведены в [контракте HTTP API](api/http.md) и [OpenAPI](api/openapi.json).

Tool — внутренняя операция локальной программы.
Вызывающая сторона передаёт запрос Dispatcher,
который находит Tool в Registry, проверяет параметры
и управляет состоянием Job.

Действующий интерфейс приложения — локальный HTTP API.
Спецификация JSON-команд [CLI](api/cli.schema.json) сохранена как артефакт П2–П3.

## Общий программный контракт

Реализован в `core/contracts.py`.

```python
class Tool:
    job_kind = None

    def validate(self, parameters):
        ...

    def execute(self, parameters, job_id=None):
        ...

    def prepare_execution(self, parameters, job_id):
        ...
```

Метод `validate()` проверяет параметры операции.
Метод `execute()` выполняет операцию и возвращает
экземпляр ToolResult. Метод `prepare_execution()` возвращает вызываемый
объект для выполнения под транзакцией результата. Реализация HTTP-импорта
получает и проверяет ответ на этапе подготовки. По умолчанию вызов `execute()`
откладывается до транзакции. Чтение без Job использует `execute()` напрямую.

```text
ToolResult {
    data: object
    dataset_id: string?
}
```

Для операций с Job поле dataset_id содержит
идентификатор сохранённого результата.

Для синхронного чтения отдельный Job не требуется.

В текущей реализации Dispatcher возвращает Job
для импорта и обработки, а ToolResult — для чтения.
Дополнительные сведения о сохранённом наборе можно
получить через Query Tool.

## Общие правила

- Tool не изменяет Job напрямую.
- Допустимые переходы проверяются внутри Job.
- Состояние Job изменяет Dispatcher.
- Сырой набор — набор до выполнения собственного
  Processing Tool, независимо от publication state
  источника INTERMAGNET.
- Ошибка Tool представлена DomainError.

```text
ToolError {
    code: string
    message: string
    details: object?
}
```

- Сообщения ошибок предназначены для пользователя
  и не включают секреты или необработанные исключения.
- Импорт и обработка требуют ключ идемпотентности.
- Одинаковый ключ и параметры возвращают прежний Job.
- Тот же ключ с другими параметрами или операцией
  возвращает idempotency_conflict.
- Проверка существующего запроса выполняется
  до повторной валидации Tool.
- Новый Job создаётся только после проверки параметров.
- Набор публикуется только после успешного завершения
  соответствующего Job.

## Внешний контракт INTERMAGNET HAPI

Адаптер обращается к `GET /data` в профиле HAPI 3.1 с `format=json`
и `include=header`. ID набора имеет форму
`IAGACode/DataType/Cadence/Components`. Интервал полуоткрытый
`[start, stop)`. Эндпоинты `/capabilities`, `/catalog` и `/info`
помогают сверять форматы, идентификаторы и метаданные поставщика.
Импорт получает заголовок вместе с данными в ответе `/data`.

Import Tool сверяет ширину строки со списком параметров, а для HTTP-импорта
сверяет форму вложенных значений с `size`. Пример ответа BGS состоит из времени,
`Field_Vector` с `size: [3]` и `Field_Magnitude`. Значения, вложенные массивы
и fill сохраняются в исходном виде. Пустой `data: []` допустим при HAPI 1200
или 1201. Некорректная форма приводит к Failed, HTTP 502
`intermagnet_invalid_response` при чтении результата и отсутствию Dataset.

Для DemoSource и внедряемых источников `parameters` необязателен.
Если источник передал непустой список, Tool сверяет ширину с его длиной.
Для этого достаточно описаний параметров с именами.

```text
HapiResponse {
    dataset_id: string
    status: integer
    metadata: object
    body: string
    payload: object?
}
```

У HTTP-адаптера `payload` содержит разобранное тело, а `metadata` — заголовок
без поля `data`. Правила MIME, статусов, размера ответа и таймаутов описаны
в [HTTP-контракте HAPI](hapi-http-contract.md).

## Tool 1 — INTERMAGNET Import Tool

Имя операции в Registry: `import`.

Тип Job: IMPORT.

### Назначение

Получить геомагнитные измерения через адаптер
INTERMAGNET и сохранить сырой набор без научной обработки.

### Вход

```text
ImportRequest {
    observatory_id: string
    publication_state: string
    cadence: string
    components: string
    start: datetime
    stop: datetime
    idempotency_key: string
}
```

В программном интерфейсе Dispatcher ключ
idempotency_key передаётся отдельным аргументом.

Временной интервал должен быть корректным,
start должен предшествовать stop.

Код обсерватории состоит из трёх заглавных
латинских букв.

Дата и время должны содержать часовой пояс.

### Результат Tool

```text
ImportResult {
    job_id: string
    raw_dataset_id: string
    intermagnet_dataset_id: string
    record_count: integer
    retrieved_at: datetime
    source_metadata: object
}
```

Сохраняются исходное JSON-тело ответа, разобранные записи,
метаданные источника, временной период, cadence,
publication state, components и HAPI status.

HAPI 1201 создаёт пустой сырой набор.

HTTP-адаптер ограничивает попытку четырьмя секундами, а всю внешнюю
операцию восемью секундами. Для допустимой временной ошибки возможен один
повтор в оставшемся бюджете. Правила статусов и задержки описаны
в [контракте HTTP-импорта](hapi-http-contract.md#таймауты-и-повторы).
У программных источников временные ошибки соединения и
`intermagnet_unavailable` допускают до двух попыток получения данных.

### Ошибки

| Код | Причина | Состояние Job |
|---|---|---|
| invalid_import_request | Неверные параметры или период | Job не создаётся |
| dataset_unavailable | Неизвестный набор или параметр HAPI | Failed |
| intermagnet_request_rejected | Ошибка запроса HAPI | Failed |
| intermagnet_unavailable | Источник недоступен или истёк срок ожидания | Failed |
| intermagnet_invalid_response | Некорректный статус, метаданные или тело ответа | Failed |
| storage_error | Ошибка сохранения | Failed |

## Tool 2 — Processing Tool

Имя операции в Registry: `process`.

Тип Job: PROCESS.

### Назначение

Обработать существующий сырой набор и сохранить
отдельный обработанный результат.

### Вход

```text
ProcessingRequest {
    raw_dataset_id: string
    method_id: string
    parameters: object
    idempotency_key: string
}
```

Ключ идемпотентности передаётся Dispatcher отдельно.

### Результат Tool

```text
ProcessingResult {
    job_id: string
    processed_dataset_id: string
    source_raw_dataset_id: string
    method_id: string
    parameters: object
    completed_at: datetime
    record_count: integer
    result_metadata: object
}
```

Сырой набор не изменяется.

Новый запуск обработки с новым ключом создаёт
отдельный Job и processed_dataset_id.

### Метод count_records

`count_records` — демонстрационный метод подсчёта
записей сырого набора.

Параметры метода:

```json
{}
```

Пример результата для двух исходных записей:

```json
{
  "records": [
    {
      "source_record_count": 2
    }
  ]
}
```

Результат содержит одну итоговую запись.
Поэтому record_count обработанного набора равен 1.

Пустой сырой набор даёт source_record_count = 0.

Метод предназначен для проверки работы доменного ядра.
Он не является полноценным научным алгоритмом.

### Ошибки

| Код | Причина | Состояние Job |
|---|---|---|
| invalid_processing_request | Некорректные параметры | Job не создаётся |
| raw_dataset_not_found | Сырой набор отсутствует | Job не создаётся |
| method_not_supported | Метод не зарегистрирован | Job не создаётся |
| processing_input_invalid | Некорректное содержимое набора | Failed |
| processing_failed | Ошибка вычисления | Failed |
| storage_error | Ошибка сохранения | Failed |

## Tool 3 — Local Data Query Tool

Имя операции в Registry: `query`.

Тип Job: отсутствует.

### Назначение

Читать сохранённые сырые и обработанные наборы
без обращения к внешнему API и запуска обработки.

### Вход

```text
DatasetQuery {
    dataset_kind: "raw" | "processed"
    dataset_id: string?
    observatory_id: string?
    source_raw_dataset_id: string?
    time_range: { start: datetime, stop: datetime }?
    limit: integer?
    cursor: string?
}
```

### Результат

```text
DatasetPage {
    items: list<DatasetSummary>
    next_cursor: string?
}

DatasetSummary {
    dataset_id: string
    dataset_kind: "raw" | "processed"
    observatory_id: string?
    source_raw_dataset_id: string?
    time_range: object?
    record_count: integer
    created_at: datetime
    provenance: object
}
```

При запросе по dataset_id возвращается описание
конкретного набора с дополнительным полем content.

При запросе списка поле content не возвращается.

### Правила фильтрации и пагинации

- Размер страницы по умолчанию — 100.
- Допустимый limit — от 1 до 1000.
- Основная сортировка — created_at по убыванию.
- Дополнительная сортировка — dataset_id по возрастанию.
- Фильтр time_range выбирает наборы, периоды которых
  пересекаются с запрошенным интервалом.
- source_raw_dataset_id применяется только
  к обработанным наборам.
- limit и cursor используются только при запросе списка.
- Курсор связан с исходными фильтрами и размером страницы.
- Неизвестный курсор или изменение фильтров
  отклоняются с invalid_query.

На первой странице создаётся снимок результатов.
Появление новых наборов не изменяет этот снимок.

Если следующей страницы нет, next_cursor равен null
во внутреннем программном интерфейсе.

Курсоры существуют в памяти текущего процесса.
Срок жизни и очистка курсоров пока не реализованы.

### Ошибки

| Код | Причина |
|---|---|
| invalid_query | Недопустимые фильтры, период, предел или курсор |
| dataset_not_found | Набор отсутствует или недоступен |
| storage_error | Ошибка хранилища |

## Общие ошибки ядра

| Код | Причина |
|---|---|
| unknown_operation | Операция не зарегистрирована |
| operation_already_registered | Имя операции уже занято |
| invalid_parameters | Некорректная общая структура, ключ или параметры |
| invalid_job_transition | Недопустимый переход Job |
| idempotency_conflict | Ключ использован с другими параметрами |
| job_not_found | Job не найден |
| job_interrupted | Выполнение прервано |
| internal_error | Непредвиденная внутренняя ошибка |

## Кто что проверяет

| Уровень | Ответственность |
|---|---|
| HTTP API | Проверка публичной схемы запроса, преобразование полей и кодов ошибок |
| HTTP-адаптер HAPI | Конверт HTTP, профиль JSON, сроки и повторы |
| Dispatcher | Общая структура запроса, идемпотентность и вызов валидации Tool |
| Import Tool | Параметры импорта, согласованность записей и метаданных |
| Processing Tool | Наличие сырого набора, метод и его параметры |
| Query Tool | Фильтры, интервал, предел и курсор |
| Job | Допустимые переходы состояний |
| Repository | Хранение, уникальность ключей и согласованная видимость |

В практике 3 проверка параметров реализована
через методы validate() соответствующих Tool.

Dispatcher вызывает их до создания нового Job.

## Соответствие внутреннего интерфейса и CLI

Внутренний Python-интерфейс использует snake_case.
Целевой внешний JSON-контракт CLI использует camelCase.

Например:

- observatoryId → observatory_id;
- rawDatasetId → raw_dataset_id;
- methodId → method_id;
- datasetKind → dataset_kind;
- idempotencyKey → отдельный аргумент Dispatcher;
- timeRange.start и timeRange.stop → start и stop
  при импорте;
- timeRange → time_range при чтении.

Внешнее значение kind = processing соответствует
внутреннему JobKind.PROCESS со значением process.

Будущий CLI-адаптер должен выполнять это преобразование,
добавлять поле ok и форматировать ответы.

Сам CLI-адаптер на практике 3 не реализован.
