import json
import re

from datetime import datetime, timezone
from uuid import uuid4
from core.contracts import Tool, ToolResult
from core.datasets import Dataset, DatasetRepository
from core.errors import DomainError
from core.intermagnet import IntermagnetSource, HapiResponse
from core.job import JobKind


class ImportTool(Tool):

    job_kind = JobKind.IMPORT

    PUBLICATION_STATES = {
        "adjusted",
        "definitive",
        "quasi-def",
        "reported",
        "best-avail",
    }

    CADENCES = {"PT1M", "PT1S"}

    COMPONENTS = {
        "xyzf",
        "hdzf",
        "diff",
        "native",
    }

    def __init__(
        self,
        source: IntermagnetSource,
        datasets: DatasetRepository,
    ):
        self._source = source
        self._datasets = datasets

    def _invalid(self, field, message):
        raise DomainError(
            "invalid_import_request",
            message,
            {"field": field},
        )

    def _parse_datetime(self, value, field):
        if not isinstance(value, str):
            self._invalid(field, "Expected datetime string")

        try:
            result = datetime.fromisoformat(
                value.replace("Z", "+00:00")
            )

            if result.tzinfo is None:
                raise ValueError()

            return result

        except ValueError:
            self._invalid(
                field,
                "Invalid datetime or missing timezone",
            )

    def validate(self, parameters):

        required = {
            "observatory_id",
            "publication_state",
            "cadence",
            "components",
            "start",
            "stop",
        }

        for field in sorted(required):
            if field not in parameters:
                self._invalid(
                    field,
                    "Required field is missing",
                )

        for field in parameters:
            if field not in required:
                self._invalid(
                    field,
                    "Unknown field",
                )

        observatory_id = parameters["observatory_id"]

        if (
            not isinstance(observatory_id, str)
            or not re.fullmatch(
                r"[A-Z]{3}", observatory_id
            )
        ):
            self._invalid(
                "observatory_id",
                "Expected a three-letter IAGA code",
            )

        choices = {
            "publication_state": self.PUBLICATION_STATES,
            "cadence": self.CADENCES,
            "components": self.COMPONENTS,
        }

        for field, allowed in choices.items():
            value = parameters[field]

            if (
                not isinstance(value, str)
                or value not in allowed
            ):
                self._invalid(
                    field,
                    "Unsupported value",
                )

        start = self._parse_datetime(
            parameters["start"], "start"
        )

        stop = self._parse_datetime(
            parameters["stop"], "stop"
        )

        if start >= stop:
            self._invalid(
                "stop",
                "Stop must be later than start",
            )

    def _check_status(self, status):

        if status in {1200, 1201}:
            return

        if status in {1406, 1407}:
            raise DomainError(
                "dataset_unavailable",
                "Requested INTERMAGNET dataset is unavailable",
                {"hapi_status": status},
            )

        if 1400 <= status < 1500:
            raise DomainError(
                "intermagnet_request_rejected",
                "INTERMAGNET rejected the request",
                {"hapi_status": status},
            )

        if 1500 <= status < 1600:
            raise DomainError(
                "intermagnet_unavailable",
                "INTERMAGNET is unavailable",
                {"hapi_status": status},
            )

        raise DomainError(
            "intermagnet_invalid_response",
            "Unknown HAPI status",
        )

    def _fetch_once(self, parameters):
        response = self._source.fetch(parameters)
        if not isinstance(response, HapiResponse) or type(response.status) is not int:
            raise DomainError(
                "intermagnet_invalid_response", "Invalid source response"
            )
        self._check_status(response.status)
        return response

    def _fetch(self, parameters):
        # Keep the legacy policy for demo and explicitly injected sources.
        for attempt in range(2):
            try:
                return self._fetch_once(parameters)
            except (TimeoutError, OSError):
                if attempt == 1:
                    raise DomainError(
                        "intermagnet_unavailable",
                        "INTERMAGNET connection failed",
                    ) from None
            except DomainError as error:
                if error.code != "intermagnet_unavailable" or attempt == 1:
                    raise

    def _read_records(self, response):

        try:
            if not isinstance(response.body, str):
                raise ValueError()

            payload = response.payload
            if payload is None:
                payload = json.loads(response.body)

            if not isinstance(payload, dict):
                raise ValueError()

            if payload["status"]["code"] != response.status:
                raise ValueError()

            if response.status == 1201:
                records = payload.get("data", [])

                if records != []:
                    raise ValueError()
            else:
                records = payload["data"]

            self._validate_records(records, response.metadata)
            return records

        except (ValueError, TypeError, KeyError, RecursionError):
            raise DomainError(
                "intermagnet_invalid_response",
                "Invalid HAPI response body",
            ) from None

    def _validate_records(self, records, metadata):
        if not isinstance(records, list):
            raise ValueError()
        # Older sources may omit parameter metadata or provide names only.
        parameters = metadata.get("parameters")
        width = len(parameters) if isinstance(parameters, list) and parameters else None
        if any(not isinstance(row, list) or (width is not None and len(row) != width)
               for row in records):
            raise ValueError()

    def _prepare_import(self, parameters, job_id):

        if job_id is None:
            raise DomainError(
                "internal_error",
                "Import requires a Job",
            )

        response = self._fetch(parameters)

        if (
            not isinstance(response.dataset_id, str)
            or not response.dataset_id
            or not isinstance(response.metadata, dict)
        ):
            raise DomainError(
                "intermagnet_invalid_response",
                "Invalid dataset metadata",
            )

        records = self._read_records(response)

        dataset_id = str(uuid4())

        retrieved_at = datetime.now(
            timezone.utc
        ).isoformat()

        provenance = {
            "intermagnet_dataset_id": response.dataset_id,
            "publication_state": parameters["publication_state"],
            "cadence": parameters["cadence"],
            "components": parameters["components"],
            "hapi_status": response.status,
            "source_metadata": response.metadata,
            "retrieved_at": retrieved_at,
            "format": "json",
        }

        dataset = Dataset(
            dataset_id=dataset_id,
            dataset_kind="raw",
            job_id=job_id,
            record_count=len(records),
            created_at=retrieved_at,
            provenance=provenance,
            content={
                "raw_body": response.body,
                "records": records,
            },
            observatory_id=parameters["observatory_id"],
            time_range={
                "start": parameters["start"],
                "stop": parameters["stop"],
            },
        )

        result = ToolResult(
            dataset_id=dataset_id,
            data={
                "job_id": job_id,
                "raw_dataset_id": dataset_id,
                "intermagnet_dataset_id": response.dataset_id,
                "record_count": len(records),
                "retrieved_at": retrieved_at,
                "source_metadata": provenance,
            },
        )
        return dataset, result

    def _save_import(self, dataset, result):
        self._datasets.save(dataset)
        return result

    def execute(self, parameters, job_id=None):
        return self._save_import(*self._prepare_import(parameters, job_id))


def _matches_shape(value, dimensions, depth=0):
    if depth == len(dimensions):
        return not isinstance(value, (list, dict))
    return (
        isinstance(value, list)
        and len(value) == dimensions[depth]
        and all(_matches_shape(item, dimensions, depth + 1) for item in value)
    )


class HttpImportTool(ImportTool):
    """Prepare network imports before opening the SQLite write transaction."""

    def _fetch(self, parameters):
        return self._fetch_once(parameters)

    def _validate_records(self, records, metadata):
        super()._validate_records(records, metadata)
        # The HTTP adapter has already validated the parameter objects.
        shapes = []
        for parameter in metadata["parameters"]:
            if "size" not in parameter:
                shapes.append(())
                continue
            size = parameter["size"]
            if not isinstance(size, list) or not size or any(
                type(dimension) is not int or dimension < 1 for dimension in size
            ):
                raise ValueError()
            shapes.append(size)

        for row in records:
            if any(not _matches_shape(value, shape) for value, shape in zip(row, shapes)):
                raise ValueError()

    def prepare_execution(self, parameters, job_id):
        prepared = self._prepare_import(parameters, job_id)
        return lambda: self._save_import(*prepared)
