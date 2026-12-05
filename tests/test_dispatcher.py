import unittest

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import patch
from core.contracts import Tool, ToolResult
from core.dispatcher import Dispatcher
from core.errors import DomainError
from core.job import JobKind, JobState
from core.registry import Registry
from core.repository import InMemoryJobRepository


class FakeTool(Tool):

    def __init__(
        self,
        job_kind=JobKind.IMPORT,
        error=None,
    ):
        self.job_kind = job_kind
        self.error = error
        self.calls = 0

    def validate(self, parameters):
        if not parameters.get("value"):
            raise DomainError(
                "invalid_parameters",
                "Value is required",
                {"field": "value"},
            )

    def execute(self, parameters, job_id=None):
        self.calls += 1

        if self.error is not None:
            raise self.error

        return ToolResult(
            data={
                "value": parameters["value"],
                "job_id": job_id,
            },
            dataset_id="dataset-001",
        )


class TestDispatcher(unittest.TestCase):

    def setUp(self):
        self.registry = Registry()
        self.repository = InMemoryJobRepository()

        self.dispatcher = Dispatcher(
            self.registry,
            self.repository,
        )

    def test_successful_job(self):
        for kind in JobKind:
            with self.subTest(kind=kind):
                operation = kind.value
                tool = FakeTool(job_kind=kind)

                self.registry.register(operation, tool)

                job = self.dispatcher.dispatch(
                    operation,
                    {"value": "test"},
                    f"key-{operation}",
                )

                self.assertEqual(
                    job.state, JobState.COMPLETED
                )
                self.assertEqual(
                    job.dataset_id, "dataset-001"
                )
                self.assertEqual(tool.calls, 1)
                self.assertIs(
                    self.dispatcher.get_job(job.id),
                    job,
                )

    def test_unknown_operation(self):
        with self.assertRaises(DomainError) as error:
            self.dispatcher.dispatch(
                "unknown",
                {},
                "key-001",
            )

        self.assertEqual(
            error.exception.code,
            "unknown_operation",
        )
        self.assertEqual(len(self.repository.all()), 0)

    def test_invalid_parameters(self):
        tool = FakeTool()
        self.registry.register("import", tool)

        with self.assertRaises(DomainError) as error:
            self.dispatcher.dispatch(
                "import",
                {},
                "key-001",
            )

        self.assertEqual(
            error.exception.code,
            "invalid_parameters",
        )
        self.assertEqual(
            error.exception.details["field"],
            "value",
        )
        self.assertEqual(tool.calls, 0)
        self.assertEqual(len(self.repository.all()), 0)

    def test_tool_domain_error(self):
        tool = FakeTool(
            error=DomainError(
                "storage_error",
                "Unable to save dataset",
            )
        )

        self.registry.register("import", tool)

        job = self.dispatcher.dispatch(
            "import",
            {"value": "test"},
            "key-001",
        )

        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(job.error.code, "storage_error")
        self.assertIsNone(job.dataset_id)

    def test_unexpected_tool_exception(self):
        tool = FakeTool(
            error=RuntimeError("Unexpected failure")
        )

        self.registry.register("import", tool)

        job = self.dispatcher.dispatch(
            "import",
            {"value": "test"},
            "key-001",
        )

        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(job.error.code, "internal_error")
        self.assertIsNone(job.dataset_id)

    def test_idempotent_execution(self):
        tool = FakeTool()
        self.registry.register("import", tool)

        first = self.dispatcher.dispatch(
            "import",
            {"value": "test"},
            "key-001",
        )

        second = self.dispatcher.dispatch(
            "import",
            {"value": "test"},
            "key-001",
        )

        self.assertIs(first, second)
        self.assertEqual(tool.calls, 1)
        self.assertEqual(len(self.repository.all()), 1)

    def test_idempotency_conflict(self):
        tool = FakeTool()
        self.registry.register("import", tool)

        self.dispatcher.dispatch(
            "import",
            {"value": "first"},
            "key-001",
        )

        with self.assertRaises(DomainError) as error:
            self.dispatcher.dispatch(
                "import",
                {"value": "second"},
                "key-001",
            )

        self.assertEqual(
            error.exception.code,
            "idempotency_conflict",
        )
        self.assertEqual(tool.calls, 1)

    def test_query_without_job(self):
        tool = FakeTool(job_kind=None)
        self.registry.register("query", tool)

        result = self.dispatcher.dispatch(
            "query",
            {"value": "test"},
        )

        self.assertIsInstance(result, ToolResult)
        self.assertEqual(result.data["value"], "test")
        self.assertIsNone(result.data["job_id"])
        self.assertEqual(len(self.repository.all()), 0)

    def test_dispatch_with_non_object_parameters_rejects_before_tool_validation(self):
        tool = FakeTool()
        self.registry.register("import", tool)

        for parameters in (None, [], "value"):
            with self.subTest(parameters=parameters):
                with patch.object(tool, "validate", wraps=tool.validate) as validate:
                    with self.assertRaises(DomainError) as error:
                        self.dispatcher.dispatch("import", parameters, "key-001")

                self.assertEqual(error.exception.code, "invalid_parameters")
                self.assertEqual(error.exception.details, {"field": "parameters"})
                validate.assert_not_called()
                self.assertEqual(self.repository.all(), [])

    def test_query_on_tool_failure_propagates_a_domain_error_without_creating_job(self):
        failure = DomainError("dataset_not_found", "Dataset missing")
        cases = ((failure, "dataset_not_found"), (RuntimeError("Unexpected failure"), "internal_error"))

        for tool_error, code in cases:
            with self.subTest(code=code):
                tool = FakeTool(job_kind=None, error=tool_error)
                registry = Registry()
                registry.register("query", tool)
                dispatcher = Dispatcher(registry, self.repository)

                with self.assertRaises(DomainError) as error:
                    dispatcher.dispatch("query", {"value": "test"})

                self.assertEqual(error.exception.code, code)
                self.assertEqual(tool.calls, 1)
                self.assertEqual(self.repository.all(), [])

    def test_query_when_tool_returns_invalid_result_raises_internal_error(self):
        tool = FakeTool(job_kind=None)
        self.registry.register("query", tool)
        parameters = {"value": "test"}

        with patch.object(tool, "execute", return_value=None) as execute:
            with self.assertRaises(DomainError) as error:
                self.dispatcher.dispatch("query", parameters)

        self.assertEqual(error.exception.code, "internal_error")
        execute.assert_called_once_with(parameters)
        self.assertEqual(self.repository.all(), [])

    def test_recover_interrupted_jobs(self):
        job, _ = self.repository.get_or_create(
            operation="import",
            idempotency_key="key-001",
            parameters={"value": "test"},
            kind=JobKind.IMPORT,
        )

        job.start()

        recovered = (
            self.dispatcher.recover_interrupted_jobs()
        )

        self.assertEqual(recovered, 1)
        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(
            job.error.code,
            "job_interrupted",
        )

        self.assertEqual(
            self.dispatcher.recover_interrupted_jobs(),
            0,
        )

    def test_background_execution(self):
        tool = FakeTool()
        self.registry.register("import", tool)

        with ThreadPoolExecutor(max_workers=2) as executor:
            dispatcher = Dispatcher(
                self.registry,
                self.repository,
                executor=executor,
            )

            job = dispatcher.dispatch(
                "import",
                {"value": "test"},
                "key-001",
            )

        self.assertEqual(job.state, JobState.COMPLETED)
        self.assertEqual(tool.calls, 1)

    def test_dispatch_when_executor_rejects_submission_records_failed_job(self):
        tool = FakeTool()
        self.registry.register("import", tool)

        with ThreadPoolExecutor(max_workers=1) as executor:
            dispatcher = Dispatcher(self.registry, self.repository, executor=executor)

        job = dispatcher.dispatch("import", {"value": "test"}, "key-001")
        repeated = dispatcher.dispatch("import", {"value": "test"}, "key-001")

        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(job.error.code, "internal_error")
        self.assertIsNone(job.dataset_id)
        self.assertIs(repeated, job)
        self.assertEqual(self.repository.all(), [job])
        self.assertEqual(tool.calls, 0)

    def test_dispatch_when_tool_returns_invalid_result_records_failed_job(self):
        tool = FakeTool()
        self.registry.register("import", tool)
        parameters = {"value": "test"}
        invalid_results = (None, ToolResult(data={}), ToolResult(data={}, dataset_id=" "))

        for index, result in enumerate(invalid_results):
            with self.subTest(result=result):
                with patch.object(tool, "execute", return_value=result) as execute:
                    job = self.dispatcher.dispatch("import", parameters, f"key-{index}")

                execute.assert_called_once_with(parameters, job_id=job.id)
                self.assertEqual(job.state, JobState.FAILED)
                self.assertEqual(job.error.code, "internal_error")
                self.assertIsNone(job.dataset_id)

    def test_dispatch_when_same_key_passes_concurrent_validation_executes_tool_once(self):
        tool = FakeTool()
        self.registry.register("import", tool)
        validation_barrier = Barrier(2, timeout=5)
        original_validate = tool.validate

        def validate_together(parameters):
            original_validate(parameters)
            validation_barrier.wait()

        def dispatch():
            return self.dispatcher.dispatch("import", {"value": "test"}, "key-001")

        with patch.object(tool, "validate", side_effect=validate_together):
            with ThreadPoolExecutor(max_workers=2) as executor:
                first = executor.submit(dispatch)
                second = executor.submit(dispatch)
                first_job, second_job = first.result(), second.result()

        self.assertIs(first_job, second_job)
        self.assertEqual(first_job.state, JobState.COMPLETED)
        self.assertEqual(first_job.dataset_id, "dataset-001")
        self.assertEqual(self.repository.all(), [first_job])
        self.assertEqual(tool.calls, 1)

    def test_idempotency_conflict_before_validation(self):
        tool = FakeTool()
        self.registry.register("import", tool)

        first = self.dispatcher.dispatch(
            "import",
            {"value": "test"},
            "key-001",
        )

        with self.assertRaises(DomainError) as error:
            self.dispatcher.dispatch(
                "import",
                {"value": ""},
                "key-001",
            )

        self.assertEqual(
            error.exception.code,
            "idempotency_conflict",
        )
        self.assertEqual(
            first.state, JobState.COMPLETED
        )
        self.assertEqual(tool.calls, 1)

    def test_replay_does_not_validate_again(self):
        tool = FakeTool()
        self.registry.register("import", tool)

        first = self.dispatcher.dispatch(
            "import",
            {"value": "test"},
            "key-001",
        )

        with patch.object(
            tool,
            "validate",
            side_effect=RuntimeError(
                "Validation must not run again"
            ),
        ) as validate:
            second = self.dispatcher.dispatch(
                "import",
                {"value": "test"},
                "key-001",
            )

            validate.assert_not_called()

        self.assertIs(first, second)
        self.assertEqual(tool.calls, 1)

    def test_non_json_parameters_are_rejected(self):
        tool = FakeTool()
        self.registry.register("import", tool)

        with self.assertRaises(DomainError) as error:
            self.dispatcher.dispatch(
                "import",
                {"value": float("nan")},
                "key-001",
            )

        self.assertEqual(
            error.exception.code,
            "invalid_parameters",
        )
        self.assertEqual(
            error.exception.details["field"],
            "parameters",
        )
        self.assertEqual(tool.calls, 0)
        self.assertEqual(self.repository.all(), [])

    def test_recover_created_job(self):
        tool = FakeTool()
        self.registry.register("import", tool)

        job, _ = self.repository.get_or_create(
            operation="import",
            idempotency_key="key-001",
            parameters={"value": "test"},
            kind=JobKind.IMPORT,
        )

        self.assertEqual(
            job.state, JobState.CREATED
        )

        self.assertEqual(
            self.dispatcher.recover_interrupted_jobs(),
            1,
        )

        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(
            job.error.code,
            "job_interrupted",
        )

        repeated = self.dispatcher.dispatch(
            "import",
            {"value": "test"},
            "key-001",
        )

        self.assertIs(job, repeated)
        self.assertEqual(tool.calls, 0)
        self.assertEqual(
            self.dispatcher.recover_interrupted_jobs(),
            0,
        )


if __name__ == "__main__":
    unittest.main()
