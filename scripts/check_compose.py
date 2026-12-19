"""Run a disposable Compose project and verify readiness after a database restart."""
import json
import os
import socket
import subprocess
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def request(base, path, body=None, key=None):
    headers = {"Content-Type": "application/json"} if body is not None else {}
    if key is not None:
        headers["Idempotency-Key"] = key
    req = Request(base + path, data=json.dumps(body).encode() if body is not None else None,
                  headers=headers)
    try:
        response = urlopen(req, timeout=6)
    except HTTPError as error:
        response = error
    with response:
        return response.status, json.load(response)


def wait_until(action, condition, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            observed = action()
            if condition(observed):
                return observed
        except (URLError, TimeoutError):
            pass
        time.sleep(0.5)
    raise RuntimeError("Timed out waiting for the expected service state")


def verify():
    project = "amd-p7-" + uuid4().hex[:12]
    port = free_port()
    env = dict(os.environ, AMD_HTTP_PORT=str(port), AMD_HAPI_BASE_URL="",
               AMD_LOCAL_DB_PASSWORD="amd-local-dev")
    base = f"http://127.0.0.1:{port}"
    compose = ["docker", "compose", "-p", project, "-f", str(ROOT / "compose.yaml")]

    def run(*args, capture=False, timeout=600):
        return subprocess.run([*compose, *args], cwd=ROOT, env=env, check=True,
                              text=True, capture_output=capture, timeout=timeout)

    def identity():
        container = run("ps", "-q", "app", capture=True).stdout.strip()
        if not container:
            raise RuntimeError("Application container is missing")
        inspection = subprocess.run(
            ["docker", "inspect", "--format", "{{.Id}} {{.State.StartedAt}} {{.RestartCount}}", container],
            check=True, text=True, capture_output=True, timeout=20
        )
        return inspection.stdout.strip()

    def health():
        return (request(base, "/health/live")[0], request(base, "/health/ready")[0])

    def check(condition, description):
        if not condition:
            raise RuntimeError(description)

    try:
        run("up", "--build", "--wait", "--wait-timeout", "120")
        original_identity = identity()
        check(health() == (200, 200), "Service was not ready after startup")
        print("Initial liveness/readiness: 200/200", flush=True)

        body = {"operation": "import", "parameters": {
            "observatoryId": "ARS", "publicationState": "quasi-def", "cadence": "PT1M",
            "components": "xyzf",
            "timeRange": {"start": "2025-01-25T00:00:00Z", "stop": "2025-01-25T00:02:00Z"},
        }}
        status, receipt = request(base, "/v1/jobs", body, "compose-demo")
        check(status == 201 and receipt["status"] == "Created", "Demo import was not accepted")
        path = "/v1/jobs/" + receipt["jobId"]
        _, job = wait_until(lambda: request(base, path), lambda r: r[0] == 200 and
                                            r[1]["status"] in ("Completed", "Failed"))
        check(job["status"] == "Completed", "Demo import did not complete")
        status, original_result = request(base, path + "/result")
        check(status == 200 and original_result["recordCount"] == 0, "Demo dataset unavailable")
        print("Demo Job Completed, Dataset accessible", flush=True)

        run("stop", "db", timeout=90)
        check(health() == (200, 503), "Expected liveness 200 and readiness 503 with DB stopped")
        check(identity() == original_identity, "Application restarted during DB outage")
        print("Database stopped: liveness/readiness 200/503", flush=True)

        run("start", "db", timeout=90)
        wait_until(health, lambda r: r == (200, 200))
        check(identity() == original_identity, "Application restarted during database recovery")
        check(request(base, path + "/result") == (200, original_result), "Dataset changed after restart")
        check(request(base, "/v1/jobs", body, "compose-demo") == (201, receipt), "Replay receipt changed")
        print("Database restarted: liveness/readiness 200/200; application identity preserved", flush=True)
        print("Saved result and idempotency receipt preserved", flush=True)
        new_status, new_receipt = request(base, "/v1/jobs", body, "compose-after-recovery")
        check(new_status == 201 and new_receipt["jobId"] != receipt["jobId"],
              "Application did not accept new work after recovery")
        new_path = "/v1/jobs/" + new_receipt["jobId"]
        _, new_job = wait_until(lambda: request(base, new_path), lambda r: r[0] == 200 and
                                                r[1]["status"] in ("Completed", "Failed"))
        check(new_job["status"] == "Completed" and request(base, new_path + "/result")[0] == 200,
              "New Job after database recovery did not complete")
        print("New Job after recovery Completed", flush=True)
        print("Application container ID, StartedAt, RestartCount:", original_identity, flush=True)
    finally:
        # The project name is unique to this invocation. Its volume contains only synthetic data.
        run("down", "--volumes", timeout=90)


if __name__ == "__main__":
    verify()
