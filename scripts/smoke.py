"""Smoke test against a running API; uses only the Python standard library."""
import json, os, time, urllib.request, uuid
BASE = os.environ.get("BASE_URL", "http://localhost:8080")
def request(path, data=None, key=None):
    headers = {"Content-Type": "application/json"}
    if key: headers["Idempotency-Key"] = key
    body = None if data is None else json.dumps(data).encode()
    with urllib.request.urlopen(urllib.request.Request(BASE + path, data=body, headers=headers), timeout=10) as r:
        return r.status, json.load(r)
key = uuid.uuid4().hex
assert request("/healthz")[0] == 200
status, task = request("/v1/tasks", {"prompt":"smoke-test"}, key)
assert status == 202
assert request("/v1/tasks", {"prompt":"smoke-test"}, key)[1]["id"] == task["id"]
for _ in range(60):
    _, current = request("/v1/tasks/" + task["id"])
    if current["status"] == "succeeded":
        assert current["result"]
        print("PASS: submit, deduplicate, execute, query", current["id"])
        break
    if current["status"] in ("failed", "canceled"):
        raise AssertionError(current)
    time.sleep(.25)
else:
    raise TimeoutError("Task did not succeed")
