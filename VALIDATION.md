# Validation report

Local Go 1.24.4 environment:

- `go test -race ./...`: PASS (memory store, API, worker concurrency, mock provider, retry/lease and cancellation tests).
- `go vet ./...`: PASS.
- `go build -buildvcs=false -o /tmp/ai-task-server ./cmd/server`: PASS.
- Started local server and ran `python3 scripts/smoke.py`: PASS (submit, deduplicate, execute, query).
- Docker Compose and actual MySQL/Redis integration: **not executed locally** because Docker and database services were not installed. Included opt-in integration test and GitHub Actions service configuration for later verification.
- Remote model mode: HTTP client verified against local test server; no live paid provider was called.

The first race-test run revealed an in-memory expired-lease recovery timing issue. It was corrected, and the suite subsequently passed.
