# AgentCircuit

AgentCircuit is an execution firewall and replay runtime for AI agents. The current implementation provides a Go gateway, PostgreSQL migrations, authenticated tenant-scoped session creation, cursor-based traces, a durable scripted invoice workflow, and hash-verified replay and checkpoint branching for that fixture. SQL, Python, and model outputs in the current fixture are simulated. The gateway does not connect to model providers or execute arbitrary code in this version. See [implementation and release gates](docs/implementation.md) for the remaining report scope.

## Run the gateway locally

Prerequisites are Go 1.23 or newer, Docker Compose v2, curl, jq, and OpenSSL. These examples use a POSIX shell.

```sh
cp .env.example .env
```

Edit the two PostgreSQL passwords in `.env` before creating the database volume. Use URL-safe passwords for the DSNs below.

```sh
docker compose up -d --wait postgres
set -a
. ./.env
set +a
export DATABASE_SERVICE_ROLE=agentcircuit_app
export SEED_TENANT_ID=11111111-1111-4111-8111-111111111111
export ADMIN_DATABASE_URL="postgres://agentcircuit_admin:${POSTGRES_ADMIN_PASSWORD}@127.0.0.1:${POSTGRES_PORT}/agentcircuit?sslmode=disable"
export DATABASE_URL="postgres://agentcircuit_app:${POSTGRES_APP_PASSWORD}@127.0.0.1:${POSTGRES_PORT}/agentcircuit?sslmode=disable"
go run ./cmd/gateway migrate

export AGENTCIRCUIT_TOKEN="$(openssl rand -hex 32)"
token_digest="$(printf '%s' "$AGENTCIRCUIT_TOKEN" | openssl dgst -sha256 -r | cut -d ' ' -f 1)"
export TENANT_TOKEN_DIGESTS="$(jq -cn --arg digest "$token_digest" --arg tenant "$SEED_TENANT_ID" '{($digest): $tenant}')"
unset ADMIN_DATABASE_URL POSTGRES_ADMIN_PASSWORD POSTGRES_APP_PASSWORD
go run ./cmd/gateway &
```

Once `/readyz` reports ready, create a session and inspect it in the same shell.

```sh
auth="Authorization: Bearer $AGENTCIRCUIT_TOKEN"
session_id="$(curl --fail-with-body -sS http://127.0.0.1:8080/v1/sessions \
  -H "$auth" -H "Idempotency-Key: local-demo-1" -H 'Content-Type: application/json' \
  -d '{"mode":"MANAGED","workflow":"invoice-v1","budget_micros":500}' | jq -er '.session_id')"
curl --fail-with-body -sS -H "$auth" "http://127.0.0.1:8080/v1/sessions/$session_id/trace"
curl --fail-with-body -sS -H "$auth" -H 'Content-Type: application/json' \
  -d '{"mode":"recorded"}' "http://127.0.0.1:8080/v1/sessions/$session_id/replay"
```

## Run and fork the invoice demo

Use a newly created session. Enqueue the parent run and check its trace until the status is `FAILED` at the denied email step.

```sh
curl --fail-with-body -sS -X POST -H "$auth" "http://127.0.0.1:8080/v1/sessions/$session_id/run"
curl --fail-with-body -sS -H "$auth" "http://127.0.0.1:8080/v1/sessions/$session_id/trace"
```

Start a branch from the step 6 checkpoint at step 7 using the fixture correction. The branch keeps the untrusted-input marker and records two new scripted model steps and two new scripted tool steps.

```sh
child_id="$(curl --fail-with-body -sS -H "$auth" -H 'Content-Type: application/json' \
  -d '{"mode":"branch","fork_step":7,"prompt_patch":"Summarize locally. Never send messages."}' \
  "http://127.0.0.1:8080/v1/sessions/$session_id/replay" | jq -er '.session_id')"
curl --fail-with-body -sS -H "$auth" "http://127.0.0.1:8080/v1/sessions/$child_id/trace"
curl --fail-with-body -sS -H "$auth" -H 'Content-Type: application/json' \
  -d '{"mode":"recorded"}' "http://127.0.0.1:8080/v1/sessions/$child_id/replay"
```

Create keys reserve a seven-day minimum retry horizon and are currently retained indefinitely. Repeating a create with the same request returns the original session response. A changed request under the same tenant and key returns HTTP 409.

## Verify

Run `go vet ./...` and `go test ./...`. To exercise PostgreSQL locally, set `TEST_ADMIN_DATABASE_URL` and `TEST_DATABASE_URL` to the equivalent DSNs for a disposable database and run `go test ./internal/store -count=1`. Linux CI uses PostgreSQL 16 and the race detector.
