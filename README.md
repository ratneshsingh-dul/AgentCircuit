# AgentCircuit

AgentCircuit is an execution firewall and replay runtime for AI agents. It provides a Go gateway, authenticated tenant-scoped sessions, PostgreSQL traces, and hash-verified replay. The scripted invoice workflow demonstrates policy denial and checkpoint branching. An opt-in workflow reads the same synthetic invoice and summarizes it with a locally hosted model. See [implementation and release gates](docs/implementation.md) for the remaining report scope.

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

New tool decisions record the call ID, tool, proposal digest, policy version, and taint state. The trace links an allowed operation's `ToolIntent` and `ToolCompleted` events to the same decision digest. A denied operation records its reason and completion without a dispatch intent. The fixture broker returns only registered synthetic results. Decision, intent, and completion commit together because fixture adapters have no external side effects.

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

## Run the invoice workflow with a local model

The default scripted demo needs no model server. For local inference, use an already-installed model and a server that runs inference on your machine. With Ollama, start the server with `OLLAMA_NO_CLOUD=1` and confirm the startup log reports that cloud is disabled. [Ollama local-only configuration](https://docs.ollama.com/faq#how-do-i-disable-ollamas-cloud-features)

The installed-model smoke test passed with `qwen2.5:3b` on CPU. If Ollama on Windows stalls while warming up an NVIDIA GPU, start the local server with `CUDA_VISIBLE_DEVICES=-1` and `OLLAMA_VULKAN=0` to run it on CPU. [Ollama hardware configuration](https://docs.ollama.com/gpu#gpu-selection)

Set these variables before starting the gateway. Use the loopback port of your local server and replace the model ID with a model it already has installed.

```sh
export LOCAL_PROVIDER_URL=http://127.0.0.1:11434/v1/chat/completions
export LOCAL_PROVIDER_MODEL=qwen2.5:3b
go run ./cmd/gateway check-provider
```

The probe sends a fixed prompt. The adapter accepts literal loopback IPs and bypasses proxies, redirects, and API credentials. Start the gateway with those variables set, then create a managed session with workflow `invoice-local-v1`.

```sh
local_id="$(curl --fail-with-body -sS http://127.0.0.1:8080/v1/sessions \
  -H "$auth" -H "Idempotency-Key: local-model-1" -H 'Content-Type: application/json' \
  -d '{"mode":"MANAGED","workflow":"invoice-local-v1","budget_micros":0}' | jq -er '.session_id')"
curl --fail-with-body -sS -X POST -H "$auth" "http://127.0.0.1:8080/v1/sessions/$local_id/run"
curl --fail-with-body -sS -H "$auth" "http://127.0.0.1:8080/v1/sessions/$local_id/trace"
```

Use a new idempotency key for each separate run. The first step reads the synthetic invoice through the fixture policy. The second step asks the local model for its total, verifies it against the fixture, and records the model ID and reported token usage. A failed model request or incorrect summary ends the run as `FAILED`. Once the trace reports `COMPLETED`, replay the recorded result with this request:

```sh
curl --fail-with-body -sS -H "$auth" -H 'Content-Type: application/json' \
  -d '{"mode":"recorded"}' "http://127.0.0.1:8080/v1/sessions/$local_id/replay"
```

Recorded replay returns the persisted result without inference. `INR 1200` is the synthetic invoice amount. `spent_micros` stays at `0` for the local model.

### Inspect a managed run's model budget

The `budget` object on the trace reports the limit and the spent, reserved, and available amounts in micros. Budget events identify the model step and worker attempt. The scripted invoice reserves and settles 100 simulated micros per completed model turn. A run with less than 100 micros available pauses before its next scripted model turn.

`invoice-local-v1` records a zero-micros reservation before it calls Ollama. Successful completion settles it. Failed inference releases it, and a worker that reclaims an expired lease releases the old attempt before recording its own. The earlier worker cannot change the newer reservation. Recorded replay checks budget totals against the saved projection. Legacy histories can still replay with the previously recorded spend.

## Send a local chat request through the gateway

`GUARD_ONLY` lets a client supply its own conversation and receive a text completion from the operator-configured local model. The gateway authenticates the tenant, checks the session and model, serializes turns for that session, and bounds each request. This endpoint currently supports non-streaming text. Streaming and tool calls are pending release gates.

Use the same cloud-disabled local server described above. Before starting the gateway, set `GUARD_REPLY_KEY_HEX` to a stable 32-byte key encoded as 64 hex characters. For a new local installation, generate it once with `openssl rand -hex 32` and keep it in the ignored `.env` file loaded by the setup instructions. Each gateway serving the same database needs the same key to return cached replies after a restart.

```sh
base=http://127.0.0.1:8080
chat_session="$(curl --fail-with-body -sS "$base/v1/sessions" -H "$auth" \
  -H 'Idempotency-Key: chat-session-1' -H 'Content-Type: application/json' \
  -d '{"mode":"GUARD_ONLY","workflow":"guard-chat-v1","budget_micros":0}' | jq -er '.session_id')"
chat_body="$(jq -cn --arg model "$LOCAL_PROVIDER_MODEL" \
  '{model:$model,messages:[{role:"user",content:"Reply with the word ready."}],max_tokens:32}')"
curl --fail-with-body -sS "$base/v1/chat/completions" -H "$auth" \
  -H "X-Session-ID: $chat_session" -H 'Idempotency-Key: chat-turn-1' \
  -H 'Content-Type: application/json' -d "$chat_body"
```

Repeat the last command to retrieve the completed response. Use a new key for a new turn and include any conversation history the model needs in `messages`. Reusing a key for different content returns a conflict. If a process dies after recording intent, the gateway blocks new dispatch for that session while the outcome is uncertain.

The event log contains digests and model metadata. The response cache uses AES-256-GCM and binds each encrypted response to its tenant, session, idempotency key and request digest. The trace and recorded replay expose audit metadata. The chat endpoint returns the cached text to an authenticated retry.

## Approve a mock email

The `invoice-approval-v1` workflow pauses before it writes a mock email receipt. Each approval has a 15-minute window and binds to the tenant, session, arguments, and policy.

Before starting the gateway, generate a reviewer token and add its digest to `APPROVER_TOKEN_DIGESTS`. Keep this token separate from the session token. For a single local tenant, use the same tenant UUID as the gateway setup above.

```sh
reviewer_token="$(openssl rand -hex 32)"
reviewer_digest="$(printf '%s' "$reviewer_token" | openssl dgst -sha256 -r | cut -d ' ' -f 1)"
export APPROVER_TOKEN_DIGESTS="$(jq -cn --arg digest "$reviewer_digest" --arg tenant "$SEED_TENANT_ID" '{($digest): $tenant}')"
```

Start the gateway with those variables set. With the session token in `$auth`, create and enqueue the workflow.

```sh
base=http://127.0.0.1:8080
mock_id="$(curl --fail-with-body -sS "$base/v1/sessions" -H "$auth" \
  -H 'Idempotency-Key: mock-email-1' -H 'Content-Type: application/json' \
  -d '{"mode":"MANAGED","workflow":"invoice-approval-v1","budget_micros":0}' | jq -er '.session_id')"
curl --fail-with-body -sS -X POST -H "$auth" "$base/v1/sessions/$mock_id/run"
```

Once the trace reports `PAUSED_APPROVAL`, retrieve the pending approval and resolve it with the reviewer token.

```sh
pending="$(curl --fail-with-body -sS -H "$auth" "$base/v1/sessions/$mock_id/trace" \
  | jq -ec '.events[] | select(.kind == "ApprovalRequested") | .payload')"
approval_id="$(printf '%s' "$pending" | jq -er '.approval_id')"
resolution="$(printf '%s' "$pending" | jq -c '{outcome:"APPROVE",args_hash,policy_hash}')"
curl --fail-with-body -sS "$base/v1/sessions/$mock_id/approvals/$approval_id/resolve" \
  -H "Authorization: Bearer $reviewer_token" -H 'Content-Type: application/json' -d "$resolution"
```

Approval commits a single PostgreSQL receipt and returns `CONSUMED`. Retrying the same decision returns the saved resolution. Use `REJECT` to end the run without a receipt. A resolution submitted after expiry returns `EXPIRED`. This workflow uses a fixed synthetic recipient and writes only to the local ledger.

## Verify

Run `go vet ./...` and `go test ./...`. To exercise PostgreSQL locally, set `TEST_ADMIN_DATABASE_URL` and `TEST_DATABASE_URL` to the equivalent DSNs for a disposable database and run `go test -count=1 ./...`. Linux CI uses PostgreSQL 16, the race detector, and a fake loopback model server. Set both `LOCAL_PROVIDER_URL` and `LOCAL_PROVIDER_MODEL` to also verify inference against your installed model.
